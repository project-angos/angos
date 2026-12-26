//! The scan job handler: asks the scanner service for an image's report and
//! attaches it as a SARIF referrer.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use reqwest::Client;
use serde_json::json;
use tracing::{debug, info};

use angos_mtls_client::build_client;
use angos_oci::request::{PutManifestRequest, StartUploadRequest, StartUploadTarget};
use angos_oci::{Content, Descriptor, Digest, Manifest, MediaType, Namespace, Reference};
use angos_secret::Secret;

use crate::event_webhook::event::EventActor;
use crate::jobs::store::{Error, JobEnvelope, JobHandler};
use crate::registry::Registry;
use crate::registry::blob_store::BlobStore;
use crate::registry::manifest::{parse_stored, read_manifest_body};
use crate::registry::metadata_store::MetadataStore;
use crate::scan::{
    CREATED_ANNOTATION, EMPTY_CONFIG_BODY, SARIF_MEDIA_TYPE, SCAN_ACTOR, SCAN_IMAGE_KIND,
    ScanConfig, ScanImagePayload, ScanSummary, reported_since, scan_reports,
};

pub struct ScanJobHandler {
    registry: Arc<Registry>,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    client: Client,
    url: String,
    token: Secret<String>,
}

impl ScanJobHandler {
    pub fn try_new(
        registry: Arc<Registry>,
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        config: &ScanConfig,
    ) -> Result<Self, Error> {
        let client = build_client(
            Client::builder().timeout(Duration::from_secs(config.timeout_secs)),
            &config.tls,
        )
        .map_err(|e| Error::Initialization(format!("scanner client: {e}")))?;
        Ok(Self {
            registry,
            blob_store,
            metadata_store,
            client,
            url: config.url.trim_end_matches('/').to_string(),
            token: config.token.clone(),
        })
    }

    async fn scan(&self, payload: &ScanImagePayload) -> Result<(), Error> {
        let ScanImagePayload {
            namespace,
            digest,
            force,
            reported_before,
        } = payload;
        // Gone before the job ran, or not an image after all: nothing to do,
        // and a retry would find the same.
        let (metadata_store, blob_store) = (&self.metadata_store, &self.blob_store);
        let body = read_manifest_body(metadata_store, blob_store, namespace, digest).await;
        let size = body.as_ref().map_or(0, Vec::len);
        let Some(manifest) = parse_stored(body)? else {
            debug!("Scan of {namespace}@{digest} skipped: the manifest is gone");
            return Ok(());
        };
        if !manifest.is_plain_image() {
            return Ok(());
        }
        let reports = scan_reports(
            metadata_store,
            namespace,
            digest,
            self.registry.listing_read_concurrency(),
        )
        .await?;
        if !force && reported_since(&reports, *reported_before) {
            debug!("Scan of {namespace}@{digest} skipped: already reported");
            return Ok(());
        }
        let subject = Descriptor {
            media_type: manifest.media_type.unwrap_or_else(MediaType::oci_manifest),
            digest: digest.clone(),
            size: size as u64,
            annotations: HashMap::default(),
            artifact_type: None,
            platform: None,
        };

        let report = self.request_report(namespace, digest).await?;
        self.attach_report(namespace, subject, &report).await?;
        info!("Attached a scan report to {namespace}@{digest}");
        Ok(())
    }

    async fn request_report(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<Vec<u8>, Error> {
        let response = self
            .client
            .post(format!("{}/scan", self.url))
            .bearer_auth(self.token.expose())
            .json(&json!({ "namespace": namespace, "digest": digest }))
            .send()
            .await
            .map_err(|e| Error::Execution(format!("scanner service: {e}")))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::Execution(format!("scanner service body: {e}")))?;
        if !status.is_success() {
            let detail = String::from_utf8_lossy(&body);
            return Err(Error::Execution(format!(
                "scanner service answered {status}: {}",
                detail.trim()
            )));
        }
        if body.is_empty() {
            return Err(Error::Execution(
                "scanner service returned an empty report".to_string(),
            ));
        }
        Ok(body.to_vec())
    }

    /// Pushes the empty config, the SARIF layer, then the artifact manifest
    /// naming the image as its subject, all through the registry's client
    /// write path.
    async fn attach_report(
        &self,
        namespace: &Namespace,
        subject: Descriptor,
        report: &[u8],
    ) -> Result<(), Error> {
        let sarif =
            MediaType::try_new(SARIF_MEDIA_TYPE).map_err(|e| Error::Execution(e.to_string()))?;
        let config = self
            .push_blob(namespace, MediaType::oci_empty(), EMPTY_CONFIG_BODY)
            .await?;
        let layer = self.push_blob(namespace, sarif.clone(), report).await?;

        let manifest = Manifest {
            schema_version: 2,
            media_type: Some(MediaType::oci_manifest()),
            subject: Some(subject),
            annotations: ScanSummary::of(report)
                .annotations()
                .into_iter()
                .chain([(CREATED_ANNOTATION.to_string(), Utc::now().to_rfc3339())])
                .collect(),
            artifact_type: Some(sarif),
            content: Content::Image {
                config: Some(Box::new(config)),
                layers: vec![layer],
            },
        };
        let body = serde_json::to_vec(&manifest)
            .map_err(|e| Error::Execution(format!("report manifest: {e}")))?;
        let manifest_digest = Digest::sha256_of_bytes(&body);
        self.registry
            .handle_put_manifest(
                Some(EventActor::internal(SCAN_ACTOR)),
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Digest(manifest_digest),
                    content_type: Some(MediaType::oci_manifest()),
                    tags: Vec::new(),
                    source_ts: None,
                },
                Cursor::new(body),
            )
            .await?;
        Ok(())
    }

    async fn push_blob(
        &self,
        namespace: &Namespace,
        media_type: MediaType,
        bytes: &[u8],
    ) -> Result<Descriptor, Error> {
        let digest = Digest::sha256_of_bytes(bytes);
        let size = bytes.len() as u64;
        self.registry
            .handle_start_upload(
                Some(EventActor::internal(SCAN_ACTOR)),
                StartUploadRequest {
                    namespace: namespace.clone(),
                    digest_algorithm: None,
                    target: Some(StartUploadTarget {
                        digest: digest.clone(),
                        content_length: Some(size),
                    }),
                },
                Cursor::new(bytes.to_vec()),
            )
            .await?;
        Ok(Descriptor {
            media_type,
            digest,
            size,
            annotations: HashMap::default(),
            artifact_type: None,
            platform: None,
        })
    }
}

#[async_trait]
impl JobHandler for ScanJobHandler {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), Error> {
        let payload: ScanImagePayload = envelope.payload(&[SCAN_IMAGE_KIND])?;
        self.scan(&payload).await
    }
}
