//! What the clients of the rollback gate do to a registry, and what it owes
//! them afterwards, whichever version answers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use chrono::{SecondsFormat, Utc};
use futures_util::stream::{self, StreamExt};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tar::{Builder, Header};
use tokio::time::sleep;

use crate::error::{GateResult, ensure};
use crate::gates::report_keys;
use crate::registry::{ACCEPT_MANIFESTS, Answer, OCI_MANIFEST, RegistryClient};
use crate::store::sha256_hex;

const OCI_INDEX: &str = "application/vnd.oci.image.index.v1+json";
const CONFIG: &str = "application/vnd.oci.image.config.v1+json";
const LAYER: &str = "application/vnd.oci.image.layer.v1.tar";
const OCTET_STREAM: (&str, &str) = ("content-type", "application/octet-stream");
/// The one file of every layer.
const FILE: &str = "content.txt";
/// The smallest part of a multipart upload, which the servers are told to use.
pub const PART: usize = 5 * 1024 * 1024;
const READ_CONCURRENCY: usize = 8;
const INDEX_POLL: Duration = Duration::from_millis(200);
pub const INDEX_DEADLINE: Duration = Duration::from_mins(2);

/// What clients pushed and did not delete, and what they deleted.
#[derive(Default)]
pub struct Pushed {
    /// By namespace, and tag or digest.
    pub manifests: BTreeMap<(String, String), Vec<u8>>,
    /// The digests that two clients pushed under one tag at once.
    pub contested: BTreeMap<(String, String), [String; 2]>,
    blobs: BTreeSet<(String, String)>,
    /// The subjects of one referrer each.
    subjects: BTreeSet<(String, String)>,
    /// Paths that must answer 404.
    pub gone: BTreeSet<String>,
    /// Layers whose only manifest was deleted.
    pub unused: BTreeSet<String>,
}

pub enum Expected<'a> {
    Manifest(&'a [u8]),
    OneOf(&'a [String; 2]),
    Blob(&'a str),
    Tags(Vec<&'a str>),
    OneReferrer,
    Gone,
}

impl Expected<'_> {
    /// Whether `path` answers so, to a GET and to the HEAD of a client that
    /// wants to know what to push.
    pub async fn is_at(&self, registry: &RegistryClient, path: &str) -> GateResult<bool> {
        let answer = registry.get(path).await?;
        let status = if let Self::Gone = self {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::OK
        };
        if answer.status != status {
            return Ok(false);
        }
        let digest = digest_of(&answer.body);
        Ok(match self {
            Self::Manifest(body) => {
                let manifest: Value = serde_json::from_slice(body)?;
                let media_type = answer.headers.get(CONTENT_TYPE).map(HeaderValue::as_bytes);
                answer.body == *body
                    && media_type == manifest["mediaType"].as_str().map(str::as_bytes)
                    && has(registry, path, &digest, body.len()).await?
            }
            Self::OneOf(digests) => digests.contains(&digest),
            Self::Blob(expected) => {
                digest == **expected && has(registry, path, &digest, answer.body.len()).await?
            }
            Self::Tags(expected) => {
                let listing: Value = serde_json::from_slice(&answer.body)?;
                let mut expected = expected.clone();
                expected.sort_unstable();
                listing["tags"] == json!(expected)
            }
            Self::OneReferrer => {
                let listing: Value = serde_json::from_slice(&answer.body)?;
                listing["manifests"].as_array().map(Vec::len) == Some(1)
            }
            Self::Gone => true,
        })
    }
}

/// An upload its client has not closed.
pub struct Upload {
    pub namespace: String,
    pub path: String,
    content: Vec<u8>,
    sent: usize,
}

impl Upload {
    /// Opens an upload and sends the first `sent` bytes.
    pub async fn open(
        registry: &RegistryClient,
        namespace: &str,
        content: Vec<u8>,
        sent: usize,
    ) -> GateResult<Self> {
        let mut upload = Self {
            namespace: namespace.to_string(),
            path: registry.start_upload(namespace).await?,
            content,
            sent: 0,
        };
        upload.send_chunk(registry, sent).await?;
        Ok(upload)
    }

    pub async fn send_chunk(&mut self, registry: &RegistryClient, size: usize) -> GateResult<()> {
        let end = self.sent + size;
        let range = format!("{}-{}", self.sent, end - 1);
        let headers = [OCTET_STREAM, ("content-range", range.as_str())];
        let chunk = &self.content[self.sent..end];
        let accepted = StatusCode::ACCEPTED;
        registry
            .send(&Method::PATCH, &self.path, &headers, chunk, accepted)
            .await?;
        self.sent = end;
        Ok(())
    }

    pub async fn cancel(self, registry: &RegistryClient) -> GateResult<()> {
        let gone = StatusCode::NO_CONTENT;
        registry
            .send(&Method::DELETE, &self.path, &[], &[], gone)
            .await
    }
}

impl Pushed {
    pub fn merge(&mut self, other: Self) {
        self.manifests.extend(other.manifests);
        self.contested.extend(other.contested);
        self.blobs.extend(other.blobs);
        self.subjects.extend(other.subjects);
        self.gone.extend(other.gone);
        self.unused.extend(other.unused);
    }

    /// Requires that `registry` serves all of it as it was pushed, and nothing
    /// that was deleted.
    pub async fn verify(&self, registry: &RegistryClient, when: &str) -> GateResult<()> {
        let mut reads = Vec::new();
        let mut tags: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for ((namespace, reference), body) in &self.manifests {
            let path = format!("/v2/{namespace}/manifests/{reference}");
            reads.push((path, Expected::Manifest(body)));
            if !reference.contains(':') {
                tags.entry(namespace).or_default().push(reference);
            }
        }
        for ((namespace, tag), digests) in &self.contested {
            let path = format!("/v2/{namespace}/manifests/{tag}");
            reads.push((path, Expected::OneOf(digests)));
            tags.entry(namespace).or_default().push(tag);
        }
        for (namespace, tags) in tags {
            let path = format!("/v2/{namespace}/tags/list?n={}", tags.len() + 1);
            reads.push((path, Expected::Tags(tags)));
        }
        for (namespace, digest) in &self.blobs {
            let path = format!("/v2/{namespace}/blobs/{digest}");
            reads.push((path, Expected::Blob(digest)));
        }
        for (namespace, subject) in &self.subjects {
            let path = format!("/v2/{namespace}/referrers/{subject}");
            reads.push((path, Expected::OneReferrer));
        }
        for path in &self.gone {
            reads.push((path.clone(), Expected::Gone));
        }

        let count = reads.len();
        let answers: Vec<GateResult<Option<String>>> = stream::iter(reads)
            .map(|(path, expected)| async move {
                let right = expected.is_at(registry, &path).await?;
                Ok((!right).then_some(path))
            })
            .buffer_unordered(READ_CONCURRENCY)
            .collect()
            .await;
        let mut wrong = Vec::new();
        for answer in answers {
            wrong.extend(answer?);
        }
        ensure(wrong.is_empty(), || {
            let paths = report_keys(&wrong);
            format!(
                "{when}: {} of {count} answers are wrong:\n{paths}",
                wrong.len()
            )
        })
    }

    /// Everything clients do to a registry, in `namespace` and next to it.
    pub async fn fill(&mut self, registry: &RegistryClient, namespace: &str) -> GateResult<()> {
        let small = small_layer(namespace)?;
        let large = large_layer(namespace)?;
        let one: &[&[u8]] = &[&small];
        let two: &[&[u8]] = &[&small, &large];

        let upload = Upload::open(registry, namespace, large.clone(), PART + 7).await?;
        self.close(registry, upload).await?;
        let first = self
            .push_image(registry, namespace, Some("v1"), one)
            .await?;
        self.push_image(registry, namespace, Some("v2"), two)
            .await?;
        // The last one pushes what the tag holds already.
        for layers in [one, two, one, one] {
            self.push_image(registry, namespace, Some("latest"), layers)
                .await?;
        }

        let mut children = Vec::new();
        for architecture in ["amd64", "arm64"] {
            let layer = layer(&format!("{namespace} {architecture}"), 500)?;
            let mut child = self
                .push_image(registry, namespace, None, &[&layer])
                .await?;
            child["platform"] = json!({"os": "linux", "architecture": architecture});
            children.push(child);
        }
        let index = json!({"schemaVersion": 2, "mediaType": OCI_INDEX, "manifests": children});
        self.push_manifest(registry, namespace, Some("multi"), &index, &[])
            .await?;
        // As a replicating registry pushes.
        let authored_at = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true);
        let headers = [("x-angos-source-timestamp", authored_at.as_str())];
        self.push_manifest(registry, namespace, Some("mirrored"), &index, &headers)
            .await?;

        let signature = layer(&format!("{namespace} signature"), 100)?;
        let mut referrer = self
            .push_blobs_of(registry, namespace, &[&signature])
            .await?;
        let subject = first["digest"].as_str().unwrap_or_default().to_string();
        referrer["subject"] = first;
        referrer["artifactType"] = json!("application/vnd.example.signature");
        self.push_manifest(registry, namespace, None, &referrer, &[])
            .await?;
        self.subjects.insert((namespace.to_string(), subject));

        self.mount(registry, namespace, &small, &format!("{namespace}-mounted"))
            .await?;

        self.push_image(registry, namespace, Some("dropped"), two)
            .await?;
        self.delete_tag(registry, namespace, "dropped").await?;
        let doomed = layer(&format!("{namespace} doomed"), 700)?;
        self.push_image(registry, namespace, Some("doomed"), &[&doomed])
            .await?;
        // Whether a deleted layer has a listing must not depend on the time.
        for layer in [&small, &large, &doomed] {
            wait_listed(registry, namespace, layer).await?;
        }
        self.delete_image(registry, namespace, "doomed", &doomed)
            .await?;

        let loose = layer(&format!("{namespace} loose"), 300)?;
        let digest = registry.upload_blob(namespace, &loose).await?;
        self.delete(registry, format!("/v2/{namespace}/blobs/sha256:{digest}"))
            .await?;
        let upload = Upload::open(registry, namespace, loose, 100).await?;
        upload.cancel(registry).await
    }

    /// Closes the upload with the bytes that are left, and pushes an image that
    /// uses the layer.
    pub async fn close(&mut self, registry: &RegistryClient, upload: Upload) -> GateResult<()> {
        let path = format!("{}?digest={}", upload.path, digest_of(&upload.content));
        let rest = &upload.content[upload.sent..];
        registry
            .send(
                &Method::PUT,
                &path,
                &[OCTET_STREAM],
                rest,
                StatusCode::CREATED,
            )
            .await?;
        self.push_image(registry, &upload.namespace, None, &[&upload.content])
            .await?;
        Ok(())
    }

    /// Mounts `layer` from `source` and pushes an image that uses it.
    pub async fn mount(
        &mut self,
        registry: &RegistryClient,
        source: &str,
        layer: &[u8],
        namespace: &str,
    ) -> GateResult<()> {
        let digest = digest_of(layer);
        let path = format!("/v2/{namespace}/blobs/uploads/?mount={digest}&from={source}");
        registry
            .send(&Method::POST, &path, &[], &[], StatusCode::CREATED)
            .await?;
        self.push_image(registry, namespace, Some("mounted"), &[layer])
            .await?;
        Ok(())
    }

    /// Pushes an image under `tag`, or under its digest, and describes it.
    pub async fn push_image(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        tag: Option<&str>,
        layers: &[&[u8]],
    ) -> GateResult<Value> {
        let manifest = self.push_blobs_of(registry, namespace, layers).await?;
        self.push_manifest(registry, namespace, tag, &manifest, &[])
            .await
    }

    /// Pushes the blobs of an image, and returns its manifest.
    async fn push_blobs_of(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        layers: &[&[u8]],
    ) -> GateResult<Value> {
        let mut descriptors = Vec::new();
        for layer in layers {
            descriptors.push(self.push_blob(registry, namespace, LAYER, layer).await?);
        }
        let config = json!({"architecture": "amd64", "os": "linux", "layers": descriptors});
        let config = serde_json::to_vec(&config)?;
        let config = self.push_blob(registry, namespace, CONFIG, &config).await?;
        Ok(json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": config,
            "layers": descriptors,
        }))
    }

    /// Pushes a blob unless the registry says that it has it, as clients do.
    async fn push_blob(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        media_type: &str,
        content: &[u8],
    ) -> GateResult<Value> {
        let digest = digest_of(content);
        let path = format!("/v2/{namespace}/blobs/{digest}");
        if !has(registry, &path, &digest, content.len()).await? {
            registry.upload_blob(namespace, content).await?;
        }
        self.blobs.insert((namespace.to_string(), digest.clone()));
        Ok(json!({"mediaType": media_type, "digest": digest, "size": content.len()}))
    }

    async fn push_manifest(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        tag: Option<&str>,
        manifest: &Value,
        headers: &[(&str, &str)],
    ) -> GateResult<Value> {
        let body = serde_json::to_vec(manifest)?;
        let digest = digest_of(&body);
        let media_type = manifest["mediaType"].as_str().unwrap_or_default();
        let descriptor = json!({"mediaType": media_type, "digest": digest, "size": body.len()});
        let path = format!("/v2/{namespace}/manifests/{}", tag.unwrap_or(&digest));
        let mut headers = headers.to_vec();
        headers.push((CONTENT_TYPE.as_str(), media_type));
        registry
            .send(&Method::PUT, &path, &headers, &body, StatusCode::CREATED)
            .await?;
        let references = tag.into_iter().chain([digest.as_str()]);
        for reference in references {
            let named = (namespace.to_string(), reference.to_string());
            self.manifests.insert(named, body.clone());
        }
        Ok(descriptor)
    }

    /// Deletes what `path` names, which must be gone then.
    async fn delete(&mut self, registry: &RegistryClient, path: String) -> GateResult<()> {
        let accepted = StatusCode::ACCEPTED;
        registry
            .send(&Method::DELETE, &path, &[], &[], accepted)
            .await?;
        self.gone.insert(path);
        Ok(())
    }

    pub async fn delete_tag(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        tag: &str,
    ) -> GateResult<()> {
        self.delete(registry, format!("/v2/{namespace}/manifests/{tag}"))
            .await?;
        self.manifests
            .remove(&(namespace.to_string(), tag.to_string()));
        Ok(())
    }

    /// Deletes the manifest behind `tag`, the only one to use `layer`.
    pub async fn delete_image(
        &mut self,
        registry: &RegistryClient,
        namespace: &str,
        tag: &str,
        layer: &[u8],
    ) -> GateResult<()> {
        let tagged = (namespace.to_string(), tag.to_string());
        let body = self.manifests.remove(&tagged).unwrap_or_default();
        let digest = digest_of(&body);
        self.delete(registry, format!("/v2/{namespace}/manifests/{digest}"))
            .await?;
        self.gone.insert(format!("/v2/{namespace}/manifests/{tag}"));
        self.manifests.remove(&(namespace.to_string(), digest));
        let manifest: Value = serde_json::from_slice(&body)?;
        let config = manifest["config"]["digest"].as_str().unwrap_or_default();
        let layer = digest_of(layer);
        for blob in [config, &layer] {
            self.blobs
                .remove(&(namespace.to_string(), blob.to_string()));
        }
        self.unused.insert(layer);
        Ok(())
    }
}

/// Whether a HEAD answers with `digest` and `size`.
async fn has(registry: &RegistryClient, path: &str, digest: &str, size: usize) -> GateResult<bool> {
    let headers = [("accept", ACCEPT_MANIFESTS)];
    let answer = registry.ask(&Method::HEAD, path, &headers, &[]).await?;
    let header = |name: &str| answer.headers.get(name)?.to_str().ok();
    Ok(answer.status == StatusCode::OK
        && header("docker-content-digest") == Some(digest)
        && header(CONTENT_LENGTH.as_str()) == Some(&size.to_string()))
}

/// What the registry says of the files in `layer`.
pub async fn entries(
    registry: &RegistryClient,
    namespace: &str,
    layer: &[u8],
) -> GateResult<Answer> {
    let digest = digest_of(layer);
    let path = format!("/v2/{namespace}/_angos/layers/{digest}/entries");
    registry.get(&path).await
}

pub fn lists_file(answer: &Answer) -> bool {
    let listing: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
    let mut entries = listing["entries"].as_array().into_iter().flatten();
    answer.status == StatusCode::OK && entries.any(|entry| entry["path"] == FILE)
}

/// Waits for a listing of the layer that this version need not make again.
pub async fn wait_listed(
    registry: &RegistryClient,
    namespace: &str,
    layer: &[u8],
) -> GateResult<()> {
    wait_entries(registry, namespace, layer, |answer| {
        let listing: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
        lists_file(answer) && listing["refreshing"] == false
    })
    .await
}

/// Asks for the files of a layer until the answer is the one `awaited`.
pub async fn wait_entries(
    registry: &RegistryClient,
    namespace: &str,
    layer: &[u8],
    awaited: impl Fn(&Answer) -> bool,
) -> GateResult<()> {
    let started = Instant::now();
    loop {
        let answer = entries(registry, namespace, layer).await?;
        if awaited(&answer) {
            return Ok(());
        }
        let may_come = !answer.status.is_server_error() && started.elapsed() < INDEX_DEADLINE;
        ensure(may_come, || {
            let digest = digest_of(layer);
            format!(
                "waited in vain for the files of {namespace}@{digest}, which answer {}",
                answer.status
            )
        })?;
        sleep(INDEX_POLL).await;
    }
}

fn digest_of(content: &[u8]) -> String {
    format!("sha256:{}", sha256_hex(content))
}

/// A layer of one file.
pub fn layer(name: &str, size: usize) -> GateResult<Vec<u8>> {
    let line = sha256_hex(name.as_bytes()).into_bytes();
    let content: Vec<u8> = line.into_iter().cycle().take(size).collect();
    let mut header = Header::new_gnu();
    header.set_size(content.len() as u64);
    header.set_mode(0o644);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    let mut archive = Builder::new(Vec::new());
    archive.append_data(&mut header, FILE, content.as_slice())?;
    Ok(archive.into_inner()?)
}

/// The layer that most images of a filled namespace share.
pub fn small_layer(namespace: &str) -> GateResult<Vec<u8>> {
    layer(&format!("{namespace} small"), 2_000)
}

/// One that S3 takes in two parts.
pub fn large_layer(namespace: &str) -> GateResult<Vec<u8>> {
    layer(&format!("{namespace} large"), PART + 1_000_000)
}
