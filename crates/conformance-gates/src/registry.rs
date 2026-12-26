use std::env;
use std::time::Duration;

use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, LOCATION};
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::Value;
use tokio::time::sleep;

use crate::error::{GateResult, ensure};
use crate::store::sha256_hex;

/// Every manifest media type the audit accepts, matching what a real client
/// negotiates.
pub const ACCEPT_MANIFESTS: &str = "application/vnd.oci.image.index.v1+json,\
application/vnd.oci.image.manifest.v1+json,\
application/vnd.docker.distribution.manifest.v2+json,\
application/vnd.docker.distribution.manifest.list.v2+json";
pub const OCI_MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const CATALOG_PAGE: u16 = 1000;

/// A `503` asks for a retry: a reclamation marker lingers a few seconds past
/// a scrub's delete, and a push landing inside that window backs off.
const RETRY_503_ATTEMPTS: u32 = 8;
const RETRY_503_PAUSE: Duration = Duration::from_secs(1);

/// Send with `send`, repeating a `503` answer up to [`RETRY_503_ATTEMPTS`].
async fn retry_503<Fut>(send: impl Fn() -> Fut) -> GateResult<Response>
where
    Fut: Future<Output = GateResult<Response>>,
{
    let mut response = send().await?;
    for _ in 1..RETRY_503_ATTEMPTS {
        if response.status() != StatusCode::SERVICE_UNAVAILABLE {
            break;
        }
        sleep(RETRY_503_PAUSE).await;
        response = send().await?;
    }
    Ok(response)
}

/// An image pushed through the registry API; digests are hex without the
/// `sha256:` prefix, the form the seeded store keys use.
pub struct PushedImage {
    pub layer: String,
    pub config: String,
    pub manifest: String,
}

/// What the registry answered, read whole.
pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

/// OCI distribution API client for the registry under test.
pub struct RegistryClient {
    http: Client,
    base: String,
}

impl RegistryClient {
    /// Construct against `REGISTRY_URL` (default `http://127.0.0.1:8000`).
    pub fn from_env() -> Self {
        Self::new(env::var("REGISTRY_URL").unwrap_or_else(|_| "http://127.0.0.1:8000".to_string()))
    }

    pub fn new(base: String) -> Self {
        Self {
            http: Client::new(),
            base,
        }
    }

    /// Any request to `path`, whatever its answer; only a `503` is asked again.
    pub async fn ask(
        &self,
        method: &Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> GateResult<Answer> {
        let response = retry_503(|| async move {
            let url = format!("{}{path}", self.base);
            let mut request = self.http.request(method.clone(), url);
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            Ok(request.body(body.to_vec()).send().await?)
        })
        .await?;
        Ok(Answer {
            status: response.status(),
            headers: response.headers().clone(),
            body: response.bytes().await?.to_vec(),
        })
    }

    /// GET `path`, a manifest's as clients do.
    pub async fn get(&self, path: &str) -> GateResult<Answer> {
        let headers = [(ACCEPT.as_str(), ACCEPT_MANIFESTS)];
        self.ask(&Method::GET, path, &headers, &[]).await
    }

    /// A request that has to be answered with `status`.
    pub async fn send(
        &self,
        method: &Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
        status: StatusCode,
    ) -> GateResult<()> {
        let answer = self.ask(method, path, headers, body).await?;
        ensure(answer.status == status, || {
            let body = String::from_utf8_lossy(&answer.body);
            format!("{method} {path} answered {}: {body}", answer.status)
        })
    }

    /// Start a blob upload session and return its status path, query
    /// stripped. Used for the decoy in-flight upload that gates must prove
    /// scrub and prune leave alone.
    pub async fn start_upload(&self, namespace: &str) -> GateResult<String> {
        let location = self.upload_location(namespace).await?;
        let path = location.split('?').next().unwrap_or(&location);
        Ok(path.to_string())
    }

    /// Upload `content` as a blob via a monolithic POST + PUT, returning its
    /// hex digest.
    pub async fn upload_blob(&self, namespace: &str, content: &[u8]) -> GateResult<String> {
        let digest = sha256_hex(content);
        let digest_ref = &digest;
        // A refused PUT consumes its session, so each attempt opens a new one.
        let response = retry_503(|| async move {
            let location = self.upload_location(namespace).await?;
            let separator = if location.contains('?') { '&' } else { '?' };
            // An absolute `Location` is used verbatim, a relative one joins the base.
            let base = if location.starts_with("http") {
                ""
            } else {
                &self.base
            };
            let url = format!("{base}{location}{separator}digest=sha256:{digest_ref}");
            Ok(self
                .http
                .put(url)
                .header(CONTENT_TYPE, "application/octet-stream")
                .body(content.to_vec())
                .send()
                .await?)
        })
        .await?;
        ensure(response.status().is_success(), || {
            format!("blob upload to {namespace} returned {}", response.status())
        })?;
        Ok(digest)
    }

    /// Push a one-layer OCI image (`{}` config) and tag it, returning every
    /// digest a gate later probes.
    pub async fn push_image(
        &self,
        namespace: &str,
        tag: &str,
        layer: &[u8],
    ) -> GateResult<PushedImage> {
        let config: &[u8] = b"{}";
        let layer_digest = self.upload_blob(namespace, layer).await?;
        let config_digest = self.upload_blob(namespace, config).await?;
        let manifest = format!(
            r#"{{"schemaVersion":2,"mediaType":"{OCI_MANIFEST}","config":{{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:{config_digest}","size":{}}},"layers":[{{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"sha256:{layer_digest}","size":{}}}]}}"#,
            config.len(),
            layer.len()
        );
        let url = format!("{}/v2/{namespace}/manifests/{tag}", self.base);
        let (url, manifest_ref) = (&url, &manifest);
        let response = retry_503(|| async move {
            Ok(self
                .http
                .put(url.as_str())
                .header(CONTENT_TYPE, OCI_MANIFEST)
                .body(manifest_ref.clone())
                .send()
                .await?)
        })
        .await?;
        ensure(response.status().is_success(), || {
            format!(
                "manifest push {namespace}:{tag} returned {}",
                response.status()
            )
        })?;
        Ok(PushedImage {
            layer: layer_digest,
            config: config_digest,
            manifest: sha256_hex(manifest.as_bytes()),
        })
    }

    /// Status code of a GET on an upload session's status path (204 while the
    /// session is alive).
    pub async fn upload_status(&self, path: &str) -> GateResult<StatusCode> {
        let response = self.http.get(format!("{}{path}", self.base)).send().await?;
        Ok(response.status())
    }

    /// GET a manifest by tag or digest: its raw bytes plus the
    /// `Docker-Content-Digest` header the server declared for it.
    pub async fn manifest(&self, repo: &str, reference: &str) -> GateResult<(Vec<u8>, String)> {
        let response = self
            .http
            .get(format!("{}/v2/{repo}/manifests/{reference}", self.base))
            .header(ACCEPT, ACCEPT_MANIFESTS)
            .send()
            .await?;
        ensure(response.status().is_success(), || {
            format!(
                "manifest {repo}:{reference} not served (status {})",
                response.status()
            )
        })?;
        let served = header_value(&response, "docker-content-digest");
        let body = response.bytes().await?;
        Ok((body.to_vec(), served))
    }

    /// GET a blob by digest, following redirects; anything but `200` fails.
    pub async fn blob(&self, repo: &str, digest: &str) -> GateResult<Vec<u8>> {
        let response = self
            .http
            .get(format!("{}/v2/{repo}/blobs/{digest}", self.base))
            .send()
            .await?;
        let status = response.status();
        ensure(status == StatusCode::OK, || {
            format!("blob {repo}@{digest} returned {status}")
        })?;
        Ok(response.bytes().await?.to_vec())
    }

    /// Re-hash every manifest and blob in the catalog against its declared
    /// digest; at least `floor` manifests must be audited or the store lost
    /// content.
    pub async fn audit_digests(&self, floor: usize) -> GateResult<()> {
        let mut audited = 0;
        // The gates' stores stay well under one catalog page.
        let url = format!("{}/v2/_catalog?n={CATALOG_PAGE}", self.base);
        let catalog = self.get_json(&url, "catalog").await?;
        for repo in string_array(&catalog["repositories"]) {
            let url = format!("{}/v2/{repo}/tags/list?n={CATALOG_PAGE}", self.base);
            let tags = self.get_json(&url, "tags list").await?;
            for tag in string_array(&tags["tags"]) {
                let (body, served) = self.manifest(&repo, &tag).await?;
                let digest = format!("sha256:{}", sha256_hex(&body));
                ensure(served == digest, || {
                    format!("manifest {repo}:{tag} digest header {served} != body {digest}")
                })?;
                for blob_digest in manifest_blob_digests(&body)? {
                    let bytes = self.blob(&repo, &blob_digest).await?;
                    let actual = format!("sha256:{}", sha256_hex(&bytes));
                    ensure(actual == blob_digest, || {
                        format!("blob {repo}@{blob_digest} content does not match its digest")
                    })?;
                }
                audited += 1;
            }
        }
        println!("audited {audited} manifests with full content verification");
        ensure(audited >= floor, || {
            format!("only {audited} manifests audited (floor {floor})")
        })
    }

    async fn upload_location(&self, namespace: &str) -> GateResult<String> {
        let response = self
            .http
            .post(format!("{}/v2/{namespace}/blobs/uploads/", self.base))
            .send()
            .await?;
        ensure(response.status().is_success(), || {
            format!(
                "upload start for {namespace} returned {}",
                response.status()
            )
        })?;
        let location = header_value(&response, LOCATION.as_str());
        ensure(!location.is_empty(), || {
            format!("upload start for {namespace} returned no Location header")
        })?;
        Ok(location)
    }

    async fn get_json(&self, url: &str, what: &str) -> GateResult<Value> {
        let response = self.http.get(url).send().await?;
        ensure(response.status().is_success(), || {
            format!("{what} GET returned {}", response.status())
        })?;
        Ok(response.json().await?)
    }
}

/// The config and layer digests a manifest declares; an index manifest
/// (no config/layers) contributes none.
fn manifest_blob_digests(body: &[u8]) -> GateResult<Vec<String>> {
    let parsed: Value = serde_json::from_slice(body)?;
    let mut digests = Vec::new();
    if let Some(digest) = parsed["config"]["digest"].as_str() {
        digests.push(digest.to_string());
    }
    if let Some(layers) = parsed["layers"].as_array() {
        for layer in layers {
            if let Some(digest) = layer["digest"].as_str() {
                digests.push(digest.to_string());
            }
        }
    }
    Ok(digests)
}

fn string_array(value: &Value) -> Vec<String> {
    value.as_array().map_or_default(|items| {
        items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect()
    })
}

fn header_value(response: &Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}
