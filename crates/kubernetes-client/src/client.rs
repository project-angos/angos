use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use angos_backoff::Backoff;
use angos_mtls_client::{ClientTls, Pem, build_client};
use futures_util::StreamExt;
use reqwest::{Client as HttpClient, RequestBuilder, Response, StatusCode};
use tokio::sync::mpsc::Sender;
use tokio::time::sleep;
use tracing::{debug, warn};
use url::Url;

use crate::connection::Connection;
use crate::error::Error;
use crate::object::{
    EventKind, ObjectList, ObjectListResponse, Query, Selector, Status, WatchEvent,
};

const SERVICE_ACCOUNT_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const LIST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the API server keeps a watch open before the client resumes it.
const WATCH_DURATION: Duration = Duration::from_mins(5);
/// The delay before resuming a watch: the base after a clean end, growing
/// while the API server keeps failing.
const RESUME: Backoff = Backoff::exponential(Duration::from_secs(1), Duration::from_mins(1));

#[derive(Clone, Debug)]
pub struct Client {
    http: HttpClient,
    api_server: Url,
    namespace: String,
    /// Re-read on every request, since the kubelet rotates the token.
    token_file: Option<PathBuf>,
}

/// Why a watch stream ended without an error.
enum WatchEnd {
    /// The API server closed it, so it resumes from the last version seen.
    Closed,
    /// The version it resumed from is gone, so events may have been missed.
    Expired,
}

impl Client {
    /// Prepares a client for the API server and namespace `connection` names,
    /// without contacting it yet.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Connection`] outside a pod for [`Connection::InCluster`],
    /// or when a configured certificate cannot be loaded.
    pub fn try_new(connection: &Connection) -> Result<Self, Error> {
        match connection {
            Connection::InCluster => {
                let not_in_cluster = |e| {
                    Error::Connection(format!(
                        "Not running in a Kubernetes pod ({e}); \
                         pass --kubernetes-api-server to connect from outside a cluster"
                    ))
                };
                let host = env::var("KUBERNETES_SERVICE_HOST").map_err(not_in_cluster)?;
                let port = env::var("KUBERNETES_SERVICE_PORT").map_err(not_in_cluster)?;
                // An IPv6 address needs brackets in a URL.
                let authority = if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                let api_server = Url::parse(&format!("https://{authority}")).map_err(|e| {
                    Error::Connection(format!("Invalid in-cluster API server {authority}: {e}"))
                })?;
                Self::from_service_account(Path::new(SERVICE_ACCOUNT_DIR), api_server)
            }
            Connection::External {
                api_server,
                namespace,
                tls,
            } => Ok(Self {
                http: build_client(HttpClient::builder(), tls).map_err(Error::Connection)?,
                api_server: api_server.clone(),
                namespace: namespace.clone(),
                token_file: None,
            }),
        }
    }

    /// Authenticates with the token in `dir`, trusts its `ca.crt` and reads
    /// from its namespace: the layout the kubelet mounts in every pod.
    fn from_service_account(dir: &Path, api_server: Url) -> Result<Self, Error> {
        let namespace_file = dir.join("namespace");
        let namespace = fs::read_to_string(&namespace_file).map_err(|e| {
            Error::Connection(format!(
                "Failed to read the service account namespace {}: {e}",
                namespace_file.display()
            ))
        })?;
        let tls = ClientTls {
            server_ca_bundle: Some(Pem::File(dir.join("ca.crt"))),
            identity: None,
        };
        Ok(Self {
            http: build_client(HttpClient::builder(), &tls).map_err(Error::Connection)?,
            api_server,
            namespace: namespace.trim().to_string(),
            token_file: Some(dir.join("token")),
        })
    }

    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The objects `query` selects, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Request`] when the request fails or is refused, such
    /// as by RBAC, or when the response cannot be decoded.
    pub async fn list(&self, query: &Query) -> Result<ObjectList, Error> {
        let response = self
            .request(query, None)?
            .timeout(LIST_TIMEOUT)
            .send()
            .await
            .map_err(|e| Error::Request(format!("Failed to list {query}: {e}")))?;
        let body = refuse_failure(response, query)
            .await?
            .bytes()
            .await
            .map_err(|e| Error::Request(format!("Failed to list {query}: {e}")))?;
        let list: ObjectListResponse = serde_json::from_slice(&body)
            .map_err(|e| Error::Request(format!("Failed to decode the {query} list: {e}")))?;
        list.decode(query.kind)
    }

    /// Sends on `changed` whenever an object `query` selects is added,
    /// modified or deleted after `resource_version`. Runs until `changed`
    /// closes, resuming the watch whenever the API server ends it.
    pub async fn watch_changes(
        &self,
        query: &Query,
        mut resource_version: String,
        changed: &Sender<()>,
    ) {
        let mut failures = 0;
        while !changed.is_closed() {
            match self.watch(query, &mut resource_version, changed).await {
                Ok(WatchEnd::Closed) => failures = 0,
                Ok(WatchEnd::Expired) => match self.list(query).await {
                    Ok(list) => {
                        debug!("Watch on {query} expired, relisted");
                        resource_version = list.resource_version;
                        failures = 0;
                        // A full channel already holds a pending change.
                        let _ = changed.try_send(());
                    }
                    Err(e) => {
                        warn!("Watch on {query} expired and relisting failed: {e}");
                        failures += 1;
                    }
                },
                Err(e) => {
                    warn!("Watch on {query} failed: {e}");
                    failures += 1;
                }
            }
            sleep(RESUME.delay(failures)).await;
        }
    }

    async fn watch(
        &self,
        query: &Query,
        resource_version: &mut String,
        changed: &Sender<()>,
    ) -> Result<WatchEnd, Error> {
        let failed = |e| Error::Request(format!("Failed to watch {query}: {e}"));
        let response = self
            .request(query, Some(resource_version))?
            // Bounds a connection that stalls without the server ending it.
            .timeout(WATCH_DURATION + LIST_TIMEOUT)
            .send()
            .await
            .map_err(failed)?;
        if response.status() == StatusCode::GONE {
            return Ok(WatchEnd::Expired);
        }
        let mut body = refuse_failure(response, query).await?.bytes_stream();
        let mut buffer = Vec::new();
        while let Some(chunk) = body.next().await {
            buffer.extend_from_slice(&chunk.map_err(failed)?);
            while let Some(end) = buffer.iter().position(|&byte| byte == b'\n') {
                let line: Vec<u8> = buffer.drain(..=end).collect();
                if line.trim_ascii().is_empty() {
                    continue;
                }
                let event: WatchEvent = serde_json::from_slice(&line).map_err(|e| {
                    Error::Request(format!("Failed to decode a {query} watch event: {e}"))
                })?;
                match event.kind {
                    EventKind::Added | EventKind::Modified | EventKind::Deleted => {
                        *resource_version = event.object.metadata.resource_version;
                        // A full channel already holds a pending change.
                        let _ = changed.try_send(());
                    }
                    EventKind::Bookmark => {
                        *resource_version = event.object.metadata.resource_version;
                    }
                    EventKind::Error if event.object.code == Some(StatusCode::GONE.as_u16()) => {
                        return Ok(WatchEnd::Expired);
                    }
                    EventKind::Error => {
                        return Err(Error::Request(format!(
                            "Watch on {query} reported an error: {}",
                            event.object.message
                        )));
                    }
                }
            }
        }
        Ok(WatchEnd::Closed)
    }

    /// A list of `query`, or with `watch_from` a watch resuming at that version.
    fn request(&self, query: &Query, watch_from: Option<&str>) -> Result<RequestBuilder, Error> {
        let mut url = self.api_server.clone();
        url.path_segments_mut()
            .map_err(|()| {
                Error::Connection(format!("{} cannot hold an API path", self.api_server))
            })?
            .pop_if_empty()
            .extend([
                "api",
                "v1",
                "namespaces",
                &self.namespace,
                query.kind.plural(),
            ]);
        {
            let mut pairs = url.query_pairs_mut();
            match &query.selector {
                Selector::Name(name) => {
                    pairs.append_pair("fieldSelector", &format!("metadata.name={name}"))
                }
                Selector::Labels(labels) => pairs.append_pair("labelSelector", labels),
            };
            if let Some(resource_version) = watch_from {
                pairs
                    .append_pair("watch", "true")
                    .append_pair("resourceVersion", resource_version)
                    .append_pair("allowWatchBookmarks", "true")
                    .append_pair("timeoutSeconds", &WATCH_DURATION.as_secs().to_string());
            }
        }
        let request = self.http.get(url);
        let Some(token_file) = &self.token_file else {
            return Ok(request);
        };
        let token = fs::read_to_string(token_file).map_err(|e| {
            Error::Connection(format!(
                "Failed to read the service account token {}: {e}",
                token_file.display()
            ))
        })?;
        Ok(request.bearer_auth(token.trim()))
    }
}

/// Passes a successful response through and turns any other into an error
/// carrying the API server's reason, such as the RBAC rule that refused it.
async fn refuse_failure(response: Response, query: &Query) -> Result<Response, Error> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    let reason = serde_json::from_str::<Status>(&body).map_or(body, |status| status.message);
    Err(Error::Request(format!("{query}: {status}: {reason}")))
}

#[cfg(test)]
mod tests;
