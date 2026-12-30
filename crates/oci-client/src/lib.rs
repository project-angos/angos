#[cfg(test)]
mod tests;

mod auth;
mod error;
mod write;

use std::collections::{HashMap, HashSet};
use std::error::Error as StdError;
use std::fmt::Display;
use std::io::Error as IoError;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::TryStreamExt;
use reqwest::header::{
    ACCEPT, AUTHORIZATION, AsHeaderName, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderValue,
    LINK, RANGE,
};
use reqwest::redirect::Policy;
use reqwest::{Client, Error as ReqwestError, Method, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Mutex;
use tokio_util::io::StreamReader;
use tracing::{debug, instrument, warn};
use url::{Host, Url};

use angos_oci::client;
use angos_oci::header::DOCKER_CONTENT_DIGEST;
use angos_oci::http_range::ResponseRange;
use angos_oci::request::{
    GetBlobRequest, GetManifestRequest, GetReferrersRequest, HeadBlobRequest, HeadManifestRequest,
    ListTagsRequest,
};
use angos_oci::response::{ManifestHeadResponse, ManifestResponse, TagsListResponse};
use angos_oci::{Content, Descriptor, Digest, Manifest, MediaRange, MediaType, Tag};

use angos_cache::Cache;
use angos_mtls_client::{BasicAuth, ClientTls, build_client};
use angos_secret::Secret;

use crate::auth::token_index_cache_key;
pub use crate::error::Error;
pub use crate::write::UploadSession;

/// Only a true 404 maps to `not_found`, so a transient failure never reads as
/// an absent object.
fn require_success(response: Response, op: &str, not_found: Error) -> Result<Response, Error> {
    match response.status() {
        status if status.is_success() => Ok(response),
        StatusCode::NOT_FOUND => Err(not_found),
        StatusCode::METHOD_NOT_ALLOWED => Err(Error::Unsupported),
        StatusCode::RANGE_NOT_SATISFIABLE => Err(Error::RangeNotSatisfiable),
        status => Err(Error::Internal(format!(
            "{op}: downstream returned status {status}"
        ))),
    }
}

/// The failure of a request that got no answer. `reqwest` prints only that
/// sending failed, so the causes (a reset, a refused connection, a timeout) are
/// appended, and the URL loses its query, which may be signed.
fn transport_error(context: &str, mut error: ReqwestError) -> Error {
    if let Some(url) = error.url_mut() {
        url.set_query(None);
    }
    let mut message = format!("{context}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    Error::Internal(message)
}

/// The location without its query string, which on an upload-session URL
/// carries signed state that must not reach the logs.
fn without_query(location: &str) -> &str {
    location.split_once('?').map_or(location, |(base, _)| base)
}

/// Whether a redirect may go to `next` from the chain `previous`, which starts
/// at the request URL: never from https down to http, and to a loopback,
/// link-local or unspecified address only from a request that started on one.
fn redirect_allowed(next: &Url, previous: &[Url]) -> bool {
    let downgrade =
        next.scheme() == "http" && previous.last().is_some_and(|url| url.scheme() == "https");
    let into_local = is_local(next) && !previous.first().is_some_and(is_local);
    !downgrade && !into_local
}

/// A loopback, link-local or unspecified IP literal, or a `localhost` name.
/// Names that resolve to such an address are not caught.
fn is_local(url: &Url) -> bool {
    let ip = match url.host() {
        Some(Host::Domain(domain)) => {
            let domain = domain.trim_end_matches('.');
            return domain == "localhost" || domain.ends_with(".localhost");
        }
        Some(Host::Ipv4(ip)) => IpAddr::V4(ip),
        Some(Host::Ipv6(ip)) => IpAddr::V6(ip),
        None => return false,
    };
    match ip.to_canonical() {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_link_local() || ip.is_unspecified(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unicast_link_local() || ip.is_unspecified(),
    }
}

/// Bound on a token or error body, which never needs more than a few kilobytes.
const SMALL_BODY_LIMIT: usize = 64 * 1024;

/// The body when it holds at most `limit` bytes, `None` when it holds more.
async fn read_capped(response: Response, limit: usize) -> Result<Option<Vec<u8>>, Error> {
    let known_size = response.content_length();
    if known_size.is_some_and(|size| size > limit as u64) {
        return Ok(None);
    }

    let capacity = known_size
        .and_then(|size| usize::try_from(size).ok())
        .unwrap_or_default();
    let stream = response.bytes_stream().map_err(IoError::other);
    let mut body = Vec::with_capacity(capacity);
    StreamReader::new(stream)
        .take(limit as u64 + 1)
        .read_to_end(&mut body)
        .await
        .map_err(|e| Error::Internal(format!("failed to read response body: {e}")))?;

    Ok((body.len() <= limit).then_some(body))
}

/// A `403` is terminal: the credential is valid but lacks the scope.
fn denied_if_forbidden(response: &Response) -> Result<(), Error> {
    if response.status() == StatusCode::FORBIDDEN {
        return Err(Error::Denied("Access forbidden".to_string()));
    }
    Ok(())
}

/// Read apart from [`parse_header`] because `Content-Type` may carry parameters.
fn response_media_type(response: &Response) -> Option<MediaType> {
    let content_type = response.headers().get(CONTENT_TYPE)?.to_str().ok()?;

    MediaType::from_content_type(content_type).ok()
}

fn parse_header<T: FromStr>(
    response: &Response,
    header: impl AsHeaderName + Display,
) -> Result<T, Error> {
    let name = header.to_string();
    response
        .headers()
        .get(header)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Internal(format!("missing or invalid '{name}' response header")))
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(try_from = "RegistryClientConfigFields")]
pub struct RegistryClientConfig {
    pub url: String,
    pub max_redirect: u8,
    /// Bounds establishing the connection (TCP + TLS handshake).
    pub connect_timeout_secs: u64,
    /// Bounds inactivity between reads during a transfer; a long but
    /// progressing blob transfer is never capped by a total deadline.
    pub read_timeout_secs: u64,
    pub tls: ClientTls,
    pub basic_auth: Option<BasicAuth>,
}

#[derive(Deserialize)]
struct RegistryClientConfigFields {
    url: String,
    #[serde(default = "RegistryClientConfig::default_max_redirect")]
    max_redirect: u8,
    #[serde(default = "RegistryClientConfig::default_connect_timeout_secs")]
    connect_timeout_secs: u64,
    #[serde(default = "RegistryClientConfig::default_read_timeout_secs")]
    read_timeout_secs: u64,
    #[serde(flatten)]
    tls: ClientTls,
    username: Option<String>,
    password: Option<Secret<String>>,
}

impl TryFrom<RegistryClientConfigFields> for RegistryClientConfig {
    type Error = String;

    fn try_from(fields: RegistryClientConfigFields) -> Result<Self, Self::Error> {
        Ok(Self {
            url: fields.url,
            max_redirect: fields.max_redirect,
            connect_timeout_secs: fields.connect_timeout_secs,
            read_timeout_secs: fields.read_timeout_secs,
            tls: fields.tls,
            basic_auth: BasicAuth::from_pair(fields.username, fields.password)?,
        })
    }
}

impl RegistryClientConfig {
    fn default_max_redirect() -> u8 {
        5
    }

    fn default_connect_timeout_secs() -> u64 {
        30
    }

    fn default_read_timeout_secs() -> u64 {
        300
    }
}

/// A blob body streamed from an upstream. `content_range` carries the window
/// the upstream says it served when it answered a ranged fetch with `206`; when
/// it is absent the reader carries the whole blob and `length` its full size.
pub struct FetchedBlob {
    pub length: u64,
    pub content_range: Option<ResponseRange>,
    pub reader: Box<dyn AsyncRead + Unpin + Send + Sync>,
}

#[derive(Debug)]
pub struct RegistryClient {
    pub url: String,
    client: Client,
    basic_auth: Option<BasicAuth>,
    cache: Arc<Cache>,
    /// One lock per token cache key, so an exchange only queues requests
    /// waiting for the same token.
    token_refresh_locks: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    max_manifest_size_bytes: usize,
}

impl RegistryClient {
    /// Scopes cached bearer tokens so clients never share across identities.
    fn auth_username(&self) -> Option<&str> {
        self.basic_auth.as_ref().map(|auth| auth.username.as_str())
    }

    /// Whether `url` is an http(s) URL on the configured registry's origin,
    /// the only place its credentials and upload sessions may go. The scheme
    /// goes first, as a `blob:` URL takes its inner URL's origin.
    fn on_registry_origin(&self, url: &Url) -> bool {
        matches!(url.scheme(), "http" | "https")
            && Url::parse(&self.url).is_ok_and(|registry| registry.origin() == url.origin())
    }

    #[must_use]
    pub fn new(
        url: String,
        client: Client,
        basic_auth: Option<BasicAuth>,
        cache: Arc<Cache>,
        max_manifest_size_bytes: usize,
    ) -> Self {
        Self {
            url,
            client,
            basic_auth,
            cache,
            token_refresh_locks: Mutex::default(),
            max_manifest_size_bytes,
        }
    }

    /// # Errors
    ///
    /// Returns [`Error::Initialization`] when the TLS files cannot be loaded or
    /// the HTTP client cannot be built.
    pub fn from_config(
        config: &RegistryClientConfig,
        cache: Arc<Cache>,
        max_manifest_size_bytes: usize,
    ) -> Result<Self, Error> {
        let max_redirect = usize::from(config.max_redirect);
        let redirect = Policy::custom(move |attempt| {
            if attempt.previous().len() > max_redirect {
                return attempt.error("too many redirects");
            }
            if redirect_allowed(attempt.url(), attempt.previous()) {
                return attempt.follow();
            }
            let refused = format!(
                "refusing redirect to {}",
                without_query(attempt.url().as_str())
            );
            attempt.error(refused)
        });
        // No whole-transfer deadline: a connect bound plus a per-read stall
        // bound so replicating a large blob is not capped by total time.
        let client = build_client(
            Client::builder()
                .redirect(redirect)
                .connect_timeout(Duration::from_secs(config.connect_timeout_secs))
                .read_timeout(Duration::from_secs(config.read_timeout_secs)),
            &config.tls,
        )
        .map_err(Error::Initialization)?;

        Ok(Self::new(
            config.url.clone(),
            client,
            config.basic_auth.clone(),
            cache,
            max_manifest_size_bytes,
        ))
    }

    async fn query(
        &self,
        method: &Method,
        accepted_types: &[MediaRange],
        location: &str,
        range: Option<&HeaderValue>,
    ) -> Result<Response, Error> {
        debug!("Requesting from upstream: {}", without_query(location));

        Ok(self
            .send_with_auth_retry_capturing(location, |auth| async move {
                self.build_request(method, accepted_types, location, auth.as_deref(), range)
                    .send()
                    .await
                    .map_err(|e| transport_error("HTTP request failed", e))
            })
            .await?
            .0)
    }

    /// Sends with the cached token, then once more with a refreshed one on a
    /// `401`, returning the auth header that produced the final response: a
    /// streamed upload `PUT` reuses it, since its session URL never challenges
    /// and a consumed stream cannot be replayed.
    async fn send_with_auth_retry_capturing<F, Fut>(
        &self,
        location: &str,
        send_once: F,
    ) -> Result<(Response, Option<String>), Error>
    where
        F: Fn(Option<String>) -> Fut,
        Fut: Future<Output = Result<Response, Error>>,
    {
        let cached_auth = self.cached_auth_header(location).await;
        let response = send_once(cached_auth.clone()).await?;

        if response.status() == StatusCode::UNAUTHORIZED {
            let token = self
                .refresh_auth_header(&response, cached_auth.as_deref())
                .await?;
            let response = send_once(Some(token.clone())).await?;
            // A token that was just obtained will not become valid on another
            // attempt, so this is terminal rather than a response to hand back.
            if response.status() == StatusCode::UNAUTHORIZED {
                return Err(Error::Unauthorized(
                    "Upstream rejected a freshly obtained token".to_string(),
                ));
            }
            denied_if_forbidden(&response)?;
            return Ok((response, Some(token)));
        }

        denied_if_forbidden(&response)?;
        Ok((response, cached_auth))
    }

    async fn cached_auth_header(&self, location: &str) -> Option<String> {
        match Url::parse(location) {
            Ok(url) => self.cached_auth_header_for_url(&url).await,
            Err(e) => {
                warn!("Unable to parse upstream URL for auth cache lookup: {e}");
                None
            }
        }
    }

    async fn refresh_auth_header(
        &self,
        response: &Response,
        attempted_auth: Option<&str>,
    ) -> Result<String, Error> {
        // The challenge of a host the registry redirected to names a realm
        // that host chose, so the registry's credentials never answer it.
        if !self.on_registry_origin(response.url()) {
            return Err(Error::Unauthorized(format!(
                "refusing a challenge from {}, off the registry's origin",
                without_query(response.url().as_str())
            )));
        }
        if let Some(auth_header) = self.cached_auth_header_for_url(response.url()).await
            && Some(auth_header.as_str()) != attempted_auth
        {
            return Ok(auth_header);
        }

        self.authenticate_with_cache(response, attempted_auth).await
    }

    async fn cached_auth_header_for_url(&self, url: &Url) -> Option<String> {
        let index_key = match token_index_cache_key(url, self.auth_username()) {
            Ok(key) => key,
            Err(e) => {
                warn!("Unable to build auth cache key: {e}");
                return None;
            }
        };

        let key = match self.cache.retrieve_value(&index_key).await {
            Ok(Some(key)) => key,
            Ok(None) => return None,
            Err(e) => {
                warn!("Unable to read upstream auth cache index: {e}");
                return None;
            }
        };

        self.cached_auth_header_for_key(&key).await
    }

    async fn cached_auth_header_for_key(&self, key: &str) -> Option<String> {
        match self.cache.retrieve_value(key).await {
            Ok(auth_header) => auth_header,
            Err(e) => {
                warn!("Unable to read upstream auth cache: {e}");
                None
            }
        }
    }

    fn build_request(
        &self,
        method: &Method,
        accepted_types: &[MediaRange],
        location: &str,
        auth_header: Option<&str>,
        range: Option<&HeaderValue>,
    ) -> RequestBuilder {
        let mut request = self.client.request(method.clone(), location);
        for accepted_type in accepted_types {
            request = request.header(ACCEPT, accepted_type.as_str());
        }
        if let Some(auth) = auth_header {
            request = request.header(AUTHORIZATION, auth);
        }
        if let Some(range) = range {
            request = request.header(RANGE, range);
        }
        request
    }

    /// # Errors
    ///
    /// Returns an error when the upstream request fails, rejects access, omits the
    /// size, or reports that the blob is unknown.
    pub async fn head_blob(&self, request: HeadBlobRequest) -> Result<u64, Error> {
        let location = client::blob_path(&self.url, &request.namespace, &request.digest);
        let response = require_success(
            self.query(&Method::HEAD, &request.accepted_types, &location, None)
                .await?,
            "head_blob",
            Error::BlobUnknown,
        )?;

        parse_header(&response, CONTENT_LENGTH)
    }

    /// HEAD-probes a blob for presence only: `Ok(true)` on any 2xx, `Ok(false)`
    /// on `404`, and an error on any other status or transport failure.
    ///
    /// # Errors
    ///
    /// Returns an error when the request fails or the downstream returns a
    /// non-success status other than `404`.
    pub async fn blob_exists(&self, request: HeadBlobRequest) -> Result<bool, Error> {
        let location = client::blob_path(&self.url, &request.namespace, &request.digest);
        let response = self
            .query(&Method::HEAD, &request.accepted_types, &location, None)
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(true);
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        Err(Error::Internal(format!(
            "blob_exists: downstream returned status {status}"
        )))
    }

    /// Lists every tag of a repository on the downstream, following `Link`
    /// rel="next" pagination.
    ///
    /// A `404` (repository absent downstream) yields an empty list rather than
    /// an error.
    ///
    /// # Errors
    ///
    /// Returns an error when a request fails, access is rejected, or a non-404
    /// page has a non-success status or unparseable body.
    #[instrument(skip(self))]
    pub async fn list_tags(&self, request: ListTagsRequest) -> Result<Vec<Tag>, Error> {
        let location = client::tags_list_path(&self.url, &request);
        self.list_paginated(&location, "list_tags", |body| {
            let parsed: TagsListResponse = serde_json::from_slice(body)
                .map_err(|e| Error::Internal(format!("failed to parse tags/list body: {e}")))?;
            Ok(parsed
                .tags
                .into_iter()
                .filter_map(|name| match Tag::try_from(name) {
                    Ok(tag) => Some(tag),
                    Err(e) => {
                        warn!("ignoring invalid tag in downstream tags/list: {e}");
                        None
                    }
                })
                .collect())
        })
        .await
    }

    /// Lists a subject's referrers on the remote, following `Link` rel="next"
    /// pagination. A remote that serves no referrers for the subject, or does
    /// not implement the endpoint, yields an empty list rather than an error.
    ///
    /// # Errors
    ///
    /// Returns an error when a request fails, access is rejected, or a non-404
    /// page has a non-success status or unparseable body.
    #[instrument(skip(self))]
    pub async fn list_referrers(
        &self,
        request: GetReferrersRequest,
    ) -> Result<Vec<Descriptor>, Error> {
        let location = client::referrers_path(&self.url, &request);
        self.list_paginated(&location, "list_referrers", |body| {
            // The listing is an image index, which is what the serving side
            // builds; anything else is not a referrers answer.
            match Manifest::from_slice(body).map(|index| index.content) {
                Ok(Content::Index { manifests }) => Ok(manifests),
                _ => Err(Error::Internal(
                    "failed to parse referrers body as an image index".to_string(),
                )),
            }
        })
        .await
    }

    async fn list_paginated<T, F>(
        &self,
        location: &str,
        op: &str,
        parse: F,
    ) -> Result<Vec<T>, Error>
    where
        F: Fn(&[u8]) -> Result<Vec<T>, Error>,
    {
        // Guards against non-terminating pagination: `visited` stops an exact
        // page-URL cycle; `MAX_PAGES` backstops endless distinct pages, and
        // `budget` bounds the bytes the whole walk reads.
        const MAX_PAGES: usize = 10_000;

        let mut budget = self.max_manifest_size_bytes;
        let mut items: Vec<T> = Vec::new();
        let mut next = Some(location.to_string());
        let mut visited = HashSet::new();

        while let Some(page_location) = next.take() {
            if visited.len() >= MAX_PAGES {
                return Err(Error::Internal(format!(
                    "{op} exceeded {MAX_PAGES} pages; remote pagination does not terminate"
                )));
            }
            if !visited.insert(page_location.clone()) {
                // Cyclic `rel="next"`: stop with what was gathered so far (a
                // partial list only under-reports).
                break;
            }

            let response = self.query(&Method::GET, &[], &page_location, None).await?;

            if response.status() == StatusCode::NOT_FOUND {
                return Ok(items);
            }
            if !response.status().is_success() {
                return Err(Error::Internal(format!(
                    "{op} failed with status {}",
                    response.status()
                )));
            }

            next = self.parse_next_link(&response);

            let body = read_capped(response, budget).await?.ok_or_else(|| {
                Error::Internal(format!(
                    "{op} exceeded {} bytes",
                    self.max_manifest_size_bytes
                ))
            })?;
            budget -= body.len();
            items.extend(parse(&body)?);
        }

        Ok(items)
    }

    /// The `Link` rel="next" URL, resolved against the response's final URL.
    fn parse_next_link(&self, response: &Response) -> Option<String> {
        let header = response.headers().get(LINK)?.to_str().ok()?;
        let target = client::next_page_target(header)?;
        let joined = response.url().join(target).ok()?;
        // A next link off the registry would send the paging request, and its
        // auth, to a host the upstream chose; stop paging rather than follow it.
        if !self.on_registry_origin(&joined) {
            warn!("refusing pagination Link '{joined}' off {}", self.url);
            return None;
        }
        Some(joined.to_string())
    }

    /// Streams a blob from the upstream registry, optionally under `range` (a
    /// `Range` header value).
    ///
    /// # Errors
    ///
    /// Returns an error when the upstream request fails, rejects access, omits required
    /// headers, cannot satisfy `range`, or reports that the blob is unknown.
    pub async fn get_blob(&self, request: GetBlobRequest) -> Result<FetchedBlob, Error> {
        let location = client::blob_path(&self.url, &request.namespace, &request.digest);
        // A formatted range is always a valid header value, so a failure here is
        // a bug rather than anything the upstream did.
        let range = request
            .range
            .map(HeaderValue::try_from)
            .transpose()
            .map_err(|e| Error::Internal(format!("unusable Range header: {e}")))?;
        let response = require_success(
            self.query(
                &Method::GET,
                &request.accepted_types,
                &location,
                range.as_ref(),
            )
            .await?,
            "get_blob",
            Error::BlobUnknown,
        )?;

        // RFC 9110 lets a server ignore `Range` and answer `200` with the whole
        // blob, so the status is what says which body arrived. A `206` without
        // `Content-Range` is a protocol fault: serving it as whole would hand
        // the client a truncated blob.
        let content_range = match response.status() {
            StatusCode::PARTIAL_CONTENT => Some(parse_header(&response, CONTENT_RANGE)?),
            _ => None,
        };
        let length = parse_header(&response, CONTENT_LENGTH)?;
        let stream = response.bytes_stream().map_err(IoError::other);

        Ok(FetchedBlob {
            length,
            content_range,
            reader: Box::new(StreamReader::new(stream)),
        })
    }

    /// Sends a HEAD request for a manifest and returns its metadata. The digest
    /// is absent when the upstream omits `Docker-Content-Digest`, which the OCI
    /// spec states as optional; with no body there is nothing to recompute it
    /// from, so callers decide what an unknown digest means.
    ///
    /// # Errors
    ///
    /// Returns an error when the upstream request fails, rejects access, omits required
    /// headers, or reports that the manifest is unknown.
    pub async fn head_manifest(
        &self,
        request: HeadManifestRequest,
    ) -> Result<ManifestHeadResponse, Error> {
        let location = client::manifest_path(&self.url, &request.namespace, &request.reference);
        let response = require_success(
            self.query(&Method::HEAD, &request.accepted_types, &location, None)
                .await?,
            "head_manifest",
            Error::ManifestUnknown,
        )?;

        let media_type = response_media_type(&response);
        let digest = parse_header(&response, DOCKER_CONTENT_DIGEST).ok();
        let size = parse_header(&response, CONTENT_LENGTH)?;

        Ok(ManifestHeadResponse {
            media_type,
            digest,
            size,
        })
    }

    /// Fetches a manifest body from the upstream registry. The digest is absent
    /// when the upstream omits `Docker-Content-Digest`, which the OCI spec
    /// states as optional; the body is authoritative, so the caller recomputes
    /// it under the algorithm its reference asked for, and a digest the body
    /// does not hash to is refused.
    ///
    /// # Errors
    ///
    /// Returns an error when the upstream request fails, rejects access, omits required
    /// headers, reports that the manifest is unknown, or the response body cannot be read or is
    /// not what its digest names.
    pub async fn get_manifest(
        &self,
        request: GetManifestRequest,
    ) -> Result<ManifestResponse, Error> {
        let location = client::manifest_path(&self.url, &request.namespace, &request.reference);
        let response = require_success(
            self.query(&Method::GET, &request.accepted_types, &location, None)
                .await?,
            "get_manifest",
            Error::ManifestUnknown,
        )?;

        let media_type = response_media_type(&response);
        let digest: Option<Digest> = parse_header(&response, DOCKER_CONTENT_DIGEST).ok();

        let limit = self.max_manifest_size_bytes;
        let body = read_capped(response, limit)
            .await?
            .ok_or(Error::ManifestBodyTooLarge { limit })?;
        if let Some(digest) = &digest
            && Digest::from_bytes(digest.algorithm(), &body) != *digest
        {
            return Err(Error::Internal(format!(
                "the remote registry sent a manifest that is not the {digest} it names"
            )));
        }

        Ok(ManifestResponse {
            media_type,
            digest,
            body,
        })
    }
}
