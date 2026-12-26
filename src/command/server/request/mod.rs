use std::io::Error as IoError;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use http_body_util::BodyExt;
use hyper::body::Body;
use hyper::header::{
    ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderName, HeaderValue,
    IF_NONE_MATCH, RANGE,
};
use hyper::{Error as HyperError, HeaderMap};
use tokio::io::AsyncRead;
use tokio::time::timeout;
use tokio_util::io::StreamReader;

use angos_oci::header::X_ANGOS_SOURCE_TIMESTAMP;
use angos_oci::http_range::{ByteWindow, RequestRange};
use angos_oci::server;
use angos_oci::{MediaRange, MediaType};

use crate::command::server::error::Error;

/// Set by the web UI to force an inline body instead of a presigned S3
/// redirect: a browser `fetch` cannot follow the cross-origin redirect (the
/// presigned URL carries no CORS headers) and loses `Docker-Content-Digest`.
/// OCI clients never send it, so their redirect fast path is unaffected.
pub const X_ANGOS_NO_REDIRECT: &str = "X-Angos-No-Redirect";

pub struct RequestHeaders<'a> {
    headers: &'a HeaderMap,
}

impl<'a> RequestHeaders<'a> {
    pub fn new(headers: &'a HeaderMap) -> Self {
        Self { headers }
    }

    pub fn accepted_content_types(&self) -> Vec<MediaRange> {
        server::accepted_content_types(self.headers)
    }

    pub fn content_length(&self) -> Result<Option<u64>, Error> {
        let mut values = self.headers.get_all(CONTENT_LENGTH).iter();
        let Some(first) = values.next() else {
            return Ok(None);
        };

        let content_length = parse_content_length(first)?;
        for value in values {
            if parse_content_length(value)? != content_length {
                return Err(Error::BadRequest(
                    "Conflicting Content-Length headers".to_string(),
                ));
            }
        }

        Ok(Some(content_length))
    }

    /// Whether the client asked to be served the body inline rather than a
    /// presigned S3 redirect (see [`X_ANGOS_NO_REDIRECT`]). Any non-empty value
    /// other than `0`/`false` disables the redirect.
    pub fn redirect_suppressed(&self) -> bool {
        let Some(value) = self.headers.get(X_ANGOS_NO_REDIRECT) else {
            return false;
        };
        let value = value.to_str().unwrap_or("").trim();
        !value.is_empty()
            && !value.eq_ignore_ascii_case("0")
            && !value.eq_ignore_ascii_case("false")
    }

    /// Whether `Accept-Encoding` takes `gzip`, which a zero weight refuses.
    pub fn accepts_gzip(&self) -> bool {
        for value in self.headers.get_all(ACCEPT_ENCODING) {
            let Ok(value) = value.to_str() else {
                continue;
            };
            for coding in value.split(',') {
                let name = coding.split(';').next().unwrap_or_default();
                if name.trim().eq_ignore_ascii_case("gzip") && server::quality(coding) > 0 {
                    return true;
                }
            }
        }
        false
    }

    /// The entity tags `If-None-Match` lists, weak ones without their `W/`:
    /// the header compares them weakly.
    pub fn if_none_match(&self) -> Vec<String> {
        let mut tags = Vec::new();
        for value in self.headers.get_all(IF_NONE_MATCH) {
            let Ok(value) = value.to_str() else {
                continue;
            };
            for tag in value.split(',') {
                let tag = tag.trim();
                tags.push(tag.strip_prefix("W/").unwrap_or(tag).to_string());
            }
        }
        tags
    }

    pub fn content_type(&self) -> Result<Option<MediaType>, Error> {
        let Some(content_type) = self.headers.get(CONTENT_TYPE) else {
            return Ok(None);
        };

        let content_type = content_type
            .to_str()
            .map_err(|error| Error::BadRequest(format!("Invalid Content-Type header: {error}")))?;

        MediaType::from_content_type(content_type)
            .map(Some)
            .map_err(|error| Error::BadRequest(error.to_string()))
    }

    /// Reads `X-Angos-Source-Timestamp` as an RFC 3339 instant for
    /// receiver-side last-writer-wins; a missing or malformed value yields
    /// `None`, disabling LWW rather than failing the request. A future-dated
    /// value is clamped to now so this client-settable header cannot pin a LWW
    /// win or postdate the stored `created_at`.
    pub fn source_timestamp(&self) -> Option<DateTime<Utc>> {
        let value = self
            .headers
            .get(X_ANGOS_SOURCE_TIMESTAMP)?
            .to_str()
            .ok()?
            .trim();
        if value.is_empty() {
            return None;
        }

        let parsed = DateTime::parse_from_rfc3339(value)
            .ok()?
            .with_timezone(&Utc);
        Some(parsed.min(Utc::now()))
    }

    /// The `Content-Range` window, spelled `<start>-<end>` as end-5 has a
    /// chunk declare it.
    pub fn chunk_range(&self) -> Result<Option<ByteWindow>, Error> {
        let Some(range_header) = self.header_str(CONTENT_RANGE)? else {
            return Ok(None);
        };

        ByteWindow::chunk_bounds(range_header)
            .map(Some)
            .map_err(|error| Error::RangeNotSatisfiable(error.to_string()))
    }

    /// The window a blob `GET` asks for, `None` when it names none, names
    /// several, or names one this server cannot read: RFC 9110 has a `Range`
    /// whose unit is unknown or whose syntax does not parse ignored and the
    /// whole representation served. A `416` is for a range that parses and
    /// cannot be met.
    pub fn blob_range(&self) -> Result<Option<RequestRange>, Error> {
        let Some(range_header) = self.header_str(RANGE)? else {
            return Ok(None);
        };

        Ok(RequestRange::parse(range_header).ok().flatten())
    }

    fn header_str(&self, header: HeaderName) -> Result<Option<&'a str>, Error> {
        self.headers
            .get(header)
            .map(|value| {
                value
                    .to_str()
                    .map_err(|error| Error::BadRequest(format!("Invalid header value: {error}")))
            })
            .transpose()
    }
}

fn parse_content_length(value: &HeaderValue) -> Result<u64, Error> {
    let value = value
        .to_str()
        .map_err(|error| Error::BadRequest(format!("Invalid Content-Length header: {error}")))?;

    value
        .trim()
        .parse::<u64>()
        .map_err(|error| Error::BadRequest(format!("Invalid Content-Length header value: {error}")))
}

/// How long a client may stay silent in the middle of its body. One that vanished
/// never says so, and its request would hold on to the upload it wrote to.
const MAX_SILENCE: Duration = Duration::from_secs(60);

pub fn incoming_into_async_read<B>(incoming: B) -> impl AsyncRead
where
    B: Body<Data = Bytes, Error = HyperError> + Unpin,
{
    let frames = stream::unfold(incoming.into_data_stream(), |mut frames| async {
        let frame = match timeout(MAX_SILENCE, frames.next()).await {
            Ok(frame) => frame?.map_err(IoError::other),
            Err(silence) => Err(silence.into()),
        };
        Some((frame, frames))
    });
    StreamReader::new(Box::pin(frames))
}

#[cfg(test)]
mod tests;
