use std::io::Error as IoError;
use std::pin::Pin;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::Stream;

use crate::error::Error;

/// An upload body; the `IoError` slot lets a reader surface I/O failures
/// inline.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, IoError>> + Send + 'static>>;

/// An in-flight S3 multipart upload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingMultipartUpload {
    pub key: String,
    pub upload_id: String,
    pub initiated_at: DateTime<Utc>,
}

/// One page of multipart uploads; both markers `None` ends the listing.
#[derive(Clone, Debug, Default)]
pub struct MultipartUploadPage {
    pub uploads: Vec<PendingMultipartUpload>,
    pub next_key_marker: Option<String>,
    pub next_upload_id_marker: Option<String>,
}

/// Refuses a body that is not as long as declared.
pub fn check_length(declared: Option<u64>, written: u64) -> Result<(), Error> {
    match declared {
        Some(declared) if declared != written => Err(Error::Backend(format!(
            "upload body mismatch: expected {declared} bytes, got {written}"
        ))),
        _ => Ok(()),
    }
}
