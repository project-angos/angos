use std::io::Error as IoError;
use std::pin::Pin;

use angos_s3_client::UploadedPart;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::claim::{IsCurrent, Taken, take};
use crate::error::Error;
use crate::object::ObjectStore;

/// An upload body; the `IoError` slot lets a reader surface I/O failures
/// inline.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, IoError>> + Send + 'static>>;

/// What the claims that close an upload begin with, unlike those of an append.
const FINISH: &[u8] = b"finish ";
const CANCEL: &[u8] = b"cancel ";

/// Who closes an upload: what each writes under the claim it takes tells it from
/// the other, and from an append's.
#[derive(Clone, Copy, Debug)]
pub enum Closing<'a> {
    /// With the record of [`ObjectStore::close_upload`].
    Finish(&'a [u8]),
    Cancel,
}

impl Closing<'_> {
    pub fn claim(self, progress: &UploadProgress) -> Bytes {
        match self {
            Closing::Finish(record) => [FINISH, record].concat().into(),
            // No two appends leave the same number of claims behind, so this
            // tells also which bytes are meant.
            Closing::Cancel => [CANCEL, progress.claims.to_string().as_bytes()]
                .concat()
                .into(),
        }
    }

    /// Whether a claim that holds `held` closed the upload.
    pub fn closes(held: &[u8]) -> bool {
        held.starts_with(FINISH) || held.starts_with(CANCEL)
    }
}

/// Where an in-place upload writes.
#[derive(Clone, Copy, Debug)]
pub struct UploadTarget<'a> {
    /// The object itself, a key no other upload ever uses.
    pub key: &'a str,
    /// A directory for the backend's own state, which `discard_upload` deletes
    /// whole: nothing else may be in it, the caller's session included.
    pub scratch: &'a str,
}

/// How far an in-place upload got. The caller stores it between two calls and
/// reads only `size`: the rest is the backend's own, which it recovers from
/// nowhere else.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct UploadProgress {
    /// Bytes appended so far.
    pub size: u64,
    /// The S3 multipart upload the parts belong to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<UploadedPart>,
    /// The scratch object holding the bytes past the last part. Without one,
    /// bytes in no part are at the target key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<String>,
    /// The tail the last append built on, which the next one deletes: until then
    /// the caller may have to go on from the progress before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folded: Option<String>,
    /// How many claims were taken so far, which is the number of the next.
    #[serde(default)]
    pub claims: u64,
}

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

/// The key of claim `number`, which an append or the closing takes.
pub fn claim_key(target: UploadTarget<'_>, number: u64) -> String {
    format!("{}/chunk.{number}", target.scratch)
}

/// A name for a scratch object that no other request ever writes to.
pub fn new_tail() -> String {
    format!("tail.{}", Uuid::new_v4().simple())
}

pub fn tail_key(target: UploadTarget<'_>, name: &str) -> String {
    format!("{}/{name}", target.scratch)
}

/// The key that holds the bytes of `progress` no part holds.
pub fn pending_key(target: UploadTarget<'_>, progress: &UploadProgress) -> String {
    let tail = progress.tail.as_ref();
    tail.map_or_else(|| target.key.to_string(), |tail| tail_key(target, tail))
}

/// `body` unless it is known or turns out to be empty, so that an empty append
/// claims no offset.
pub async fn non_empty(
    mut body: ByteStream,
    len: Option<u64>,
) -> Result<Option<ByteStream>, Error> {
    if let Some(len) = len {
        return Ok((len > 0).then_some(body));
    }
    while let Some(frame) = body.next().await {
        let frame = frame?;
        if !frame.is_empty() {
            let first = stream::once(async move { Ok(frame) });
            return Ok(Some(Box::pin(first.chain(body))));
        }
    }
    Ok(None)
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

/// Takes the claim behind `progress` for good, so that no append can grow the
/// upload any more, and so that a finish and a cancel cannot both go on.
pub async fn close_upload(
    store: &(impl ObjectStore + ?Sized),
    target: UploadTarget<'_>,
    progress: &UploadProgress,
    closing: Closing<'_>,
    current: Option<&IsCurrent<'_>>,
) -> Result<Taken, Error> {
    let name = |number| claim_key(target, number);
    let content = closing.claim(progress);
    take(store, &name, progress.claims, &content, current).await
}

/// The record that [`ObjectStore::close_upload`] closed the upload at `target`
/// with, whatever its caller stored elsewhere: something may refer to the object
/// then. `None` for an upload that is open or was cancelled.
///
/// # Errors
///
/// Returns an error when the store fails to answer.
pub async fn closing_record(
    store: &(impl ObjectStore + ?Sized),
    target: UploadTarget<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let mut last: Option<u64> = None;
    let mut names = store.list_in_order(target.scratch);
    while let Some(name) = names.try_next().await? {
        let number = name.strip_prefix("chunk.");
        last = last.max(number.and_then(|number| number.parse().ok()));
    }
    let Some(last) = last else {
        return Ok(None);
    };
    // Nothing follows the claim of the closing.
    match store.get(&claim_key(target, last)).await {
        Ok(claim) => Ok(claim.strip_prefix(FINISH).map(<[u8]>::to_vec)),
        Err(Error::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}
