//! Blob storage: a single [`BlobStore`] over an [`ObjectStore`] plus an
//! optional [`PresignedStore`], shared by the FS and S3 backends.
//!
//! It is pure storage with no coordination of its own: writers rely on the
//! collector's grace period and the `v2/gc` marker protocol in the metadata
//! store.

pub mod config;
pub mod hashing;
pub mod in_place_upload;
mod multipart_cleanup;
pub mod upload_session;

use std::fmt::{self, Debug, Formatter};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};
use tokio::io::AsyncReadExt;
use tracing::{instrument, warn};

use angos_oci::{Algorithm, Digest};
use angos_storage::{
    BoxedReader, Error as StorageError, ObjectStore, Page, PresignedStore, UploadTarget, paginated,
};

use crate::registry::keys::{BLOBS_ROOT, DigestExt, Placement, namespace_dir};
use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
use crate::registry::{Error, pagination};
pub use config::{BlobStoreConfig, FsBackendConfig, S3BackendConfig};
pub use multipart_cleanup::OrphanMultipartUpload;

/// A missing object is an unknown blob to every reader below; any other
/// storage failure surfaces as itself.
fn blob_error(error: StorageError) -> Error {
    match error {
        StorageError::NotFound => Error::BlobUnknown,
        other => other.into(),
    }
}

/// An empty object under a non-empty content's digest (a faulty S3 copy can
/// leave one) reads as unknown, so it is refetched or re-pushed.
fn present_size(digest: &Digest, size: u64) -> Result<u64, Error> {
    if size == 0 && *digest != Digest::from_bytes(digest.algorithm(), []) {
        warn!("Blob {digest} is stored as an empty object, treating it as missing");
        return Err(Error::BlobUnknown);
    }
    Ok(size)
}

/// Fan-out for the per-shard page chains behind [`BlobStore::stream_blobs`].
const BLOB_LIST_CONCURRENCY: usize = 32;

/// Default lifetime of a presigned blob download URL.
pub const DEFAULT_PRESIGN_TTL_SECS: u64 = 1800;

/// Summary of an in-progress or completed upload session.
#[derive(Debug, Clone)]
pub struct UploadSummary {
    pub size: u64,
    pub started_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct BlobStore {
    /// Object reads/writes and the upload lifecycle. On FS the backend prunes
    /// its own empty ancestor directories on delete, so callers don't.
    object: Arc<dyn ObjectStore>,
    /// Presign backend and the lifetime of the URLs it signs; absent on FS,
    /// which streams instead.
    presign: Option<(Arc<dyn PresignedStore>, Duration)>,
    /// Concurrent directory scans an upload-namespace walk keeps in flight.
    namespace_walk_concurrency: NonZeroUsize,
    /// The largest blob [`Self::read`] buffers: only manifests are read whole.
    max_manifest_size_bytes: usize,
}

impl Debug for BlobStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobStore").finish_non_exhaustive()
    }
}

impl BlobStore {
    /// Construct a blob store over `object`, optionally with a `presign`
    /// backend for signed download URLs and the lifetime those URLs carry.
    #[must_use]
    pub fn new(
        object: Arc<dyn ObjectStore>,
        presign: Option<(Arc<dyn PresignedStore>, Duration)>,
    ) -> Self {
        BlobStore {
            object,
            presign,
            namespace_walk_concurrency: pagination::NAMESPACE_WALK_CONCURRENCY,
            max_manifest_size_bytes: DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        }
    }

    /// Set the concurrent directory-scan fan-out for upload-namespace walks.
    #[must_use]
    pub fn with_namespace_walk_concurrency(mut self, concurrency: NonZeroUsize) -> Self {
        self.namespace_walk_concurrency = concurrency;
        self
    }

    /// Set the size past which [`Self::read`] refuses a blob.
    #[must_use]
    pub fn with_max_manifest_size_bytes(mut self, limit: usize) -> Self {
        self.max_manifest_size_bytes = limit;
        self
    }

    /// The underlying object store, for raw key access outside the blob API
    /// (the scrub walk and test fixtures).
    #[must_use]
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.object
    }

    /// Streams every stored blob digest, unordered. Blobs are sharded by the
    /// hash's first two hex digits, so the shards are discovered with one
    /// children listing per algorithm and then walked as up to
    /// [`BLOB_LIST_CONCURRENCY`] concurrent page chains.
    pub fn stream_blobs(&self) -> impl Stream<Item = Result<Digest, Error>> + Send + '_ {
        stream::once(async move {
            let shards = self.collect_blob_shards().await?;
            Ok::<_, Error>(
                stream::iter(shards)
                    .map(move |(algorithm, shard)| Box::pin(self.shard_blobs(algorithm, &shard)))
                    .flatten_unordered(BLOB_LIST_CONCURRENCY),
            )
        })
        .try_flatten()
    }

    /// The existing `(algorithm, shard)` directories, one children listing per
    /// algorithm. Shard names are a small bounded set, so collecting them up
    /// front lets [`Self::stream_blobs`] be one flat concurrent fan-out.
    async fn collect_blob_shards(&self) -> Result<Vec<(Algorithm, String)>, Error> {
        let mut shards = Vec::new();
        for algorithm in Algorithm::supported_algorithms() {
            let root = format!("{BLOBS_ROOT}/{algorithm}/");
            let names = paginated(move |token| {
                let root = root.clone();
                async move {
                    let page = self.object.list_children(&root, 1000, token, None).await?;
                    Ok::<_, Error>(Page {
                        items: page.sub_prefixes,
                        next_token: page.next_token,
                    })
                }
            })
            .try_collect::<Vec<String>>()
            .await?;
            shards.extend(names.into_iter().map(|shard| (*algorithm, shard)));
        }
        Ok(shards)
    }

    /// One shard directory's blobs, a listing page at a time. The returned
    /// stream borrows only `self`, `shard` being consumed into the owned
    /// prefix up front.
    fn shard_blobs<'a>(
        &'a self,
        algorithm: Algorithm,
        shard: &str,
    ) -> impl Stream<Item = Result<Digest, Error>> + Send + use<'a> {
        let prefix = format!("{BLOBS_ROOT}/{algorithm}/{shard}/");
        paginated(move |token| {
            let prefix = prefix.clone();
            async move {
                let page = self.object.list(&prefix, 1000, token).await?;
                let blobs: Vec<Digest> = page
                    .items
                    .into_iter()
                    .filter_map(|key| {
                        let hash = key.strip_suffix("/data")?;
                        Digest::with_algorithm(algorithm, hash).ok()
                    })
                    .collect();
                Ok(Page {
                    items: blobs,
                    next_token: page.next_token,
                })
            }
        })
    }

    /// The whole blob, refused before any byte is buffered when it is larger
    /// than a manifest may be, since clients choose some of the digests read.
    #[instrument(skip(self))]
    pub async fn read(&self, digest: &Digest) -> Result<Vec<u8>, Error> {
        let (reader, size) = self
            .reader_at(digest, Placement::Digest, None, None)
            .await?;
        let limit = self.max_manifest_size_bytes;
        if size > limit as u64 {
            return Err(Error::ManifestBodyTooLarge { limit });
        }
        let mut body = Vec::new();
        reader.take(size).read_to_end(&mut body).await?;
        Ok(body)
    }

    /// The bytes of the manifest `digest`: those its record holds `inline`, or
    /// at the digest path, where 1.14 stored them.
    pub async fn manifest_body(
        &self,
        digest: &Digest,
        inline: Option<String>,
    ) -> Result<Vec<u8>, Error> {
        match inline {
            Some(body) => Ok(body.into_bytes()),
            None => self.read(digest).await,
        }
    }

    pub async fn size(&self, digest: &Digest) -> Result<u64, Error> {
        self.size_at(digest, Placement::Digest).await
    }

    /// The size of the bytes stored for `digest` at `placement`.
    #[instrument(skip(self))]
    pub async fn size_at(&self, digest: &Digest, placement: Placement) -> Result<u64, Error> {
        let size = self
            .object
            .head(&placement.path(digest))
            .await
            .map_err(blob_error)?
            .size;
        present_size(digest, size)
    }

    /// The blob bytes' last-modified time, or `None` when the backend records
    /// none. Age-gates orphan-grant cleanup so an in-flight push, which grants
    /// ownership before linking the manifest, is never reaped.
    #[instrument(skip(self))]
    pub async fn last_modified(&self, digest: &Digest) -> Result<Option<DateTime<Utc>>, Error> {
        self.object
            .head(&digest.blob_path())
            .await
            .map(|meta| meta.last_modified)
            .map_err(blob_error)
    }

    /// Reads the bytes stored for `digest` at `placement`, returning their
    /// whole size. `recorded` is the size the grant states: a failed append
    /// may have left more than that, and fewer bytes are not the blob.
    #[instrument(skip(self))]
    pub async fn reader_at(
        &self,
        digest: &Digest,
        placement: Placement,
        recorded: Option<u64>,
        start_offset: Option<u64>,
    ) -> Result<(BoxedReader, u64), Error> {
        let (reader, stored) = self
            .object
            .get_stream(&placement.path(digest), start_offset)
            .await
            .map_err(blob_error)?;
        let Some(size) = recorded else {
            return Ok((reader, present_size(digest, stored)?));
        };
        if stored < size {
            warn!("Blob {digest} has {stored} bytes of {size}, treating it as missing");
            return Err(Error::BlobUnknown);
        }
        let left = size.saturating_sub(start_offset.unwrap_or_default());
        Ok((Box::new(reader.take(left)), size))
    }

    pub async fn delete_blob(&self, digest: &Digest) -> Result<(), Error> {
        self.delete_at(digest, Placement::Digest).await
    }

    /// Delete the bytes stored for `digest` at `placement`, and what an upload
    /// that could not be finished may have left open there.
    #[instrument(skip(self))]
    pub async fn delete_at(&self, digest: &Digest, placement: Placement) -> Result<(), Error> {
        match placement {
            Placement::Digest => self.object.delete_prefix(&digest.blob_dir()).await?,
            Placement::Id(id) => {
                let (key, scratch) = (id.data_path(), id.scratch_dir());
                let target = UploadTarget {
                    key: &key,
                    scratch: &scratch,
                };
                self.object.discard_upload(target).await?;
            }
        }
        Ok(())
    }

    /// Delete a namespace's repository subtree (its in-flight uploads) by raw
    /// on-disk name, so scrub can reclaim an upload directory whose name fails
    /// `Namespace` validation.
    #[instrument(skip(self))]
    pub async fn delete_namespace_directory(&self, name: &str) -> Result<(), Error> {
        let prefix = namespace_dir(name)
            .ok_or_else(|| Error::Internal(format!("unsafe namespace directory name: '{name}'")))?;
        self.object.delete_prefix(&prefix).await?;
        Ok(())
    }

    /// Write `body` directly at the content-addressed blob path, for small
    /// in-memory content such as manifest bodies. The digest fixes both path
    /// and bytes, and fresh bytes sit inside the collector's grace period, so
    /// no reclaim can race this.
    #[instrument(skip(self, body))]
    pub async fn put_blob(&self, digest: &Digest, body: Bytes) -> Result<(), Error> {
        self.object.put(&digest.blob_path(), body).await?;
        Ok(())
    }

    /// Generate a presigned download URL for the bytes stored for `digest` at
    /// `placement`, or `Ok(None)` when no presign backend was wired.
    #[instrument(skip(self))]
    pub async fn presigned_url_at(
        &self,
        digest: &Digest,
        placement: Placement,
        content_type: Option<&str>,
    ) -> Result<Option<String>, Error> {
        let Some((presign, ttl)) = &self.presign else {
            return Ok(None);
        };
        let path = placement.path(digest);
        let url = presign.presign_get(&path, *ttl, content_type).await?;
        Ok(Some(url))
    }
}

#[cfg(test)]
mod tests;
