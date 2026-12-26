//! Durable upload progress and the orchestration that drives it.
//!
//! Everything an upload must survive a crash with lives under the container
//! `v2/repositories/<namespace>/_uploads/<session_id>/`: the `session.json`
//! record (last activity, committed offset, hasher checkpoint), the assembled
//! `data` bytes, the S3-only `staged/<offset>` remainder, and one
//! `chunk/<offset>` claim per chunk written. A chunk that takes the place of one
//! that failed or whose server died has a claim `takeover/<offset>.<n>`: what
//! the first one still writes may land in the bytes, which both share, so the
//! blob is read back before it is published.
//!
//! The backend owns the upload mechanics behind its keyed `ObjectStore`
//! methods, so nothing about them is persisted here.

use std::collections::VecDeque;
use std::io::Cursor;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use futures_util::stream::{self, FuturesUnordered, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt as _, copy, sink};
use tokio_util::io::ReaderStream;
use tracing::{instrument, warn};

use angos_oci::{Algorithm, Digest, Namespace, UploadSessionId};
use angos_storage::{Claim, Error as StorageError, Page, paginated};

use crate::registry::Error;
use crate::registry::blob_store::hashing::{Hasher, HashingReader, hashing_stream};
use crate::registry::blob_store::{BlobStore, UploadSummary};
use crate::registry::keys::{NamespaceExt, Placement, REPOS_ROOT};

/// Bytes peeked from a chunked (`None`) body to tell an empty finalize from
/// one carrying data.
const PEEK_FRAME_SIZE: usize = 8 * 1024;

/// The directory of the claims that took the place of another.
const TAKEOVERS: &str = "takeover";

/// The durable `session.json`: an upload's progress as of its last write.
#[derive(Serialize, Deserialize)]
pub struct SessionFile {
    /// Refreshed on each write so prune's upload sweep ages sessions on
    /// activity rather than creation.
    pub last_activity: DateTime<Utc>,
    /// Bytes written and hashed so far.
    pub committed_offset: u64,
    /// Base64 of the hasher checkpoint at `committed_offset`, so a crash does
    /// not force re-reading those bytes.
    pub hash_state: String,
    /// Whether the last chunk was below [`BlobStore::min_chunk_size`], which
    /// only an upload's last may be.
    #[serde(default)]
    pub short_chunk: bool,
}

impl SessionFile {
    /// Decode `session.json`, checkpoint included. Any other shape reads as
    /// [`Error::Corrupt`], which prune's upload sweep treats as a session that
    /// can never complete.
    pub fn decode(raw: &[u8]) -> Result<Self, Error> {
        let file: Self = serde_json::from_slice(raw)
            .map_err(|e| Error::Corrupt(format!("upload session record: {e}")))?;
        file.hash_context()?;
        Ok(file)
    }

    /// The hasher checkpoint at `committed_offset`.
    fn hash_context(&self) -> Result<Vec<u8>, Error> {
        BASE64_STANDARD
            .decode(&self.hash_state)
            .map_err(|e| Error::Corrupt(format!("upload session hash state: {e}")))
    }
}

impl BlobStore {
    pub async fn read_session(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
    ) -> Result<SessionFile, Error> {
        let key = namespace.upload_session_path(session_id);
        match self.object.get(&key).await {
            Ok(raw) => SessionFile::decode(&raw),
            Err(StorageError::NotFound) => Err(Error::BlobUploadUnknown),
            Err(e) => Err(e.into()),
        }
    }

    /// Persist `record` as one atomic `session.json` put.
    async fn write_session(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        record: &SessionFile,
    ) -> Result<(), Error> {
        let key = namespace.upload_session_path(session_id);
        self.object
            .put(&key, Bytes::from(serde_json::to_vec(record)?))
            .await?;
        Ok(())
    }

    /// Streams every in-flight upload UUID in `namespace` lazily, unsorted;
    /// at most one listing page is buffered.
    pub fn stream_uploads(
        &self,
        namespace: &Namespace,
    ) -> impl Stream<Item = Result<UploadSessionId, Error>> + Send + '_ {
        let root = format!("{}/", namespace.uploads_root_dir());
        paginated(move |token| {
            let root = root.clone();
            async move {
                let page = self.object.list_children(&root, 1000, token, None).await?;
                // A directory naming no session is scrub's to quarantine.
                let sessions: Vec<UploadSessionId> = page
                    .sub_prefixes
                    .iter()
                    .filter_map(|name| name.parse().ok())
                    .collect();
                Ok(Page {
                    items: sessions,
                    next_token: page.next_token,
                })
            }
        })
    }

    /// Every namespace with an upload session, unpaginated and unsorted;
    /// `scope` restricts the walk to one repository's subtree. It must walk
    /// this store, since the metadata catalog keys namespaces off `_manifests`
    /// and would miss an upload-only namespace on a split backend.
    ///
    /// `_`-prefixed children are never descended into, so that substructure
    /// is not mistaken for nested namespaces.
    #[instrument(skip(self))]
    pub async fn collect_upload_namespaces(
        &self,
        scope: Option<&str>,
    ) -> Result<Vec<Namespace>, Error> {
        // The scoped walk keeps the repository segment in the names it
        // returns, so the prefix carries it back into each namespace.
        let root = match scope {
            Some(repository) => (
                format!("{REPOS_ROOT}/{repository}"),
                format!("{repository}/"),
            ),
            None => (REPOS_ROOT.to_string(), String::new()),
        };

        let mut namespaces = Vec::new();
        let mut backlog = VecDeque::from([root]);
        let mut in_flight = FuturesUnordered::new();
        while !(backlog.is_empty() && in_flight.is_empty()) {
            while in_flight.len() < self.namespace_walk_concurrency.get() {
                let Some((path, prefix)) = backlog.pop_front() else {
                    break;
                };
                in_flight.push(async move {
                    let children = self.object.list_all_children(&path).await;
                    (path, prefix, children)
                });
            }
            let Some((path, prefix, children)) = in_flight.next().await else {
                break;
            };
            let mut is_namespace = false;
            for entry in children?.sub_prefixes {
                if entry == "_uploads" {
                    is_namespace = true;
                } else if !entry.starts_with('_') {
                    backlog.push_back((format!("{path}/{entry}"), format!("{prefix}{entry}/")));
                }
            }
            // A directory whose name is not a namespace is dropped rather than
            // surfaced, as the tag walk does for tags: scrub reports and
            // reclaims such directories, so the drop is silent.
            if is_namespace
                && let Ok(namespace) =
                    Namespace::try_new(prefix.strip_suffix('/').unwrap_or(&prefix))
            {
                namespaces.push(namespace);
            }
        }
        Ok(namespaces)
    }

    /// Opens an upload session at a fresh id, returning the record it wrote.
    /// `algorithm` is the one the client said it would close with, letting
    /// the session checkpoint that hash alone; without it every supported
    /// algorithm must be kept, since the digest is only known at the closing
    /// `PUT`.
    #[instrument(skip(self))]
    pub async fn create_upload(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        algorithm: Option<Algorithm>,
    ) -> Result<SessionFile, Error> {
        let hasher = match algorithm {
            Some(algorithm) => Hasher::for_algorithm(algorithm),
            None => Hasher::new(),
        };
        let record = SessionFile {
            last_activity: Utc::now(),
            committed_offset: 0,
            hash_state: BASE64_STANDARD.encode(hasher.checkpoint()?),
            short_chunk: false,
        };
        self.write_session(namespace, session_id, &record).await?;
        Ok(record)
    }

    /// The smallest chunk a session takes before its last, if the store has one.
    #[must_use]
    pub fn min_chunk_size(&self) -> Option<u64> {
        self.object.min_chunk_size()
    }

    /// Append the final chunk to the session `record` holds and return its
    /// digest under `algorithm` plus the total size. A session holding bytes
    /// resumes its checkpoint, which lets an upload whose algorithm was unknown
    /// during PATCH close under any supported one; an empty one hashes the
    /// body under `algorithm` alone.
    #[instrument(skip(self, record, stream))]
    pub async fn write_upload(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        record: SessionFile,
        stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
        content_length: Option<u64>,
        algorithm: Algorithm,
    ) -> Result<(Digest, u64), Error> {
        let hasher = if record.committed_offset > 0 {
            Hasher::resume(&record.hash_context()?)?
        } else {
            Hasher::for_algorithm(algorithm)
        };
        let (hasher, size) = self
            .append(
                namespace,
                session_id,
                record,
                stream,
                content_length,
                hasher,
            )
            .await?;
        Ok((hasher.digest(algorithm)?, size))
    }

    /// Append a chunk to the session `record` holds without finalizing,
    /// returning the live hasher and the new total. PATCH discards the hasher;
    /// the PUT finalizes the digest.
    #[instrument(skip(self, record, stream))]
    pub async fn append_upload(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        record: SessionFile,
        stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
        content_length: Option<u64>,
    ) -> Result<(Hasher, u64), Error> {
        let hasher = Hasher::resume(&record.hash_context()?)?;
        self.append(
            namespace,
            session_id,
            record,
            stream,
            content_length,
            hasher,
        )
        .await
    }

    /// Append `stream` to the session through `hasher`, persisting the updated
    /// hash state and size, and return the live hasher plus the new total.
    /// `record` is the session as its caller just read it, so a chunk costs
    /// one session read.
    async fn append(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        mut record: SessionFile,
        mut stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
        content_length: Option<u64>,
        hasher: Hasher,
    ) -> Result<(Hasher, u64), Error> {
        if content_length == Some(0) {
            return Ok((hasher, record.committed_offset));
        }

        // A chunked finalize with an empty body must short-circuit like the
        // `Some(0)` branch rather than round-trip for zero bytes, so peek one
        // frame and chain it back ahead of the stream when it carries data.
        let stream: Box<dyn AsyncRead + Unpin + Send + Sync> = if content_length.is_none() {
            let mut peek = BytesMut::with_capacity(PEEK_FRAME_SIZE);
            stream
                .read_buf(&mut peek)
                .await
                .map_err(|e| Error::Internal(e.to_string()))?;
            if peek.is_empty() {
                return Ok((hasher, record.committed_offset));
            }
            Box::new(Cursor::new(peek.freeze()).chain(stream))
        } else {
            stream
        };

        // Two appends resuming one offset would store one's bytes under the
        // other's checkpoint, so only the holder of the last claim writes.
        let committed = record.committed_offset;
        let container = namespace.upload_container_path(session_id);
        let name = |number| match number {
            0 => format!("{container}/chunk/{committed}"),
            number => format!("{container}/{TAKEOVERS}/{committed}.{number}"),
        };
        let current = || {
            async {
                match self
                    .object
                    .get(&namespace.upload_session_path(session_id))
                    .await
                {
                    Ok(raw) => Ok(SessionFile::decode(&raw)
                        .is_ok_and(|session| session.committed_offset == committed)),
                    Err(StorageError::NotFound) => Ok(false),
                    Err(e) => Err(e),
                }
            }
            .boxed()
        };
        let store = &self.object;
        let mut claim = Claim::take(store.as_ref(), name, 0, Some(&current)).await?;
        let upload_path = namespace.upload_path(session_id);

        let takes_over = claim.number > 0;
        let append = async {
            if takes_over {
                self.restage(&upload_path, committed).await?;
            }
            let hashing_reader = HashingReader::new(stream, hasher);
            let (body_stream, finish) = hashing_stream(hashing_reader, content_length);

            let write_result = self
                .object
                .write_upload(&upload_path, body_stream, content_length)
                .await;
            let hash_result = finish.await.map_err(|e| Error::Internal(e.to_string()))?;
            // A hash-task error wins over the storage error it triggered.
            let (backend_total, hasher, written) = match (write_result, hash_result) {
                (Ok(size), Ok((hasher, written))) => (size, hasher, written),
                (_, Err(e)) => return Err(e),
                (Err(e), Ok(_)) => return Err(e.into()),
            };

            // The staged object must be exactly what this session hashed: the
            // checkpoint's bytes plus this call's. A surplus is an orphaned tail a
            // write left behind after durably storing bytes it never checkpointed,
            // so the digest would vouch for content the stored object does not
            // hold. Fail the session closed here rather than promote it at the PUT.
            let hashed_total = record
                .committed_offset
                .checked_add(written)
                .ok_or_else(|| Error::Internal("upload size overflow".to_string()))?;
            if backend_total != hashed_total {
                warn!(
                    "Upload session staged {backend_total} bytes but hashed {hashed_total}, failing closed"
                );
                return Err(Error::DigestInvalid);
            }

            record.hash_state = BASE64_STANDARD.encode(hasher.checkpoint()?);
            record.committed_offset = hashed_total;
            record.last_activity = Utc::now();
            record.short_chunk = self.min_chunk_size().is_some_and(|min| written < min);
            self.write_session(namespace, session_id, &record).await?;

            Ok((hasher, hashed_total))
        };
        let appended = claim.hold(store.as_ref(), Box::pin(append)).await;
        match &appended {
            Ok(_) => {}
            // It can never complete.
            Err(Error::DigestInvalid) => {
                let _ = self.delete_upload(namespace, session_id).await;
            }
            // Best-effort, so a failed chunk can be retried at the same offset.
            Err(_) => claim.release(store.as_ref()).await,
        }
        appended
    }

    /// Have the upload at `key` hold its first `committed` bytes alone, without
    /// those of a chunk that no session tells of.
    async fn restage(&self, key: &str, committed: u64) -> Result<(), Error> {
        let nothing = Box::pin(stream::empty());
        let held = self.object.write_upload(key, nothing, Some(0)).await?;
        if held == committed {
            return Ok(());
        }
        if committed == 0 {
            return Ok(self.object.abort_upload(key).await?);
        }
        // A backend may keep the bytes elsewhere until then.
        self.object.complete_upload(key).await?;
        let (staged, held) = self.object.get_stream(key, None).await?;
        if held < committed {
            warn!("Upload session staged {held} of its {committed} bytes, failing closed");
            return Err(Error::DigestInvalid);
        }
        // What a request that is not dead yet writes from now on is to what is gone.
        self.object.abort_upload(key).await?;
        let body = Box::pin(ReaderStream::new(staged.take(committed)));
        self.object.write_upload(key, body, Some(committed)).await?;
        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn upload_summary(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
    ) -> Result<UploadSummary, Error> {
        let record = self.read_session(namespace, session_id).await?;
        Ok(UploadSummary {
            size: record.committed_offset,
            started_at: record.last_activity,
        })
    }

    /// Finish the upload and promote the assembled data to where the blob is to
    /// be.
    ///
    /// The session record is consumed up front, so a re-run returns
    /// [`Error::BlobUploadUnknown`] instead of re-finalizing an already
    /// completed upload, which on S3 would overwrite the blob with an empty
    /// object.
    ///
    /// The assembled object must be exactly `hashed_size` long, or its bytes
    /// do not hash to `digest` and it is rejected rather than promoted.
    #[instrument(skip(self))]
    pub async fn complete_upload(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        digest: &Digest,
        hashed_size: u64,
        placement: Placement,
    ) -> Result<(), Error> {
        // Tells whether the record exists, and whether a request may have
        // written what no session tells of.
        let container = namespace.upload_container_path(session_id);
        let found = self.object.list_all_children(&container).await?;
        let session_key = namespace.upload_session_path(session_id);
        let is_session = |name: &String| format!("{container}/{name}") == session_key;
        if !found.objects.iter().any(is_session) {
            return Err(Error::BlobUploadUnknown);
        }
        self.object.delete(&session_key).await?;

        let upload_key = namespace.upload_path(session_id);
        self.object.complete_upload(&upload_key).await?;

        // An append that fails after durably writing bytes leaves staged data
        // the checkpoint never recorded, and the resume that follows hashes
        // only its own bytes, so only the size can show the divergence.
        let staged_size = self.object.head(&upload_key).await?.size;
        if staged_size != hashed_size {
            warn!("Staged {staged_size} bytes but hashed {hashed_size}, refusing to promote");
            let _ = self.delete_upload(namespace, session_id).await;
            return Err(Error::DigestInvalid);
        }
        if found.sub_prefixes.iter().any(|name| name == TAKEOVERS)
            && !self.hashes_to(&upload_key, digest, hashed_size).await?
        {
            warn!("Staged other bytes than those hashed, refusing to promote");
            let _ = self.delete_upload(namespace, session_id).await;
            return Err(Error::DigestInvalid);
        }

        let blob_key = placement.path(digest);
        self.object
            .promote_upload(&upload_key, &blob_key, hashed_size)
            .await?;

        // Best-effort sweep; scrub reclaims whatever is left.
        let _ = self.object.delete_prefix(&container).await;

        Ok(())
    }

    /// Whether the first `size` bytes at `key` hash to `digest`.
    async fn hashes_to(&self, key: &str, digest: &Digest, size: u64) -> Result<bool, Error> {
        let (staged, _) = self.object.get_stream(key, None).await?;
        let hasher = Hasher::for_algorithm(digest.algorithm());
        let mut reader = HashingReader::new(staged.take(size), hasher);
        copy(&mut reader, &mut sink()).await?;
        Ok(reader.into_hasher().digest(digest.algorithm())? == *digest)
    }

    /// Abort the upload and delete the session artifacts plus any staged
    /// bytes. Idempotent.
    #[instrument(skip(self))]
    pub async fn delete_upload(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
    ) -> Result<(), Error> {
        let upload_path = namespace.upload_path(session_id);
        let _ = self.object.abort_upload(&upload_path).await;

        let container = namespace.upload_container_path(session_id);
        self.object.delete_prefix(&container).await?;
        Ok(())
    }
}
