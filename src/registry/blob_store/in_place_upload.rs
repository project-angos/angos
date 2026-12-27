//! Uploads that write their bytes once, where they stay.
//!
//! An upload writes to [`BlobId::data_path`], and its session is at
//! [`BlobId::session_path`]: what a client may still ask of it, and the
//! backend's own progress. It outlives the closing request, until the
//! collector's sweeper of the sessions meets it.

use std::collections::HashSet;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncRead;
use tracing::instrument;

use angos_oci::{Algorithm, Digest, Namespace};
use angos_storage::{
    Claim, Error as StorageError, Taken, UploadProgress, UploadTarget, closing_record,
};

use crate::registry::Error;
use crate::registry::blob_store::BlobStore;
use crate::registry::blob_store::hashing::{Hasher, HashingReader, hashing_stream};
use crate::registry::keys::{BlobId, UP_ROOT, UniqueId};

/// The session of an upload, as its last chunk left it.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InPlaceSession {
    pub namespace: Namespace,
    /// Tells whether a request may still be at work on it.
    pub last_activity: DateTime<Utc>,
    /// Base64 of the hasher checkpoint at `progress`.
    hash_state: String,
    pub progress: UploadProgress,
    /// Whether the last chunk was below [`BlobStore::min_chunk_size`].
    #[serde(default)]
    short_chunk: bool,
    /// What the closing request found the bytes to be, once it closed the upload
    /// for every other one. From then on a grant may name them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<Digest>,
    /// Nothing can be asked of it any more. The sweeper deletes what keeps it
    /// closed.
    #[serde(default)]
    pub cancelled: bool,
}

impl InPlaceSession {
    /// Of an upload with no byte yet, `algorithm` being the one the client said
    /// it would close it with.
    pub fn try_new(namespace: &Namespace, algorithm: Option<Algorithm>) -> Result<Self, Error> {
        let hasher = algorithm.map_or_else(Hasher::new, Hasher::for_algorithm);
        Ok(Self {
            namespace: namespace.clone(),
            last_activity: Utc::now(),
            hash_state: BASE64_STANDARD.encode(hasher.checkpoint()?),
            progress: UploadProgress::default(),
            short_chunk: false,
            digest: None,
            cancelled: false,
        })
    }

    /// Whether appending `len` bytes would make a backend that takes no part
    /// below `min` write its staged tail again. Never right after a full chunk:
    /// the next one may be the last, which may be of any size.
    pub fn would_rewrite(&self, min: u64, len: Option<u64>) -> bool {
        let stored: u64 = self.progress.parts.iter().map(|part| part.size).sum();
        let pending = self.progress.size.saturating_sub(stored);
        self.short_chunk
            && pending > 0
            && len.is_none_or(|len| len > 0 && pending.saturating_add(len) < min)
    }

    /// The hasher fed by all the bytes it has, under each algorithm that a
    /// closing request may still name.
    pub fn hasher(&self) -> Result<Hasher, Error> {
        let state = BASE64_STANDARD
            .decode(&self.hash_state)
            .map_err(|e| Error::Corrupt(format!("upload session hash state: {e}")))?;
        Hasher::resume(&state)
    }
}

/// What an append leaves to its caller.
pub struct Appended {
    /// For the caller to store under `claim`.
    pub session: InPlaceSession,
    /// Fed by every byte of the upload.
    pub hasher: Hasher,
    /// `None` when the body was empty, which changed nothing.
    pub claim: Option<Claim>,
}

impl BlobStore {
    /// The session of upload `id`, `None` when there is none.
    pub async fn in_place_session(&self, id: BlobId) -> Result<Option<InPlaceSession>, Error> {
        match self.object.get(&id.session_path()).await {
            // One that had not reached the disk when the machine crashed.
            Ok(raw) if raw.is_empty() => Ok(None),
            Ok(raw) => serde_json::from_slice(&raw)
                .map(Some)
                .map_err(|e| Error::Corrupt(format!("upload session: {e}"))),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Every upload that a client has yet to close. Only a session tells its
    /// namespace, so all are read but those that a key beside them says are
    /// finished; one that does not read is left out.
    pub async fn open_in_place_uploads(&self) -> Result<Vec<(BlobId, InPlaceSession)>, Error> {
        let (mut ids, mut closed) = (Vec::new(), HashSet::new());
        let mut keys = self.object.list_all(UP_ROOT);
        while let Some(key) = keys.try_next().await? {
            let Some((id, name)) = key.split_once('/') else {
                continue;
            };
            let Ok(id) = id.parse::<UniqueId>() else {
                continue;
            };
            match name {
                "session" => ids.push(id),
                "closed" => {
                    closed.insert(id);
                }
                _ => {}
            }
        }
        ids.retain(|id| !closed.contains(id));
        let mut sessions = stream::iter(ids)
            .map(|id| async move { (BlobId::from(id), self.in_place_session(id.into()).await) })
            .buffer_unordered(self.namespace_walk_concurrency.get());
        let mut open = Vec::new();
        while let Some((id, session)) = sessions.next().await {
            if let Ok(Some(session)) = session
                && session.digest.is_none()
                && !session.cancelled
            {
                open.push((id, session));
            }
        }
        Ok(open)
    }

    pub async fn put_in_place_session(
        &self,
        id: BlobId,
        session: &InPlaceSession,
    ) -> Result<(), Error> {
        let key = id.session_path();
        let body = Bytes::from(serde_json::to_vec(session)?);
        // A crash of the machine cannot lose bytes that there are none of, or that
        // nobody wants any more.
        let empty = session.progress.size == 0 && session.digest.is_none();
        if empty || session.cancelled {
            self.object.put_volatile(&key, body).await?;
        } else {
            self.object.put(&key, body).await?;
        }
        Ok(())
    }

    /// Whether the session of upload `id` still is at `progress`.
    fn is_at<'a>(
        &'a self,
        id: BlobId,
        progress: &'a UploadProgress,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        async move {
            let raw = match self.object.get(&id.session_path()).await {
                Err(StorageError::NotFound) => return Ok(false),
                raw => raw?,
            };
            Ok(serde_json::from_slice::<InPlaceSession>(&raw)
                .is_ok_and(|session| session.progress == *progress && !session.cancelled))
        }
        .boxed()
    }

    /// Append `stream` to upload `id`. The closing request gives the `algorithm`
    /// of its digest, so that a body that comes at once is hashed under that one
    /// alone.
    #[instrument(skip(self, session, stream))]
    pub async fn append_in_place(
        &self,
        id: BlobId,
        session: InPlaceSession,
        stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
        content_length: Option<u64>,
        algorithm: Option<Algorithm>,
    ) -> Result<Appended, Error> {
        let hasher = match algorithm {
            Some(algorithm) if session.progress.size == 0 => Hasher::for_algorithm(algorithm),
            _ => session.hasher()?,
        };
        if content_length == Some(0) {
            return Ok(Appended {
                session,
                hasher,
                claim: None,
            });
        }
        let (body, finish) = hashing_stream(HashingReader::new(stream, hasher), content_length);
        let (key, scratch) = (id.data_path(), id.scratch_dir());
        let target = UploadTarget {
            key: &key,
            scratch: &scratch,
        };
        let current = || self.is_at(id, &session.progress);
        let appended = self
            .object
            .append_upload(target, &session.progress, body, content_length, &current)
            .await;
        // First, for its error is what the storage's comes from.
        let (hasher, written) = finish.await.map_err(|e| Error::Internal(e.to_string()))??;
        let Some((progress, claim)) = appended? else {
            return Ok(Appended {
                session,
                hasher,
                claim: None,
            });
        };
        let session = InPlaceSession {
            last_activity: Utc::now(),
            hash_state: BASE64_STANDARD.encode(hasher.checkpoint()?),
            progress,
            short_chunk: self.min_chunk_size().is_some_and(|min| written < min),
            ..session
        };
        Ok(Appended {
            session,
            hasher,
            claim: Some(claim),
        })
    }

    /// Close upload `id` as the blob that `session` names, and never as another
    /// one: the claim that does it holds the session.
    #[instrument(skip(self, session))]
    pub async fn close_in_place(
        &self,
        id: BlobId,
        session: &InPlaceSession,
    ) -> Result<Taken, Error> {
        let (key, scratch) = (id.data_path(), id.scratch_dir());
        let target = UploadTarget {
            key: &key,
            scratch: &scratch,
        };
        let record = serde_json::to_vec(session)?;
        let current = || self.is_at(id, &session.progress);
        Ok(self
            .object
            .close_upload(target, &session.progress, &record, &current)
            .await?)
    }

    /// The session that closed upload `id`, `None` while no closing request did.
    /// The stored one may not tell: the server died before it wrote that, or an
    /// older one landed late.
    pub async fn closed_session(&self, id: BlobId) -> Result<Option<InPlaceSession>, Error> {
        let (key, scratch) = (id.data_path(), id.scratch_dir());
        let target = UploadTarget {
            key: &key,
            scratch: &scratch,
        };
        let Some(record) = closing_record(self.object.as_ref(), target).await? else {
            return Ok(None);
        };
        serde_json::from_slice(&record)
            .map(Some)
            .map_err(|e| Error::Corrupt(format!("closed upload session: {e}")))
    }

    /// Make the bytes of upload `id` the blob that it was `closed` as.
    #[instrument(skip(self, progress, closed))]
    pub async fn finish_in_place(
        &self,
        id: BlobId,
        progress: &UploadProgress,
        closed: Taken,
    ) -> Result<(), Error> {
        let (key, scratch) = (id.data_path(), id.scratch_dir());
        let target = UploadTarget {
            key: &key,
            scratch: &scratch,
        };
        Ok(self.object.finish_upload(target, progress, closed).await?)
    }

    /// Delete the bytes of upload `id`, unless it went on or was finished
    /// meanwhile: whatever this leaves is the sweeper's.
    ///
    /// The session says so first, so that whoever finds the upload closed by this
    /// can tell. Where another request was first, what it stored says more.
    #[instrument(skip(self, session))]
    pub async fn cancel_in_place(&self, id: BlobId, session: &InPlaceSession) -> Result<(), Error> {
        let cancelled = InPlaceSession {
            cancelled: true,
            ..session.clone()
        };
        self.put_in_place_session(id, &cancelled).await?;
        let (key, scratch) = (id.data_path(), id.scratch_dir());
        let target = UploadTarget {
            key: &key,
            scratch: &scratch,
        };
        match self.object.cancel_upload(target, &session.progress).await {
            Ok(()) | Err(StorageError::UploadConflict) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}
