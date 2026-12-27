use tokio::io::{AsyncRead, AsyncReadExt, Take, copy, sink};
use tracing::{instrument, warn};

use angos_oci::http_range::ByteWindow;
use angos_oci::request::{
    BlobMount, CompleteUploadRequest, DeleteUploadRequest, GetUploadRequest, MountBlobRequest,
    PatchUploadRequest, StartUploadRequest,
};
use angos_oci::{Algorithm, Digest, Namespace, UploadSessionId};
use angos_oci_service::{BlobWritten, NoContent, StartUpload, UploadSession};

use crate::event_webhook::event::{Event, EventActor, EventSubject};
use crate::registry::blob_ownership::{GrantOutcome, grant_existing, promote_and_grant};
use crate::registry::blob_store::hashing::{Hasher, HashingReader};
use crate::registry::{Error, Registry, repository_name};

/// Caps the namespaces a from-less mount reads off the blob index and
/// CEL-evaluates, bounding an attacker-influenceable fan-out. Candidates beyond
/// the cap fall back to a normal upload session, so no access is over-granted.
const MAX_FROM_LESS_MOUNT_CANDIDATES: usize = 32;

/// Default cap on a blob's cumulative uploaded size, mirroring
/// [`manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES`](crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES).
pub const DEFAULT_MAX_BLOB_SIZE_BYTES: u64 = 100 * 1024 * 1024 * 1024;

/// Bytes of a refused chunk read before it is answered.
const MAX_DRAINED_BODY: u64 = 64 * 1024 * 1024;

/// Answers `error` to a chunk once its body is read, up to
/// [`MAX_DRAINED_BODY`]: closing over an unread body resets the connection,
/// which can cost the client the answer.
async fn refuse_chunk<S, T>(stream: S, error: Error) -> Result<T, Error>
where
    S: AsyncRead + Unpin,
{
    let _ = copy(&mut stream.take(MAX_DRAINED_BODY), &mut sink()).await;
    Err(error)
}

impl Registry {
    async fn complete_existing_upload<S>(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        content_length: Option<u64>,
        stream: &mut S,
    ) -> Result<bool, Error>
    where
        S: AsyncRead + Unpin,
    {
        if self.blob_store.size(digest).await.is_err() {
            return Ok(false);
        }

        // Nothing to store, so the body is hashed into a sink purely to
        // confirm it matches. A declared length drains at most one byte past
        // it, rejecting an over-long body as soon as the surplus appears.
        let mut reader =
            HashingReader::new(&mut *stream, Hasher::for_algorithm(digest.algorithm()));
        match content_length {
            Some(expected) => {
                // Draining faults are I/O; only the read-vs-declared
                // comparison is a length mismatch.
                let read = copy(
                    &mut (&mut reader).take(expected.saturating_add(1)),
                    &mut sink(),
                )
                .await?;
                if read != expected {
                    return Err(Error::RangeNotSatisfiable);
                }
            }
            None => {
                copy(&mut reader, &mut sink()).await?;
            }
        }

        let upload_digest = reader.into_hasher().digest(digest.algorithm())?;
        if &upload_digest != digest {
            warn!("Expected digest '{digest}', got '{upload_digest}'");
            return Err(Error::DigestInvalid);
        }

        // The pre-existing bytes may be old, so the guarded grant catches a
        // mid-flight reclaim. The body is already drained, so neither miss may
        // fall through to a fresh write; both surface as retryable conflicts.
        match grant_existing(&self.blob_store, &self.metadata_store, namespace, digest).await? {
            GrantOutcome::Granted => Ok(true),
            GrantOutcome::BytesAbsent => Err(Error::ReclamationInProgress(
                "blob bytes were reclaimed during upload; retry".to_string(),
            )),
            GrantOutcome::ReclaimBlocked => Err(Error::ReclamationInProgress(
                "blob reclamation in progress; retry".to_string(),
            )),
        }
    }

    /// Grants `namespace` a reference to `mount.digest`, re-checked against the
    /// authorized `source`. `Ok(None)` means the source no longer holds the
    /// blob or its bytes are gone, which the spec lets fall back to a regular
    /// upload session.
    async fn try_cross_repo_mount(
        &self,
        namespace: &Namespace,
        mount: &BlobMount,
        source: &Namespace,
    ) -> Result<Option<Digest>, Error> {
        if self.blob_store.size(&mount.digest).await.is_err()
            || !self.can_read_local(source, &mount.digest).await?
        {
            return Ok(None);
        }

        match grant_existing(
            &self.blob_store,
            &self.metadata_store,
            namespace,
            &mount.digest,
        )
        .await?
        {
            GrantOutcome::Granted => Ok(Some(mount.digest.clone())),
            // Vanished or reclaiming bytes both degrade to a fresh session.
            GrantOutcome::BytesAbsent | GrantOutcome::ReclaimBlocked => Ok(None),
        }
    }

    /// Source namespaces whose read policy must permit the caller: `[from]`
    /// when set and owning the blob, else every namespace referencing it.
    /// Empty when the mount cannot be satisfied.
    pub async fn mount_source_candidates(
        &self,
        mount: &BlobMount,
    ) -> Result<Vec<Namespace>, Error> {
        if self.blob_store.size(&mount.digest).await.is_err() {
            return Ok(Vec::new());
        }

        if let Some(from) = &mount.from {
            let readable = self.can_read_local(from, &mount.digest).await?;
            return Ok(if readable {
                vec![from.clone()]
            } else {
                Vec::new()
            });
        }

        self.metadata_store
            .referencing_namespaces(&mount.digest, MAX_FROM_LESS_MOUNT_CANDIDATES)
            .await
    }

    /// Opens a fresh resumable upload session; `digest_algorithm` fixes what
    /// each chunk is hashed under.
    async fn open_upload_session(
        &self,
        namespace: &Namespace,
        digest_algorithm: Option<Algorithm>,
    ) -> Result<UploadSession, Error> {
        let session_id = UploadSessionId::generate();
        self.blob_store
            .create_upload(namespace, &session_id, digest_algorithm)
            .await?;

        Ok(UploadSession {
            namespace: namespace.clone(),
            session_id,
            received: 0,
            min_chunk_size: self.blob_store.min_chunk_size(),
        })
    }

    /// Starts a blob upload: `201` when the namespace already owns `digest` or
    /// when a `?digest=` POST carries the whole blob, otherwise a new session
    /// (`202`).
    #[instrument(skip(request, stream), fields(namespace = %request.namespace))]
    pub async fn handle_start_upload<S>(
        &self,
        actor: Option<EventActor>,
        request: StartUploadRequest,
        stream: S,
    ) -> Result<StartUpload, Error>
    where
        S: AsyncRead + Unpin + Send + Sync + 'static,
    {
        let Some(target) = request.target else {
            return Ok(StartUpload::Session(
                self.open_upload_session(&request.namespace, request.digest_algorithm)
                    .await?,
            ));
        };
        let digest = target.digest;
        if self.blob_store.size(&digest).await.is_ok()
            && self
                .metadata_store
                .can_read(&request.namespace, &digest)
                .await?
        {
            return Ok(StartUpload::Completed(Box::new(BlobWritten {
                namespace: request.namespace,
                digest,
            })));
        }

        // A `?digest=` POST carrying the blob is the single-request upload, a
        // declared zero being the empty blob; only an undeclared length falls
        // back to a session.
        let session = self
            .open_upload_session(&request.namespace, Some(digest.algorithm()))
            .await?;
        let Some(content_length) = target.content_length else {
            return Ok(StartUpload::Session(session));
        };

        let completed = self
            .handle_complete_upload(
                actor,
                CompleteUploadRequest {
                    namespace: request.namespace.clone(),
                    session_id: session.session_id.clone(),
                    digest,
                    content_range: None,
                    content_length: Some(content_length),
                },
                stream,
            )
            .await;
        if completed.is_err() {
            // The client never learns this session's id, so it cannot resume it.
            self.abort_upload_quietly(&request.namespace, &session.session_id)
                .await;
        }
        Ok(StartUpload::Completed(Box::new(completed?)))
    }

    /// Starts a cross-repository blob mount from `source`, the namespace the
    /// caller was authorized to read from, resolved by the serving side rather
    /// than named on the wire. An unsatisfiable mount falls back to an ordinary
    /// upload session.
    ///
    /// The `blob.push` intent event fires before the mount attempt, so a
    /// mounted blob is as visible to webhook consumers as an uploaded one.
    #[instrument(skip(request))]
    pub async fn handle_mount_blob(
        &self,
        actor: Option<EventActor>,
        request: MountBlobRequest,
        source: Option<Namespace>,
    ) -> Result<StartUpload, Error> {
        let repository = repository_name(self.resolver.resolve(&request.namespace));
        let event = Event::new(
            EventSubject::BlobPush {
                digest: request.mount.digest.clone(),
            },
            &request.namespace,
            &repository,
            actor.as_ref(),
        );
        self.dispatch_events(&[event]).await?;

        // An unsatisfiable mount degrades to an ordinary upload session, so the
        // caller is never told whether the blob exists.
        if let Some(source) = &source
            && let Some(digest) = self
                .try_cross_repo_mount(&request.namespace, &request.mount, source)
                .await?
        {
            return Ok(StartUpload::Completed(Box::new(BlobWritten {
                namespace: request.namespace,
                digest,
            })));
        }

        Ok(StartUpload::Session(
            self.open_upload_session(&request.namespace, None).await?,
        ))
    }

    /// Vets a chunk before a byte is committed: it must resume where the
    /// session stands, and a declared length must match the window it announced
    /// and fit under `max_blob_size_bytes`. The body comes back bounded to one
    /// byte past what the cap leaves, so [`Self::check_written`] sees a chunked
    /// overflow, and a deceptive Content-Length cannot smuggle extra bytes.
    async fn admit_chunk<S>(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        committed: u64,
        content_range: Option<ByteWindow>,
        content_length: Option<u64>,
        stream: S,
    ) -> Result<Take<S>, Error>
    where
        S: AsyncRead + Unpin,
    {
        // A gap or a rewind is an out-of-order chunk, not a digest mismatch.
        if let Some(range) = content_range
            && (range.start != committed
                || content_length.is_some_and(|length| !range.covers(length)))
        {
            return refuse_chunk(stream, Error::RangeNotSatisfiable).await;
        }
        let limit = self.config.max_blob_size_bytes;
        let remaining = match content_length {
            Some(length) => {
                self.reject_if_oversized(namespace, session_id, committed.saturating_add(length))
                    .await?;
                limit
            }
            None => limit.saturating_sub(committed),
        };
        Ok(stream.take(remaining.saturating_add(1)))
    }

    /// Rejects and aborts a session the write pushed past the cap, or whose
    /// chunked body missed the window it announced: the session now holds bytes
    /// the client will never account for.
    async fn check_written(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        committed: u64,
        content_range: Option<ByteWindow>,
        content_length: Option<u64>,
        new_total: u64,
    ) -> Result<(), Error> {
        self.reject_if_oversized(namespace, session_id, new_total)
            .await?;
        if content_length.is_none()
            && let Some(range) = content_range
            && !range.covers(new_total.saturating_sub(committed))
        {
            self.abort_upload_quietly(namespace, session_id).await;
            return Err(Error::RangeNotSatisfiable);
        }
        Ok(())
    }

    /// Reject and abort when the write pushed the session's cumulative size
    /// past `max_blob_size_bytes`, consuming the chunked guard byte.
    async fn reject_if_oversized(
        &self,
        namespace: &Namespace,
        session_id: &UploadSessionId,
        new_total: u64,
    ) -> Result<(), Error> {
        let limit = self.config.max_blob_size_bytes;
        if new_total > limit {
            self.abort_upload_quietly(namespace, session_id).await;
            return Err(Error::BlobBodyTooLarge {
                limit: usize::try_from(limit).unwrap_or(usize::MAX),
            });
        }
        Ok(())
    }

    /// Best-effort abort of a session that can never complete. A cleanup
    /// failure is logged rather than surfaced, since the caller already has a
    /// terminal error to return.
    async fn abort_upload_quietly(&self, namespace: &Namespace, session_id: &UploadSessionId) {
        if let Err(error) = self.blob_store.delete_upload(namespace, session_id).await {
            warn!("Failed to abort upload session: {error}");
        }
    }

    #[instrument(skip(stream))]
    pub async fn handle_patch_upload<S>(
        &self,
        request: PatchUploadRequest,
        stream: S,
    ) -> Result<UploadSession, Error>
    where
        S: AsyncRead + Unpin + Send + Sync + 'static,
    {
        let session = self
            .blob_store
            .read_session(&request.namespace, &request.session_id)
            .await?;
        let committed = session.committed_offset;
        let bounded = self
            .admit_chunk(
                &request.namespace,
                &request.session_id,
                committed,
                request.content_range,
                request.content_length,
                stream,
            )
            .await?;
        // Only an upload's last chunk may be short, so what follows a short one
        // must declare a full chunk. An empty one rewrites nothing.
        if let Some(min) = self.blob_store.min_chunk_size()
            && session.short_chunk
            && request
                .content_length
                .is_none_or(|length| (1..min).contains(&length))
        {
            return refuse_chunk(bounded, Error::ChunkTooSmall { min }).await;
        }
        // PATCH only needs the running size, the digest being finalized at the
        // PUT. Of concurrent PATCHes at one offset only the first writes; the
        // others answer 416.
        let (_, size) = self
            .blob_store
            .append_upload(
                &request.namespace,
                &request.session_id,
                session,
                Box::new(bounded),
                request.content_length,
            )
            .await?;

        self.check_written(
            &request.namespace,
            &request.session_id,
            committed,
            request.content_range,
            request.content_length,
            size,
        )
        .await?;

        Ok(UploadSession {
            namespace: request.namespace,
            session_id: request.session_id,
            received: size,
            min_chunk_size: self.blob_store.min_chunk_size(),
        })
    }

    #[instrument(
        skip(stream, request),
        fields(
            namespace = %request.namespace,
            session_id = %request.session_id,
            digest = %request.digest,
        )
    )]
    pub async fn handle_complete_upload<S>(
        &self,
        actor: Option<EventActor>,
        request: CompleteUploadRequest,
        stream: S,
    ) -> Result<BlobWritten, Error>
    where
        S: AsyncRead + Unpin + Send + Sync + 'static,
    {
        let CompleteUploadRequest {
            namespace,
            session_id,
            digest,
            content_range,
            content_length,
        } = request;
        let (namespace, session_id, digest) = (&namespace, &session_id, &digest);

        // The event fires before the finalize, so a completed blob can never
        // go unnotified; a later failure leaves a false positive instead.
        let repository = repository_name(self.resolver.resolve(namespace));
        let event = Event::new(
            EventSubject::BlobPush {
                digest: digest.clone(),
            },
            namespace,
            &repository,
            actor.as_ref(),
        );
        self.dispatch_events(&[event]).await?;

        // An unknown session reads as empty only so the blob-exists path below
        // can answer a retry whose 201 was lost; anything else it reaches 404s.
        let session = match self.blob_store.read_session(namespace, session_id).await {
            Ok(session) => Some(session),
            Err(Error::BlobUploadUnknown) => None,
            Err(e) => return Err(e),
        };
        let committed = session
            .as_ref()
            .map_or(0, |session| session.committed_offset);
        let mut stream = self
            .admit_chunk(
                namespace,
                session_id,
                committed,
                content_range,
                content_length,
                stream,
            )
            .await?;
        if committed == 0
            && self
                .complete_existing_upload(namespace, digest, content_length, &mut stream)
                .await?
        {
            if let Err(error) = self.blob_store.delete_upload(namespace, session_id).await {
                warn!("Failed to delete completed upload state: {error}");
            }
            return Ok(BlobWritten {
                namespace: namespace.clone(),
                digest: digest.clone(),
            });
        }

        let Some(session) = session else {
            return Err(Error::BlobUploadUnknown);
        };

        let (upload_digest, new_total) = self
            .blob_store
            .write_upload(
                namespace,
                session_id,
                session,
                Box::new(stream),
                content_length,
                digest.algorithm(),
            )
            .await?;

        self.check_written(
            namespace,
            session_id,
            committed,
            content_range,
            content_length,
            new_total,
        )
        .await?;

        if &upload_digest != digest {
            warn!("Expected digest '{digest}', got '{upload_digest}'");
            // The session can never complete now: its bytes hash to something
            // the client did not ask for, so reclaim them here rather than
            // leaving a full upload for scrub.
            self.abort_upload_quietly(namespace, session_id).await;
            return Err(Error::DigestInvalid);
        }

        // A promotion leaves no session behind, so there is nothing to clean.
        promote_and_grant(
            &self.blob_store,
            &self.metadata_store,
            namespace,
            session_id,
            digest,
            new_total,
        )
        .await?;

        Ok(BlobWritten {
            namespace: namespace.clone(),
            digest: digest.clone(),
        })
    }

    #[instrument]
    pub async fn handle_cancel_upload(
        &self,
        request: DeleteUploadRequest,
    ) -> Result<NoContent, Error> {
        self.blob_store
            .delete_upload(&request.namespace, &request.session_id)
            .await?;

        Ok(NoContent)
    }

    #[instrument]
    pub async fn handle_upload_status(
        &self,
        request: GetUploadRequest,
    ) -> Result<UploadSession, Error> {
        let summary = self
            .blob_store
            .upload_summary(&request.namespace, &request.session_id)
            .await?;

        Ok(UploadSession {
            namespace: request.namespace,
            session_id: request.session_id,
            received: summary.size,
            min_chunk_size: self.blob_store.min_chunk_size(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::{Cursor, Error as IoError, ErrorKind};
    use std::str::FromStr;
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures_util::{TryStreamExt, stream};
    use http::StatusCode;
    use http::header::{LOCATION, RANGE};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
    use tokio::join;
    use tokio_util::io::StreamReader;

    use angos_oci::header::OCI_CHUNK_MIN_LENGTH;
    use angos_oci::http_range::ByteWindow;
    use angos_oci::request::{
        BlobMount, CompleteUploadRequest, DeleteUploadRequest, GetUploadRequest, MountBlobRequest,
        PatchUploadRequest, StartUploadRequest, StartUploadTarget,
    };
    use angos_oci::{Algorithm, Digest, Namespace, UploadSessionId};
    use angos_storage::Error as StorageError;
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

    use crate::registry::blob_store::BlobStore;
    use crate::registry::keys::{DigestExt, NamespaceExt};
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::repository_resolver::RepositoryResolver;
    use crate::registry::test_utils::{
        FSRegistryTestCase, RegistryTestCase, create_test_registry, create_test_repositories,
        for_each_backend, put_blob_direct, response_digest, response_header, response_session_id,
        test_job_store,
    };
    use crate::registry::{Error, Registry, RegistryConfig};

    /// The part size of the S3 test case, hence the smallest chunk it takes
    /// before an upload's last.
    const FULL_CHUNK: usize = 5 * 1024 * 1024;

    /// Which storage operation the hook turns into a hard error; everything
    /// else delegates to the inner backend untouched.
    #[derive(Clone, Copy)]
    enum FailOp {
        /// Fail the best-effort container sweep at the end of promotion.
        DeletePrefix,
        /// Fail `complete_upload`: must never run on the existing-blob path.
        CompleteUpload,
        /// Fail `write_upload`: must never run on the monolithic existing-blob
        /// path.
        WriteUpload,
    }

    #[async_trait]
    impl StoreHook for FailOp {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            let message = match (self, op) {
                (FailOp::DeletePrefix, StoreOp::DeletePrefix { .. }) => "delete_prefix failed",
                (FailOp::CompleteUpload, StoreOp::CompleteUpload { .. }) => {
                    "complete should not be called for existing blob data"
                }
                (FailOp::WriteUpload, StoreOp::WriteUpload { .. }) => {
                    "write should not be called for monolithic existing blob upload"
                }
                _ => return Ok(()),
            };
            Err(StorageError::Backend(message.to_string()))
        }
    }

    /// Rebuild `inner` with its object store wrapped so `fail` errors out.
    fn failing_blob_store(inner: &Arc<BlobStore>, fail: FailOp) -> Arc<BlobStore> {
        let failing = Arc::new(HookedStore::new(inner.object_store().clone(), fail));
        Arc::new(BlobStore::new(failing, None))
    }

    #[tokio::test]
    async fn test_start_upload() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"test upload content";

            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: None,
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            assert_eq!(
                *response_header(&response, &LOCATION),
                format!(
                    "/v2/{namespace}/blobs/uploads/{}",
                    response_session_id(&response)
                )
            );

            let digest = put_blob_direct(&registry.blob_store, content).await;
            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: digest.clone(),
                            content_length: None,
                        }),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::ACCEPTED,
                "an unowned blob must start a new session"
            );

            registry
                .metadata_store
                .grant(namespace, &digest)
                .await
                .unwrap();

            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: digest.clone(),
                            content_length: None,
                        }),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(response_digest(&response), digest);
            assert_eq!(
                *response_header(&response, &LOCATION),
                format!("/v2/{namespace}/blobs/{digest}")
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_mount_blob_grants_and_returns_existing() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let source = &Namespace::try_new("test-repo/source").unwrap();
            let target = &Namespace::try_new("test-repo/target").unwrap();
            let content = b"cross-repo mountable blob";

            let digest = put_blob_direct(&registry.blob_store, content).await;
            registry
                .metadata_store
                .grant(source, &digest)
                .await
                .unwrap();

            let mount = BlobMount {
                digest: digest.clone(),
                from: Some(source.clone()),
            };
            let response = registry
                .handle_mount_blob(
                    None,
                    MountBlobRequest {
                        namespace: target.clone(),
                        mount,
                    },
                    Some(source.clone()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(response_digest(&response), digest);
            assert_eq!(
                *response_header(&response, &LOCATION),
                format!("/v2/{target}/blobs/{digest}")
            );

            assert!(
                registry
                    .metadata_store
                    .can_read(target, &digest)
                    .await
                    .unwrap(),
                "mount must grant the target namespace a reference"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_mount_blob_falls_back_when_source_lacks_blob() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let source = &Namespace::try_new("test-repo/source").unwrap();
            let target = &Namespace::try_new("test-repo/target").unwrap();
            let content = b"blob present but not owned by source";

            let digest = put_blob_direct(&registry.blob_store, content).await;

            let mount = BlobMount {
                digest: digest.clone(),
                from: Some(source.clone()),
            };
            let response = registry
                .handle_mount_blob(
                    None,
                    MountBlobRequest {
                        namespace: target.clone(),
                        mount,
                    },
                    Some(source.clone()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(
                response.status(),
                StatusCode::ACCEPTED,
                "Expected a fall-back session when the source does not own the blob"
            );
            assert_eq!(
                *response_header(&response, &LOCATION),
                format!(
                    "/v2/{}/blobs/uploads/{}",
                    target,
                    response_session_id(&response)
                )
            );

            assert!(
                !registry
                    .metadata_store
                    .can_read(target, &digest)
                    .await
                    .unwrap(),
                "a failed mount must not grant the target namespace a reference"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_mount_blob_falls_back_when_blob_absent() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let source = &Namespace::try_new("test-repo/source").unwrap();
            let target = &Namespace::try_new("test-repo/target").unwrap();

            let absent = Digest::from_str(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap();
            let mount = BlobMount {
                digest: absent,
                from: Some(source.clone()),
            };
            let response = registry
                .handle_mount_blob(
                    None,
                    MountBlobRequest {
                        namespace: target.clone(),
                        mount,
                    },
                    Some(source.clone()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(
                response.status(),
                StatusCode::ACCEPTED,
                "an absent blob must fall back to a normal upload session"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_mount_blob_grants_only_from_the_authorized_source() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let owner = &Namespace::try_new("test-repo/owner").unwrap();
            let authorized = &Namespace::try_new("test-repo/authorized").unwrap();
            let target = &Namespace::try_new("test-repo/target").unwrap();
            let content = b"held by owner, not by the authorized source";

            // Guards the authorize-then-grant TOCTOU: the grant is conditioned
            // on the authorized source, not on `owner`.
            let digest = put_blob_direct(&registry.blob_store, content).await;
            registry.metadata_store.grant(owner, &digest).await.unwrap();

            let mount = BlobMount {
                digest: digest.clone(),
                from: None,
            };
            let response = registry
                .handle_mount_blob(
                    None,
                    MountBlobRequest {
                        namespace: target.clone(),
                        mount,
                    },
                    Some(authorized.clone()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(
                response.status(),
                StatusCode::ACCEPTED,
                "mount must fall back when the authorized source does not hold the blob"
            );
            assert!(
                !registry
                    .metadata_store
                    .can_read(target, &digest)
                    .await
                    .unwrap(),
                "target must not be granted a reference from an unauthorized source"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn mount_source_candidates_resolves_from_and_discovery() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let source = &Namespace::try_new("test-repo/source").unwrap();
            let other = &Namespace::try_new("test-repo/other").unwrap();
            let target = &Namespace::try_new("test-repo/target").unwrap();
            let content = b"candidate resolution blob";

            let digest = put_blob_direct(&registry.blob_store, content).await;
            let ownership = &registry.metadata_store;
            ownership.grant(source, &digest).await.unwrap();
            ownership.grant(other, &digest).await.unwrap();

            let candidates = registry
                .mount_source_candidates(&BlobMount {
                    digest: digest.clone(),
                    from: Some(source.clone()),
                })
                .await
                .unwrap();
            assert_eq!(candidates, vec![source.clone()]);

            let candidates = registry
                .mount_source_candidates(&BlobMount {
                    digest: digest.clone(),
                    from: Some(target.clone()),
                })
                .await
                .unwrap();
            assert!(candidates.is_empty(), "{candidates:?}");

            // Lexicographic order guards the sort-before-truncate determinism.
            let candidates = registry
                .mount_source_candidates(&BlobMount {
                    digest: digest.clone(),
                    from: None,
                })
                .await
                .unwrap();
            assert_eq!(candidates, vec![other.clone(), source.clone()]);

            let absent = Digest::from_str(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap();
            let candidates = registry
                .mount_source_candidates(&BlobMount {
                    digest: absent,
                    from: None,
                })
                .await
                .unwrap();
            assert!(candidates.is_empty(), "{candidates:?}");
        })
        .await;
    }

    #[tokio::test]
    async fn test_patch_upload() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = vec![b'p'; FULL_CHUNK];
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let stream = Cursor::new(content.clone());
            let response = registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(content.len() as u64),
                    },
                    stream,
                )
                .await
                .unwrap()
                .into_open_response()
                .unwrap();
            assert_eq!(
                *response_header(&response, &RANGE),
                format!("0-{}", content.len() as u64 - 1)
            );

            let additional_content = b" additional";
            let stream = Cursor::new(additional_content);
            let response = registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: Some(ByteWindow {
                            start: content.len() as u64,
                            end: None,
                        }),
                        content_length: Some(additional_content.len() as u64),
                    },
                    stream,
                )
                .await
                .unwrap()
                .into_open_response()
                .unwrap();
            assert_eq!(
                *response_header(&response, &RANGE),
                format!("0-{}", content.len() + additional_content.len() - 1)
            );

            let summary = registry
                .blob_store
                .upload_summary(namespace, &session_id)
                .await
                .unwrap();
            assert_eq!(
                summary.size,
                (content.len() + additional_content.len()) as u64
            );
        })
        .await;
    }

    /// Where the store has a minimum chunk, each short `PATCH` rewrites the
    /// remainder of the ones before it, so a second in a row is refused whether
    /// it declares its length or not. The closing `PUT` still takes the rest.
    #[tokio::test]
    async fn a_short_chunk_after_a_short_one_is_refused_where_the_store_has_a_minimum() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let has_minimum = test_case.name() == "s3";

            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: None,
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let announced = response.headers().get(OCI_CHUNK_MIN_LENGTH);
            assert_eq!(
                announced.map(|value| value.to_str().unwrap().to_string()),
                has_minimum.then(|| FULL_CHUNK.to_string())
            );
            let session_id = &response_session_id(&response);
            let patch = |content_length, body: &'static [u8]| {
                registry.handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length,
                    },
                    Cursor::new(body),
                )
            };

            // An empty chunk is not a short one.
            patch(Some(0), b"").await.unwrap();
            let mut content = b"short".to_vec();
            patch(Some(5), b"short").await.unwrap();
            patch(Some(0), b"").await.unwrap();
            for content_length in [Some(5), None] {
                let result = patch(content_length, b"again").await;
                if has_minimum {
                    assert!(
                        matches!(result, Err(Error::ChunkTooSmall { .. })),
                        "{content_length:?}: {result:?}"
                    );
                } else {
                    result.unwrap();
                    content.extend_from_slice(b"again");
                }
            }

            content.extend_from_slice(b"last");
            let digest = Digest::sha256_of_bytes(&content);
            registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: digest.clone(),
                        content_range: None,
                        content_length: Some(4),
                    },
                    Cursor::new(b"last"),
                )
                .await
                .expect("the closing PUT may carry a last chunk of any size");
            assert_eq!(registry.blob_store.read(&digest).await.unwrap(), content);
        })
        .await;
    }

    /// Left unread, the body of a refused chunk resets the connection and can
    /// take the answer with it.
    #[tokio::test]
    async fn a_refused_chunk_is_read_before_it_is_answered() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = &UploadSessionId::generate();
            let content = b"sent past the committed offset";
            let content_length = Some(content.len() as u64);
            let content_range = Some(ByteWindow {
                start: 7,
                end: None,
            });
            registry
                .blob_store
                .create_upload(namespace, session_id, None)
                .await
                .unwrap();

            let (body, mut writer) = duplex(1);
            let (refused, sent) = join!(
                registry.handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range,
                        content_length,
                    },
                    body,
                ),
                async {
                    let sent = writer.write_all(content).await;
                    drop(writer);
                    sent
                }
            );
            assert!(
                matches!(refused, Err(Error::RangeNotSatisfiable)),
                "{refused:?}"
            );
            sent.expect("a refused PATCH must have its body read");

            let (body, mut writer) = duplex(1);
            let (refused, sent) = join!(
                registry.handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: Digest::sha256_of_bytes(content),
                        content_range,
                        content_length,
                    },
                    body,
                ),
                async {
                    let sent = writer.write_all(content).await;
                    drop(writer);
                    sent
                }
            );
            assert!(
                matches!(refused, Err(Error::RangeNotSatisfiable)),
                "{refused:?}"
            );
            sent.expect("a refused PUT must have its body read");
        })
        .await;
    }

    /// The `docker push` path: with no `Content-Length` the body streams to
    /// EOF and the digest comes from the bytes actually read.
    #[tokio::test]
    async fn patch_upload_without_content_length_streams_to_eof() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"chunked upload with no declared length";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: None,
                    },
                    Cursor::new(content),
                )
                .await
                .expect("a chunked PATCH (no Content-Length) must be accepted");

            let expected_digest = Digest::sha256_of_bytes(content);
            registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: expected_digest.clone(),
                        content_range: None,
                        content_length: None,
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .expect("completing a chunked upload must succeed");

            assert_eq!(
                registry.blob_store.read(&expected_digest).await.unwrap(),
                content
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_complete_upload() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"test complete content";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let stream = Cursor::new(content);
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(content.len() as u64),
                    },
                    stream,
                )
                .await
                .unwrap();

            let expected_digest = Digest::sha256_of_bytes(content);

            let empty_stream = Cursor::new(Vec::new());
            let response = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: expected_digest.clone(),
                        content_range: None,
                        content_length: Some(0),
                    },
                    empty_stream,
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response_digest(&response), expected_digest);

            let stored_content = registry.blob_store.read(&expected_digest).await.unwrap();
            assert_eq!(stored_content, content);

            let blob_index = registry
                .metadata_store
                .read_blob_index(&expected_digest)
                .await
                .unwrap();
            let namespace_links = blob_index.get(namespace).unwrap();
            assert!(namespace_links.contains(&LinkKind::Blob(expected_digest.clone())));
        })
        .await;
    }

    #[tokio::test]
    async fn test_monolithic_complete_upload_without_prior_patch() {
        for_each_backend(async |test_case| {
            // No prior PATCH, so completion takes the monolithic path that
            // hashes the target algorithm alone.
            for algorithm in [Algorithm::Sha256, Algorithm::Sha512] {
                let registry = test_case.registry();
                let namespace = &Namespace::try_new("test-repo").unwrap();
                let content = b"monolithic upload body";
                let session_id = UploadSessionId::generate();

                registry
                    .blob_store
                    .create_upload(namespace, &session_id, None)
                    .await
                    .unwrap();

                let expected_digest = Digest::from_bytes(algorithm, content);
                let response = registry
                    .handle_complete_upload(
                        None,
                        CompleteUploadRequest {
                            namespace: namespace.clone(),
                            session_id: session_id.clone(),
                            digest: expected_digest.clone(),
                            content_range: None,
                            content_length: Some(content.len() as u64),
                        },
                        Cursor::new(content.to_vec()),
                    )
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap();

                assert_eq!(response_digest(&response), expected_digest);
                let stored = registry.blob_store.read(&expected_digest).await.unwrap();
                assert_eq!(stored, content);

                test_case.cleanup().await;
            }
        })
        .await;
    }

    /// The spec answers a PUT naming a session the registry does not hold with
    /// `BLOB_UPLOAD_UNKNOWN`, not a 201.
    #[tokio::test]
    async fn completing_an_unknown_session_is_rejected() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let content = b"body for a session that was never opened";
        let digest = Digest::sha256_of_bytes(content);

        let error = registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: UploadSessionId::generate(),
                    digest: digest.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content.to_vec()),
            )
            .await
            .expect_err("a PUT naming an unknown session must not store the blob");

        assert!(matches!(error, Error::BlobUploadUnknown), "got {error:?}");
        assert!(
            registry.blob_store.read(&digest).await.is_err(),
            "the rejected PUT must not have stored the blob"
        );
    }

    /// The one case it still succeeds: a retry of a PUT whose 201 was lost.
    #[tokio::test]
    async fn completing_an_unknown_session_succeeds_once_the_blob_exists() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let content = b"body whose 201 never reached the client";
        let digest = put_blob_direct(&test_case.blob_store(), content).await;

        let response = registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: UploadSessionId::generate(),
                    digest: digest.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content.to_vec()),
            )
            .await
            .expect("retrying a completed PUT must stay idempotent")
            .into_response()
            .unwrap();

        assert_eq!(response_digest(&response), digest);
    }

    #[tokio::test]
    async fn test_sha512_patch_then_complete_upload_lifecycle() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let full_content = &vec![b'h'; FULL_CHUNK + 43];
            // Its length undeclared, S3 stages what the first chunk holds past
            // a part, which must not pass for a short chunk.
            let (first_chunk, second_chunk) = full_content.split_at(FULL_CHUNK + 20);
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: None,
                    },
                    Cursor::new(first_chunk.to_vec()),
                )
                .await
                .unwrap();
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: Some(ByteWindow {
                            start: first_chunk.len() as u64,
                            end: None,
                        }),
                        content_length: Some(second_chunk.len() as u64),
                    },
                    Cursor::new(second_chunk.to_vec()),
                )
                .await
                .unwrap();

            let expected_digest = Digest::from_bytes(Algorithm::Sha512, full_content);
            let response = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: expected_digest.clone(),
                        content_range: None,
                        content_length: Some(0),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response_digest(&response), expected_digest);
            assert_eq!(expected_digest.algorithm(), Algorithm::Sha512);
            let (mut reader, _) = registry
                .blob_store
                .reader(&expected_digest, None)
                .await
                .unwrap();
            let mut stored = Vec::new();
            reader.read_to_end(&mut stored).await.unwrap();
            assert!(
                stored == *full_content,
                "the blob must hold the chunks in order"
            );
        })
        .await;
    }

    /// A body shorter or longer than the window it announced is refused rather
    /// than committed as whatever arrived.
    #[tokio::test]
    async fn a_chunk_shorter_than_its_content_range_is_refused() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"ten bytes!";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let result = registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        // Declares 0-99 while carrying ten bytes.
                        content_range: Some(ByteWindow {
                            start: 0,
                            end: Some(99),
                        }),
                        content_length: None,
                    },
                    Cursor::new(content.to_vec()),
                )
                .await;

            assert!(
                matches!(result, Err(Error::RangeNotSatisfiable)),
                "a chunk that undershoots its window must be refused, got {result:?}"
            );
            assert!(
                registry
                    .blob_store
                    .upload_summary(namespace, &session_id)
                    .await
                    .is_err(),
                "a chunked chunk refused after its write must reclaim the session"
            );
        })
        .await;
    }

    /// A declared length disagreeing with the window is refused before anything
    /// is written, so the session keeps standing where it stood.
    #[tokio::test]
    async fn a_known_length_contradicting_its_content_range_keeps_the_session() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let committed = b"first chunk";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(committed.len() as u64),
                    },
                    Cursor::new(committed.to_vec()),
                )
                .await
                .unwrap();

            let offset = committed.len() as u64;
            let result = registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        // Declares a hundred bytes while announcing ten.
                        content_range: Some(ByteWindow {
                            start: offset,
                            end: Some(offset + 99),
                        }),
                        content_length: Some(10),
                    },
                    Cursor::new(b"ten bytes!".to_vec()),
                )
                .await;

            assert!(
                matches!(result, Err(Error::RangeNotSatisfiable)),
                "a declared length outside its window must be refused, got {result:?}"
            );
            let summary = registry
                .blob_store
                .upload_summary(namespace, &session_id)
                .await
                .expect("a chunk refused before its write must leave the session open");
            assert_eq!(
                summary.size, offset,
                "the refused chunk must not have been committed"
            );
        })
        .await;
    }

    /// Of two `PATCH` requests racing at one offset only the first writes, so
    /// the blob the session completes into holds the bytes its digest names.
    #[tokio::test]
    async fn a_patch_racing_another_at_its_offset_is_refused() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = UploadSessionId::generate();
            let winner = b"the winning body";
            let loser = b"the losing body!";

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();
            let patch = || PatchUploadRequest {
                namespace: namespace.clone(),
                session_id: session_id.clone(),
                content_range: None,
                content_length: Some(winner.len() as u64),
            };

            // Through a one-byte pipe, the second byte goes in only once the
            // first PATCH reads its body, by which time it holds the offset.
            let (body, mut writer) = duplex(1);
            let (won, lost) = join!(registry.handle_patch_upload(patch(), body), async {
                writer.write_all(&winner[..2]).await.unwrap();
                let lost = registry
                    .handle_patch_upload(patch(), Cursor::new(loser.to_vec()))
                    .await;
                writer.write_all(&winner[2..]).await.unwrap();
                lost
            });

            assert!(
                matches!(lost, Err(Error::RangeNotSatisfiable)),
                "a PATCH at an offset another is writing must be refused, got {lost:?}"
            );
            won.unwrap();
            let digest = Digest::sha256_of_bytes(winner);
            registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: digest.clone(),
                        content_range: None,
                        content_length: Some(0),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap();
            assert_eq!(registry.blob_store.read(&digest).await.unwrap(), winner);
        })
        .await;
    }

    /// The empty blob is pushed in one request like any other: a declared zero
    /// is the whole body, not an absent one.
    #[tokio::test]
    async fn single_post_upload_stores_the_empty_blob() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let digest = Digest::sha256_of_bytes(b"");

            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: digest.clone(),
                            content_length: Some(0),
                        }),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .expect("an empty single-POST body must close the upload")
                .into_response()
                .unwrap();

            assert_eq!(response.status(), StatusCode::CREATED);
            let content = registry.blob_store.read(&digest).await.unwrap();
            assert!(content.is_empty(), "{content:?}");
        })
        .await;
    }

    /// A `?digest=` POST carrying the blob completes in that one request, so the
    /// client never sends the bytes twice.
    #[tokio::test]
    async fn single_post_upload_completes_in_one_request() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"blob pushed in a single POST";
            let digest = Digest::sha256_of_bytes(content);

            let response = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: digest.clone(),
                            content_length: Some(content.len() as u64),
                        }),
                    },
                    Cursor::new(content.to_vec()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(
                *response_header(&response, &LOCATION),
                format!("/v2/{namespace}/blobs/{digest}")
            );
            assert_eq!(registry.blob_store.read(&digest).await.unwrap(), content);
        })
        .await;
    }

    /// A single-POST body that does not hash to the digest it claims is refused,
    /// like the same body closing a session.
    #[tokio::test]
    async fn single_post_upload_rejects_a_mismatched_digest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"body that will not match";
            let claimed = Digest::sha256_of_bytes(b"something else entirely");

            let result = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: claimed.clone(),
                            content_length: Some(content.len() as u64),
                        }),
                    },
                    Cursor::new(content.to_vec()),
                )
                .await;

            assert!(
                matches!(result, Err(Error::DigestInvalid)),
                "a body that hashes to something else must be refused, got {result:?}"
            );
            assert!(registry.blob_store.read(&claimed).await.is_err());
        })
        .await;
    }

    /// What a chunk cut short had already stored, several parts of it on S3,
    /// gives way to the chunk sent again at the same offset.
    #[tokio::test]
    async fn a_chunk_cut_short_can_be_sent_again() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = UploadSessionId::generate();
            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();
            let patch = |body: Vec<Result<Bytes, IoError>>| {
                registry.handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: None,
                    },
                    StreamReader::new(stream::iter(body)),
                )
            };
            let chunk = |byte: u8, parts: usize| Bytes::from(vec![byte; parts * FULL_CHUNK]);

            patch(vec![Ok(chunk(b'a', 1))]).await.unwrap();
            let cut = IoError::from(ErrorKind::ConnectionReset);
            assert!(patch(vec![Ok(chunk(b'x', 3)), Err(cut)]).await.is_err());
            patch(vec![Ok(chunk(b'b', 1))]).await.unwrap();

            let content = [&chunk(b'a', 1)[..], &chunk(b'b', 1)[..], b"end"].concat();
            let digest = Digest::sha256_of_bytes(&content);
            registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: digest.clone(),
                        content_range: None,
                        content_length: Some(3),
                    },
                    Cursor::new(b"end".to_vec()),
                )
                .await
                .unwrap();

            let blob_path = digest.blob_path();
            let stored = registry.blob_store.object_store().get(&blob_path).await;
            assert!(stored.unwrap() == content, "the blob must be what was sent");
        })
        .await;
    }

    /// The client of a single POST never learns the session behind it, so a
    /// body cut short must not leave one.
    #[tokio::test]
    async fn a_failed_single_post_upload_leaves_no_session() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let body = StreamReader::new(stream::iter([
                Ok(Bytes::from_static(b"half of")),
                Err(IoError::from(ErrorKind::ConnectionReset)),
            ]));

            let result = registry
                .handle_start_upload(
                    None,
                    StartUploadRequest {
                        namespace: namespace.clone(),
                        digest_algorithm: None,
                        target: Some(StartUploadTarget {
                            digest: Digest::sha256_of_bytes(b"half of the body"),
                            content_length: Some(16),
                        }),
                    },
                    body,
                )
                .await;

            assert!(result.is_err(), "a body cut short must fail the upload");
            let sessions: Vec<UploadSessionId> = registry
                .blob_store
                .stream_uploads(namespace)
                .try_collect()
                .await
                .unwrap();
            assert!(sessions.is_empty(), "left behind: {sessions:?}");
        })
        .await;
    }

    /// The `?digest-algorithm=` hint makes a session hash under that algorithm
    /// alone, which the closing PUT must still be able to finalize.
    #[tokio::test]
    async fn hinted_algorithm_completes_a_chunked_upload() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"chunked upload hinted as sha512";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, Some(Algorithm::Sha512))
                .await
                .unwrap();
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(content.len() as u64),
                    },
                    Cursor::new(content.to_vec()),
                )
                .await
                .unwrap();

            let expected_digest = Digest::from_bytes(Algorithm::Sha512, content);
            let response = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: expected_digest.clone(),
                        content_range: None,
                        content_length: Some(0),
                    },
                    Cursor::new(Vec::new()),
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response_digest(&response), expected_digest);
        })
        .await;
    }

    /// Closing a hinted session under a different algorithm is refused: the
    /// session never hashed the one the client finally asked for.
    #[tokio::test]
    async fn a_digest_outside_the_hinted_algorithm_is_refused() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"chunked upload hinted as sha512";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, Some(Algorithm::Sha512))
                .await
                .unwrap();
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(content.len() as u64),
                    },
                    Cursor::new(content.to_vec()),
                )
                .await
                .unwrap();

            let result = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: Digest::sha256_of_bytes(content),
                        content_range: None,
                        content_length: Some(0),
                    },
                    Cursor::new(Vec::new()),
                )
                .await;

            assert!(
                matches!(result, Err(Error::DigestInvalid)),
                "a digest the session never hashed must be refused, got {result:?}"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_complete_upload_succeeds_when_container_sweep_fails() {
        let test_case = FSRegistryTestCase::new();
        let registry = create_test_registry(
            failing_blob_store(
                &RegistryTestCase::blob_store(&test_case),
                FailOp::DeletePrefix,
            ),
            test_case.metadata_store(),
        );
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let content = b"test complete content despite cleanup failure";
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content),
            )
            .await
            .unwrap();

        let expected_digest = Digest::sha256_of_bytes(content);
        let response = registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    digest: expected_digest.clone(),
                    content_range: None,
                    content_length: Some(0),
                },
                Cursor::new(Vec::new()),
            )
            .await
            .unwrap()
            .into_response()
            .unwrap();

        assert_eq!(response_digest(&response), expected_digest);
        assert_eq!(
            registry.blob_store.read(&expected_digest).await.unwrap(),
            content
        );
    }

    #[tokio::test]
    async fn test_complete_upload_reuses_existing_blob_data() {
        let test_case = FSRegistryTestCase::new();
        let registry = create_test_registry(
            failing_blob_store(
                &RegistryTestCase::blob_store(&test_case),
                FailOp::CompleteUpload,
            ),
            test_case.metadata_store(),
        );
        let first_namespace = &Namespace::try_new("test-repo/first").unwrap();
        let second_namespace = &Namespace::try_new("test-repo/second").unwrap();
        let content = b"shared upload content";
        let digest = put_blob_direct(&registry.blob_store, content).await;

        registry
            .metadata_store
            .grant(first_namespace, &digest)
            .await
            .unwrap();

        let session_id = UploadSessionId::generate();
        registry
            .blob_store
            .create_upload(second_namespace, &session_id, None)
            .await
            .unwrap();
        registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: second_namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content),
            )
            .await
            .unwrap();

        registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: second_namespace.clone(),
                    session_id: session_id.clone(),
                    digest: digest.clone(),
                    content_range: None,
                    content_length: Some(0),
                },
                Cursor::new(Vec::new()),
            )
            .await
            .unwrap();

        assert_eq!(registry.blob_store.read(&digest).await.unwrap(), content);
        assert!(
            registry
                .metadata_store
                .can_read(second_namespace, &digest)
                .await
                .unwrap()
        );
        assert!(
            registry
                .blob_store
                .upload_summary(second_namespace, &session_id)
                .await
                .is_err()
        );

        test_case.cleanup().await;
    }

    #[tokio::test]
    async fn test_complete_upload_hashes_existing_blob_without_upload_storage_write() {
        let test_case = FSRegistryTestCase::new();
        let registry = create_test_registry(
            failing_blob_store(
                &RegistryTestCase::blob_store(&test_case),
                FailOp::WriteUpload,
            ),
            test_case.metadata_store(),
        );
        let first_namespace = &Namespace::try_new("test-repo/first").unwrap();
        let second_namespace = &Namespace::try_new("test-repo/second").unwrap();
        let content = b"shared monolithic upload content";
        let digest = put_blob_direct(&registry.blob_store, content).await;

        registry
            .metadata_store
            .grant(first_namespace, &digest)
            .await
            .unwrap();

        let session_id = UploadSessionId::generate();
        registry
            .blob_store
            .create_upload(second_namespace, &session_id, None)
            .await
            .unwrap();

        registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: second_namespace.clone(),
                    session_id: session_id.clone(),
                    digest: digest.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content),
            )
            .await
            .unwrap();

        assert!(
            registry
                .metadata_store
                .can_read(second_namespace, &digest)
                .await
                .unwrap()
        );
        assert!(
            registry
                .blob_store
                .upload_summary(second_namespace, &session_id)
                .await
                .is_err()
        );

        test_case.cleanup().await;
    }

    #[tokio::test]
    async fn test_delete_upload() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            registry
                .handle_cancel_upload(DeleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                })
                .await
                .unwrap();

            assert!(
                registry
                    .blob_store
                    .upload_summary(namespace, &session_id)
                    .await
                    .is_err()
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_get_upload_status() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"test range content";
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let response = registry
                .handle_upload_status(GetUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                })
                .await
                .unwrap()
                .into_status_response()
                .unwrap();
            assert_eq!(*response_header(&response, &RANGE), "0-0");

            let stream = Cursor::new(content);
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(content.len() as u64),
                    },
                    stream,
                )
                .await
                .unwrap();

            let response = registry
                .handle_upload_status(GetUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                })
                .await
                .unwrap()
                .into_status_response()
                .unwrap();
            assert_eq!(
                *response_header(&response, &RANGE),
                format!("0-{}", content.len() as u64 - 1)
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_patch_upload_offset_validation_still_works() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let stream = Cursor::new(b"some data".to_vec());
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(9),
                    },
                    stream,
                )
                .await
                .unwrap();

            let stream = Cursor::new(b"more data".to_vec());
            let result = registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: Some(ByteWindow {
                            start: 0,
                            end: None,
                        }),
                        content_length: Some(9),
                    },
                    stream,
                )
                .await;

            assert!(matches!(result, Err(Error::RangeNotSatisfiable)));
        })
        .await;
    }

    #[tokio::test]
    async fn test_complete_upload_digest_mismatch_still_rejected() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let session_id = UploadSessionId::generate();

            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            let stream = Cursor::new(b"test content".to_vec());
            registry
                .handle_patch_upload(
                    PatchUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        content_range: None,
                        content_length: Some(12),
                    },
                    stream,
                )
                .await
                .unwrap();

            let wrong_digest = Digest::from_str(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            )
            .unwrap();

            let empty_stream = Cursor::new(Vec::new());
            let result = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: wrong_digest.clone(),
                        content_range: None,
                        content_length: Some(0),
                    },
                    empty_stream,
                )
                .await;

            assert!(matches!(result, Err(Error::DigestInvalid)));
            assert!(
                registry
                    .blob_store
                    .upload_summary(namespace, &session_id)
                    .await
                    .is_err(),
                "a completion whose bytes hash to the wrong digest must abort its session"
            );
        })
        .await;
    }

    /// A re-PUT over an already-present blob is rejected on size as soon as
    /// the surplus byte past its declared length is read.
    #[tokio::test]
    async fn test_complete_upload_existing_blob_rejects_oversized_body() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = vec![b'x'; 100];
            let digest = put_blob_direct(&registry.blob_store, &content).await;

            let session_id = UploadSessionId::generate();
            registry
                .blob_store
                .create_upload(namespace, &session_id, None)
                .await
                .unwrap();

            // Declare far fewer bytes than the body actually carries.
            let result = registry
                .handle_complete_upload(
                    None,
                    CompleteUploadRequest {
                        namespace: namespace.clone(),
                        session_id: session_id.clone(),
                        digest: digest.clone(),
                        content_range: None,
                        content_length: Some(10),
                    },
                    Cursor::new(content),
                )
                .await;

            assert!(matches!(result, Err(Error::RangeNotSatisfiable)));
        })
        .await;
    }

    #[tokio::test]
    async fn test_complete_upload_with_corrupted_hash_state_returns_error() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let content = b"test content that should not be lost";
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        let stream = Cursor::new(content);
        registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                stream,
            )
            .await
            .unwrap();

        let summary = registry
            .blob_store
            .upload_summary(namespace, &session_id)
            .await
            .unwrap();

        assert_eq!(summary.size, content.len() as u64);

        // Corrupt the record so no final digest can be reconstructed.
        let session_file = test_case
            .blob_root()
            .join(namespace.upload_session_path(&session_id));
        fs::write(&session_file, b"not-a-valid-session-record").unwrap();

        let empty_stream = Cursor::new(Vec::new());
        let result = registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    digest: Digest::sha256_of_bytes(content),
                    content_range: None,
                    content_length: Some(0),
                },
                empty_stream,
            )
            .await;

        assert!(
            result.is_err(),
            "complete_upload should return error when hash state is corrupted"
        );

        let upload_path = namespace.upload_path(&session_id);
        let upload_file_path = test_case.blob_root().join(&upload_path);
        assert!(
            upload_file_path.exists(),
            "upload data should NOT be deleted when hash state is corrupted"
        );

        let preserved_content = fs::read(&upload_file_path).unwrap();
        assert_eq!(
            preserved_content, content,
            "original upload content should be preserved"
        );
    }

    /// A registry over the test case's stores with a tiny
    /// `max_blob_size_bytes`, so the cap can be exercised end-to-end.
    fn tiny_blob_cap_registry(
        test_case: &FSRegistryTestCase,
        max_blob_size_bytes: u64,
    ) -> Arc<Registry> {
        let resolver = Arc::new(
            RepositoryResolver::try_new(create_test_repositories())
                .expect("test repositories must not have overlapping prefixes"),
        );
        let config = RegistryConfig {
            max_blob_size_bytes,
            ..RegistryConfig::new(test_job_store(&test_case.metadata_store()))
        };
        Registry::new(
            test_case.blob_store(),
            test_case.metadata_store(),
            resolver,
            config,
        )
    }

    #[tokio::test]
    async fn patch_upload_known_length_over_cap_is_rejected_and_aborts_session() {
        let test_case = FSRegistryTestCase::new();
        let registry = tiny_blob_cap_registry(&test_case, 8);
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        let content = b"way past the eight byte cap";
        let result = registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: Some(content.len() as u64),
                },
                Cursor::new(content.to_vec()),
            )
            .await;

        assert!(
            matches!(result, Err(Error::BlobBodyTooLarge { limit: 8 })),
            "a known-length body over the cap must be rejected with BlobBodyTooLarge"
        );
        assert!(
            registry
                .blob_store
                .upload_summary(namespace, &session_id)
                .await
                .is_err(),
            "the oversized upload session must be aborted, not committed"
        );
    }

    #[tokio::test]
    async fn patch_upload_chunked_over_cap_is_rejected_and_aborts_session() {
        let test_case = FSRegistryTestCase::new();
        let registry = tiny_blob_cap_registry(&test_case, 8);
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        // Chunked, so the body is bounded mid-stream and the overflow is only
        // detected after the write.
        let content = b"way past the eight byte cap";
        let result = registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: None,
                },
                Cursor::new(content.to_vec()),
            )
            .await;

        assert!(
            matches!(result, Err(Error::BlobBodyTooLarge { limit: 8 })),
            "a chunked body over the cap must be rejected with BlobBodyTooLarge"
        );
        assert!(
            registry
                .blob_store
                .upload_summary(namespace, &session_id)
                .await
                .is_err(),
            "the oversized chunked upload session must be aborted, not committed"
        );
    }

    #[tokio::test]
    async fn complete_upload_chunked_over_cap_is_rejected_and_aborts_session() {
        let test_case = FSRegistryTestCase::new();
        let registry = tiny_blob_cap_registry(&test_case, 8);
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        // A single chunked PUT carrying the whole body must also be bounded.
        let content = b"single chunked PUT over the cap";
        let digest = Digest::sha256_of_bytes(content);
        let result = registry
            .handle_complete_upload(
                None,
                CompleteUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    digest: digest.clone(),
                    content_range: None,
                    content_length: None,
                },
                Cursor::new(content.to_vec()),
            )
            .await;

        assert!(
            matches!(result, Err(Error::BlobBodyTooLarge { limit: 8 })),
            "a chunked PUT over the cap must be rejected with BlobBodyTooLarge"
        );
        assert!(
            registry
                .blob_store
                .upload_summary(namespace, &session_id)
                .await
                .is_err(),
            "the oversized chunked PUT session must be aborted, not committed"
        );
    }

    /// A guarded grant that hits a covering collector run must fail closed
    /// with a retryable conflict: the body is already drained, so falling
    /// through to a fresh write would misreport a digest mismatch.
    #[tokio::test]
    async fn completing_over_an_existing_blob_fails_closed_while_gc_covers_it() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let content = b"existing bytes under a collector run";
        let digest = put_blob_direct(&test_case.blob_store(), content).await;

        let session_id = UploadSessionId::generate();
        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        let result = store
            .with_gc_claim(&digest, &digest, async |_| {
                Ok(registry
                    .handle_complete_upload(
                        None,
                        CompleteUploadRequest {
                            namespace: namespace.clone(),
                            session_id: session_id.clone(),
                            digest: digest.clone(),
                            content_range: None,
                            content_length: Some(content.len() as u64),
                        },
                        Cursor::new(content.to_vec()),
                    )
                    .await)
            })
            .await
            .unwrap();

        assert!(
            matches!(result, Err(Error::ReclamationInProgress(_))),
            "a gc-covered guarded grant must surface a retryable conflict, got {result:?}"
        );
    }

    #[tokio::test]
    async fn patch_upload_at_cap_is_accepted() {
        let test_case = FSRegistryTestCase::new();
        let registry = tiny_blob_cap_registry(&test_case, 8);
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let session_id = UploadSessionId::generate();

        registry
            .blob_store
            .create_upload(namespace, &session_id, None)
            .await
            .unwrap();

        // Exactly at the cap, via both the known-length and chunked paths.
        registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: None,
                    content_length: Some(4),
                },
                Cursor::new(b"abcd".to_vec()),
            )
            .await
            .expect("a body within the cap must be accepted");
        registry
            .handle_patch_upload(
                PatchUploadRequest {
                    namespace: namespace.clone(),
                    session_id: session_id.clone(),
                    content_range: Some(ByteWindow {
                        start: 4,
                        end: None,
                    }),
                    content_length: None,
                },
                Cursor::new(b"efgh".to_vec()),
            )
            .await
            .expect("a chunked body that fills the cap exactly must be accepted");

        let summary = registry
            .blob_store
            .upload_summary(namespace, &session_id)
            .await
            .unwrap();
        assert_eq!(
            summary.size, 8,
            "cumulative size must reach the cap exactly"
        );
    }
}
