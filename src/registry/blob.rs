use std::pin::pin;
use std::time::Duration;

use chrono::Utc;
use tokio::io::AsyncReadExt;
use tokio::time::timeout;
use tracing::{debug, info, instrument, warn};

use angos_oci::http_range::RequestRange;
use angos_oci::request::{DeleteBlobRequest, GetBlobRequest, HeadBlobRequest};
use angos_oci::{Digest, Namespace, UploadSessionId};
use angos_oci_service::{Accepted, BlobDescriptor, BlobGet, BlobStream};
use angos_storage::BoxedReader;

use crate::cache_fill::build_envelope;
use crate::event_webhook::event::{Event, EventActor, EventSubject};
use crate::jobs::Queue;
use crate::registry::blob_ownership::promote_and_grant;
use crate::registry::blob_store::in_place_upload::InPlaceSession;
use crate::registry::collector::Collector;
use crate::registry::holding::{
    Access, Hold, advertised, any_grant, finish_staged, finish_upload, readable,
};
use crate::registry::keys::{BlobId, UniqueId};
use crate::registry::metadata_store::LinkKind;
use crate::registry::{Error, Registry, Repository, record_pull_through, repository_name};

/// Default read buffer each frame of a streamed blob response is filled from.
/// tokio-util's own default is 4 KiB, which costs a quarter of a million
/// frames per GiB served.
pub const DEFAULT_BLOB_STREAM_FRAME_SIZE_BYTES: usize = 128 * 1024;

/// A whole-blob (`200`) stream, read locally or streamed from an upstream.
fn whole_blob_response(
    digest: &Digest,
    total_length: u64,
    body: BoxedReader,
) -> BlobStream<BoxedReader> {
    BlobStream {
        digest: digest.clone(),
        total_length,
        range: None,
        reader: body,
    }
}

/// Cache a pull-through blob for `namespace`, in the layout the store uses.
pub async fn cache_blob(
    collector: &Collector,
    namespace: &Namespace,
    digest: &Digest,
    stream: BoxedReader,
    content_length: u64,
) -> Result<(), Error> {
    debug!("Fetching blob: {digest}");
    if collector.metadata_store.switched_or_fail().await? {
        cache_in_place(collector, namespace, digest, stream, content_length).await?;
    } else {
        cache_staged(collector, namespace, digest, stream, content_length).await?;
    }
    info!("Caching of {digest} completed");
    Ok(())
}

/// A compromised or man-in-the-middle upstream must not poison the cache under
/// a trusted digest, so mismatched bytes never become the blob.
fn check_fetched(digest: &Digest, computed: &Digest) -> Result<(), Error> {
    if computed == digest {
        return Ok(());
    }
    warn!("Pull-through blob digest mismatch: expected {digest}, got {computed}");
    Err(Error::DigestInvalid)
}

/// Stage and finalize the bytes through the blob store, then grant `namespace`
/// a reference through the metadata store.
///
/// The two stores may be separate backends, so each write stands alone. Byte
/// presence is the dedup gate and the grant is idempotent, so a retry after a
/// partial fill re-grants without storing the bytes twice; a crash before the
/// grant leaves the bytes for scrub to reclaim.
async fn cache_staged(
    collector: &Collector,
    namespace: &Namespace,
    digest: &Digest,
    stream: BoxedReader,
    content_length: u64,
) -> Result<(), Error> {
    let (blob_store, metadata_store) = (&collector.blob_store, &collector.metadata_store);
    let session_id = UploadSessionId::generate();
    let result = async {
        // A single-shot copy of a known blob: hash only the target algorithm.
        let session = blob_store
            .create_upload(namespace, &session_id, Some(digest.algorithm()))
            .await?;
        let (computed_digest, hashed_size) = blob_store
            .write_upload(
                namespace,
                &session_id,
                session,
                stream,
                Some(content_length),
                digest.algorithm(),
            )
            .await?;
        check_fetched(digest, &computed_digest)?;
        // No request bounds how long the upstream took.
        if metadata_store.switched_or_fail().await? {
            let blob = (namespace, digest);
            return finish_staged(collector, blob, &session_id, hashed_size).await;
        }
        // Bytes land before the grant, mirroring the manifest path's
        // bytes-then-link order; both are fresh and inside the grace period.
        promote_and_grant(
            blob_store,
            metadata_store,
            namespace,
            &session_id,
            digest,
            hashed_size,
        )
        .await
    }
    .await;

    // A fill that fails partway otherwise strands a layer-sized staging
    // directory until scrub runs, and repeated failures would fill the disk;
    // a promotion leaves nothing to reclaim.
    if result.is_err()
        && let Err(error) = blob_store.delete_upload(namespace, &session_id).await
    {
        warn!("Failed to delete cache-fill upload state: {error}");
    }
    result
}

/// Upload the bytes where they stay, then have `namespace` hold them.
async fn cache_in_place(
    collector: &Collector,
    namespace: &Namespace,
    digest: &Digest,
    stream: BoxedReader,
    content_length: u64,
) -> Result<(), Error> {
    let blob_store = &collector.blob_store;
    let id = BlobId::from(UniqueId::generate());
    let mut session = InPlaceSession::try_new(namespace, Some(digest.algorithm()))?;
    blob_store.put_in_place_session(id, &session).await?;

    let window = Duration::from_secs(collector.metadata_store.settings.request_window_secs.get());
    let fetch = async {
        let algorithm = Some(digest.algorithm());
        let append = blob_store.append_in_place(
            id,
            session.clone(),
            stream,
            Some(content_length),
            algorithm,
        );
        let mut append = pin!(append);
        // No request bounds how long the upstream takes, and a session that
        // says nothing for long is swept.
        let appended = loop {
            if let Ok(appended) = timeout(window / 2, &mut append).await {
                break appended?;
            }
            session.last_activity = Utc::now();
            blob_store.put_in_place_session(id, &session).await?;
        };
        session = appended.session;
        check_fetched(digest, &appended.hasher.digest(digest.algorithm())?)
    };
    if let Err(e) = fetch.await {
        if let Err(error) = blob_store.cancel_in_place(id, &session).await {
            warn!("Failed to delete cache-fill upload state: {error}");
        }
        return Err(e);
    }
    let shared = any_grant(&collector.metadata_store, Some(namespace), digest).await?;
    let blob = (namespace, digest);
    finish_upload(collector, blob, id, session, shared, Utc::now()).await?;
    Ok(())
}

impl Registry {
    /// What gives `namespace` its local copy of a blob. A pull-through one
    /// needs the grant of a verified cache fill, since its manifest fills also
    /// reference digests nobody fetched for it.
    pub fn local_access(&self, namespace: &Namespace) -> Access {
        if self
            .resolver
            .resolve(namespace)
            .is_some_and(Repository::is_pull_through)
        {
            Access::Granted
        } else {
            Access::Referenced
        }
    }

    /// How `namespace` may read its local copy of `digest`.
    pub async fn local_hold(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<Option<Hold>, Error> {
        let access = self.local_access(namespace);
        readable(&self.metadata_store, namespace, digest, access).await
    }

    /// Whether `namespace` may read its local copy of `digest`.
    pub async fn can_read_local(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<bool, Error> {
        Ok(self.local_hold(namespace, digest).await?.is_some())
    }

    /// The size of a blob that a client may be told `namespace` has, as `access`
    /// gives it; `None` also when its bytes are gone.
    pub async fn advertised_size(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        access: Access,
    ) -> Result<Option<u64>, Error> {
        let hold = advertised(&self.collector, namespace, digest, access, Utc::now()).await?;
        let Some(hold) = hold else {
            return Ok(None);
        };
        if let Some(size) = hold.size() {
            return Ok(Some(size));
        }
        match self.blob_store.size_at(digest, hold.placement()).await {
            Ok(size) => Ok(Some(size)),
            Err(Error::BlobUnknown) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// `HEAD /v2/<name>/blobs/<digest>`: the blob's descriptor, no body.
    #[instrument]
    pub async fn handle_head_blob(
        &self,
        request: HeadBlobRequest,
    ) -> Result<BlobDescriptor, Error> {
        let access = self.local_access(&request.namespace);
        let held = self
            .advertised_size(&request.namespace, &request.digest, access)
            .await?;
        // A namespace no `[repository]` entry matches has no upstream, so it
        // serves what it owns and nothing else.
        let repository = self.resolver.resolve(&request.namespace);
        let (digest, size) = match (repository.filter(|r| r.is_pull_through()), held) {
            (Some(upstream), held) => self.head_cached_blob(upstream, request, held).await?,
            (None, Some(size)) => (request.digest, size),
            (None, None) => return Err(Error::BlobUnknown),
        };

        Ok(BlobDescriptor { digest, size })
    }

    /// HEAD on a pull-through namespace: the cached descriptor when the
    /// namespace owns the blob, `held` being its size, else the upstream's.
    async fn head_cached_blob(
        &self,
        upstream: &Repository,
        request: HeadBlobRequest,
        held: Option<u64>,
    ) -> Result<(Digest, u64), Error> {
        if let Some(size) = held {
            record_pull_through(&upstream.name, "blob", "hit");
            return Ok((request.digest, size));
        }
        record_pull_through(&upstream.name, "blob", "miss");
        upstream
            .head_blob(&request.accepted_types, &request.namespace, &request.digest)
            .await
    }

    /// GET on a pull-through namespace: the cached copy when the namespace
    /// owns the blob and the bytes are there, else the upstream's, which a
    /// cache-fill job then stores. The caller resolves `hold` once, so the hot
    /// path does not pay for the blob-index read twice.
    pub async fn get_cached_blob(
        &self,
        upstream: &Repository,
        request: &GetBlobRequest,
        hold: Option<Hold>,
        allow_redirect: bool,
    ) -> Result<BlobGet<BoxedReader>, Error> {
        if let Some(hold) = hold {
            match self.serve_local_blob(request, hold, allow_redirect).await {
                Ok(served) => {
                    record_pull_through(&upstream.name, "blob", "hit");
                    return Ok(served);
                }
                // Owned but the bytes are gone: re-fetch. Every other error
                // propagates instead of masquerading as a 404.
                Err(Error::BlobUnknown) => {}
                Err(error) => return Err(error),
            }
        }
        record_pull_through(&upstream.name, "blob", "miss");
        let fetched = upstream
            .get_blob(
                &request.accepted_types,
                &request.namespace,
                &request.digest,
                request.range,
            )
            .await?;

        self.dispatch_cache_fill(&request.namespace, &request.digest)
            .await;

        // An upstream is free to ignore `Range` and answer the whole blob,
        // which stays a valid answer; only its `206` becomes partial content.
        Ok(BlobGet::Content(BlobStream {
            digest: request.digest.clone(),
            total_length: fetched.length,
            range: fetched.content_range,
            reader: fetched.reader,
        }))
    }

    /// The locally held blob: a presigned redirect when the caller and
    /// `enable_blob_redirect` allow one and no range is asked, else a stream.
    pub async fn serve_local_blob(
        &self,
        request: &GetBlobRequest,
        hold: Hold,
        allow_redirect: bool,
    ) -> Result<BlobGet<BoxedReader>, Error> {
        let (digest, placement) = (&request.digest, hold.placement());
        if request.range.is_none()
            && allow_redirect
            && self.config.redirect.blob
            // A grant that records the size answers for the bytes.
            && (hold.size().is_some() || self.blob_store.size_at(digest, placement).await.is_ok())
            && let Ok(Some(location)) = self
                .blob_store
                .presigned_url_at(digest, placement, None)
                .await
        {
            return Ok(BlobGet::Redirect {
                digest: request.digest.clone(),
                location,
            });
        }
        Ok(BlobGet::Content(
            self.get_local_blob(digest, hold, request.range).await?,
        ))
    }

    /// Fire-and-forget enqueue of a pull-through cache-fill job. A failure is
    /// logged and counted but never bubbles up, so a scheduling glitch cannot
    /// degrade the client response.
    pub async fn dispatch_cache_fill(&self, namespace: &Namespace, digest: &Digest) {
        self.enqueue_best_effort(
            Queue::Cache,
            build_envelope(namespace, digest),
            &format!("cache job for {digest}"),
        )
        .await;
    }

    async fn get_local_blob(
        &self,
        digest: &Digest,
        hold: Hold,
        range: Option<RequestRange>,
    ) -> Result<BlobStream<BoxedReader>, Error> {
        let read = |start| {
            self.blob_store
                .reader_at(digest, hold.placement(), hold.size(), start)
        };
        let Some(requested_range) = range else {
            let (reader, total_length) = read(None).await?;
            return Ok(whole_blob_response(digest, total_length, reader));
        };

        let total_length = match hold.size() {
            Some(size) => size,
            None => self.blob_store.size_at(digest, hold.placement()).await?,
        };
        let Some(served) = requested_range.resolve(total_length)? else {
            let (reader, _) = read(None).await?;
            return Ok(whole_blob_response(digest, total_length, reader));
        };
        let (reader, _) = read(Some(served.start())).await?;
        let reader: BoxedReader = Box::new(reader.take(served.length()));

        Ok(BlobStream {
            digest: digest.clone(),
            total_length: served.length(),
            range: Some(served),
            reader,
        })
    }

    /// `DELETE /v2/<name>/blobs/<digest>`: the namespace no longer holds the
    /// blob; the collector reclaims the bytes once nobody does.
    #[instrument]
    pub async fn handle_delete_blob(&self, request: DeleteBlobRequest) -> Result<Accepted, Error> {
        let (store, namespace, digest) =
            (&self.metadata_store, &request.namespace, &request.digest);
        if !store.switched_or_fail().await? {
            match self.revoke_blob(namespace, digest).await {
                Err(Error::BlobUnknown) => {}
                revoked => return revoked.map(|()| Accepted),
            }
            // Another process may know that the store has switched.
            if store.list_own(namespace, digest).await?.grants().is_empty() {
                return Err(Error::BlobUnknown);
            }
            store.met_in_place_layout();
        }
        self.collector
            .delete_blob(namespace, digest, Utc::now())
            .await?;
        Ok(Accepted)
    }

    /// Delete a blob the way of 1.14: revoke the namespace's ownership, and the
    /// collector reclaims the bytes once every reference is stale.
    async fn revoke_blob(&self, namespace: &Namespace, digest: &Digest) -> Result<(), Error> {
        let links = match self
            .metadata_store
            .read_blob_index_namespace(namespace, digest)
            .await
        {
            Ok(links) => links,
            Err(Error::NotFound) => return Err(Error::BlobUnknown),
            Err(error) => return Err(error),
        };

        // Writers never remove reference entries, so only an entry whose
        // backing link still resolves counts: a stale one must not block the
        // client's delete-manifest-then-blobs flow.
        for link in &links {
            if matches!(link, LinkKind::Blob(link_digest) if link_digest == digest) {
                continue;
            }
            if self
                .metadata_store
                .reference_backed(namespace, link, digest)
                .await?
            {
                return Err(Error::BlobReferenced);
            }
        }

        // One delete of the `own` key; the bytes are the collector's to
        // reclaim once every reference is stale.
        self.metadata_store
            .revoke_blob_ownership(namespace, digest)
            .await
    }

    /// Resolves a blob GET to either a presigned redirect URL or a stream,
    /// then emits a `blob.pull` event. The redirect fast-path needs
    /// `allow_redirect`, `enable_blob_redirect`, no range, and locally
    /// available bytes.
    #[instrument(skip(self, request))]
    pub async fn handle_get_blob(
        &self,
        actor: Option<EventActor>,
        request: GetBlobRequest,
        allow_redirect: bool,
    ) -> Result<BlobGet<BoxedReader>, Error> {
        let repository = self.resolver.resolve(&request.namespace);
        let repository_name = repository_name(repository);

        let hold = self.local_hold(&request.namespace, &request.digest).await?;

        let response = match (repository.filter(|r| r.is_pull_through()), hold) {
            (Some(upstream), hold) => {
                self.get_cached_blob(upstream, &request, hold, allow_redirect)
                    .await?
            }
            (None, Some(hold)) => {
                self.serve_local_blob(&request, hold, allow_redirect)
                    .await?
            }
            (None, None) => return Err(Error::BlobUnknown),
        };

        let event = Event::new(
            EventSubject::BlobPull {
                digest: request.digest.clone(),
            },
            &request.namespace,
            &repository_name,
            actor.as_ref(),
        );
        self.dispatch_events(&[event]).await?;

        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Error as IoError, Result as IoResult};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use async_trait::async_trait;
    use futures_util::TryStreamExt;
    use http::StatusCode;
    use http::header::{CONTENT_LENGTH, CONTENT_RANGE};
    use tempfile::TempDir;
    use tokio::io::{AsyncRead, ReadBuf};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_cache::Config as CacheConfig;
    use angos_oci::http_range::ByteWindow;
    use angos_oci::{Namespace, Tag};
    use angos_storage::fs::{Backend as StorageFsBackend, Durability};
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
    use angos_storage::{Error as StorageError, ObjectStore};

    use crate::metrics_provider::metrics_provider;
    use crate::registry::blob_store::BlobStore;
    use crate::registry::keys::{DATA_ROOT, DigestExt, REPOS_ROOT};
    use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
    use crate::registry::repository::Config;
    use crate::registry::test_utils::{
        BlobLayout, FixedPresigner, RegistryTestCase, create_test_blob, create_test_registry,
        drop_links, for_each_backend, for_each_backend_in, get_blob, metadata_store_over,
        put_blob_direct, response_body, response_digest, response_header, seed_links,
        single_repo_resolver, test_job_store, upload_blob,
    };
    use crate::registry::{Registry, RegistryConfig};
    use crate::test_fixtures::client::test_client_config;

    use super::*;

    /// Runs `check` on `content` held by a manifest alone, as 1.14 may have
    /// left it, and once more when it was uploaded too.
    async fn held_either_way(
        test_case: &dyn RegistryTestCase,
        content: &[u8],
        check: impl AsyncFn(&Registry, &Repository, &Namespace, &Digest),
    ) {
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let (digest, repository) = create_test_blob(registry, &namespace, content).await;
        check(registry, &repository, &namespace, &digest).await;
        upload_blob(registry, &namespace, content).await;
        check(registry, &repository, &namespace, &digest).await;
    }

    #[tokio::test]
    async fn test_head_blob() {
        for_each_backend(async |test_case| {
            let content = b"test blob content";
            let head =
                async |registry: &Registry, _: &_, namespace: &Namespace, digest: &Digest| {
                    let response = registry
                        .handle_head_blob(HeadBlobRequest {
                            namespace: namespace.clone(),
                            digest: digest.clone(),
                            accepted_types: Vec::new(),
                        })
                        .await
                        .unwrap()
                        .into_response()
                        .unwrap();

                    assert_eq!(response_digest(&response), *digest);
                    assert_eq!(
                        *response_header(&response, &CONTENT_LENGTH),
                        content.len().to_string()
                    );
                };
            held_either_way(test_case, content, head).await;
        })
        .await;
    }

    /// Fails the `head` of one key, leaving every other operation intact.
    struct FailHeadOf {
        key: String,
    }

    #[async_trait]
    impl StoreHook for FailHeadOf {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            match op {
                StoreOp::Head { key } if key == self.key => {
                    Err(StorageError::Backend("injected head failure".to_string()))
                }
                _ => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn head_blob_propagates_transient_error_instead_of_404() {
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let digest = Digest::sha256_of_bytes(b"transient-head-blob");

        // Only the blob-size `head` fails, so the request still reaches the
        // size probe with access.
        let dir = TempDir::new().unwrap();
        let inner: Arc<dyn ObjectStore> =
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        let object: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            inner,
            FailHeadOf {
                key: digest.blob_path(),
            },
        ));
        let blob_store = Arc::new(BlobStore::new(object.clone(), None));
        let registry = create_test_registry(blob_store, metadata_store_over(object));

        registry
            .metadata_store
            .grant(namespace, &digest)
            .await
            .unwrap();

        let result = registry
            .handle_head_blob(HeadBlobRequest {
                namespace: namespace.clone(),
                digest: digest.clone(),
                accepted_types: Vec::new(),
            })
            .await;
        assert!(
            matches!(result, Err(Error::Internal(_))),
            "a transient size() error must propagate, not map to BlobUnknown; got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_get_blob() {
        for_each_backend(async |test_case| {
            let content = b"test blob content";
            held_either_way(
                test_case,
                content,
                async |registry, repository, namespace, digest| {
                    let response = get_blob(registry, repository, &[], namespace, digest, None)
                        .await
                        .unwrap();

                    assert_eq!(response.status(), StatusCode::OK);
                    assert_eq!(response_digest(&response), *digest);
                    assert_eq!(
                        *response_header(&response, &CONTENT_LENGTH),
                        content.len().to_string()
                    );
                    assert_eq!(response_body(response).await, content);
                },
            )
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn get_blob_rejects_local_blob_without_namespace_ownership() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"unowned blob content";
            let digest = put_blob_direct(&registry.blob_store, content).await;
            let repository = registry.repository_for_namespace(namespace).unwrap();

            let head_result = registry
                .handle_head_blob(HeadBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                    accepted_types: Vec::new(),
                })
                .await;
            assert!(matches!(head_result, Err(Error::BlobUnknown)));

            let get_result = get_blob(registry, repository, &[], namespace, &digest, None).await;
            assert!(matches!(get_result, Err(Error::BlobUnknown)));
        })
        .await;
    }

    #[tokio::test]
    async fn test_get_blob_with_range() {
        for_each_backend(async |test_case| {
            let content = b"test blob content";
            held_either_way(
                test_case,
                content,
                async |registry, repository, namespace, digest| {
                    let range = Some(RequestRange::FromTo(ByteWindow {
                        start: 5,
                        end: Some(10),
                    }));
                    let response = get_blob(registry, repository, &[], namespace, digest, range)
                        .await
                        .unwrap();

                    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
                    assert_eq!(response_digest(&response), *digest);
                    assert_eq!(
                        *response_header(&response, &CONTENT_RANGE),
                        format!("bytes 5-10/{}", content.len())
                    );
                    assert_eq!(*response_header(&response, &CONTENT_LENGTH), "6");
                    assert_eq!(response_body(response).await, &content[5..=10]);
                },
            )
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn delete_blob_rejects_manifest_referenced_blob() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"referenced blob content";
            let digest = put_blob_direct(&registry.blob_store, content).await;

            // A live referring revision, whose per-referrer entry is what pins
            // the blob against the delete.
            let manifest = put_blob_direct(&registry.blob_store, b"manifest").await;
            seed_links(
                &registry.metadata_store,
                namespace,
                &[(LinkKind::Digest(manifest.clone()), manifest.clone())],
            )
            .await
            .unwrap();
            registry
                .metadata_store
                .pin_references(
                    namespace,
                    &[(digest.clone(), LinkKind::ReferencedBy(manifest.clone()))],
                )
                .await
                .unwrap();

            let result = registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                })
                .await;
            assert!(matches!(result, Err(Error::BlobReferenced)));

            let stored_content = registry.blob_store.read(&digest).await.unwrap();
            assert_eq!(stored_content, content);
            assert!(
                registry
                    .metadata_store
                    .can_read(namespace, &digest)
                    .await
                    .unwrap(),
                "the referenced blob must stay readable after the refused delete"
            );
        })
        .await;
    }

    /// The conformance delete flow: a manifest, then its layer blob. The stale
    /// manifest entry writers leave behind must grant neither the delete gate
    /// nor read access. In place, a reference this young may be a push whose
    /// manifest is on its way, and refuses the deletion.
    #[tokio::test]
    async fn deleted_blob_is_unreadable_despite_stale_manifest_reference() {
        for_each_backend_in(&[BlobLayout::Former], async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"stale referenced blob";
            let digest = put_blob_direct(&registry.blob_store, content).await;
            let ownership = &registry.metadata_store;
            ownership.grant(namespace, &digest).await.unwrap();

            let link = LinkKind::ReferencedBy(Digest::sha256_of_bytes(b"manifest"));
            registry
                .metadata_store
                .pin_references(
                    namespace,
                    &[(
                        digest.clone(),
                        LinkKind::ReferencedBy(Digest::sha256_of_bytes(b"manifest")),
                    )],
                )
                .await
                .unwrap();
            drop_links(&registry.metadata_store, namespace, &[link])
                .await
                .unwrap();

            registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                })
                .await
                .unwrap();

            assert!(!ownership.can_read(namespace, &digest).await.unwrap());
            let head = registry
                .handle_head_blob(HeadBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                    accepted_types: Vec::new(),
                })
                .await;
            assert!(matches!(head, Err(Error::BlobUnknown)));
        })
        .await;
    }

    #[tokio::test]
    async fn delete_blob_rejects_all_metadata_references() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let parent = put_blob_direct(&registry.blob_store, b"index manifest").await;
            // Every kind is backed only while a referring manifest's revision
            // resolves, so each case names `parent`.
            seed_links(
                &registry.metadata_store,
                namespace,
                &[(LinkKind::Digest(parent.clone()), parent.clone())],
            )
            .await
            .unwrap();
            let subject = Digest::sha256_of_bytes(b"subject manifest");

            let cases = [
                LinkKind::Digest(Digest::sha256_of_bytes(b"digest reference")),
                LinkKind::Tag(Tag::try_new("latest").unwrap()),
                LinkKind::ReferencedBy(parent.clone()),
                LinkKind::Referrer {
                    subject,
                    referrer: Digest::sha256_of_bytes(b"referrer manifest"),
                },
            ];

            for link in cases {
                let content = format!("content for {link}").into_bytes();
                let digest = put_blob_direct(&registry.blob_store, &content).await;
                registry
                    .metadata_store
                    .grant(namespace, &digest)
                    .await
                    .unwrap();

                let retargeted = retarget_link(&link, &digest);
                match &link {
                    LinkKind::ReferencedBy(_) => {
                        registry
                            .metadata_store
                            .pin_references(
                                namespace,
                                &[(digest.clone(), LinkKind::ReferencedBy(parent.clone()))],
                            )
                            .await
                    }
                    _ => {
                        seed_links(
                            &registry.metadata_store,
                            namespace,
                            &[(retargeted, digest.clone())],
                        )
                        .await
                    }
                }
                .unwrap();

                let result = registry
                    .handle_delete_blob(DeleteBlobRequest {
                        namespace: namespace.clone(),
                        digest: digest.clone(),
                    })
                    .await;
                assert!(matches!(result, Err(Error::BlobReferenced)));
                assert_eq!(registry.blob_store.read(&digest).await.unwrap(), content);
            }
        })
        .await;
    }

    fn retarget_link(link: &LinkKind, digest: &Digest) -> LinkKind {
        match link {
            LinkKind::Digest(_) => LinkKind::Digest(digest.clone()),
            LinkKind::Referrer {
                subject,
                referrer: _,
            } => LinkKind::Referrer {
                subject: subject.clone(),
                referrer: digest.clone(),
            },
            // Nothing to retarget: these name no separate blob.
            LinkKind::Blob(_) | LinkKind::Tag(_) | LinkKind::ReferencedBy(_) => link.clone(),
        }
    }

    #[tokio::test]
    async fn delete_blob_keeps_data_owned_by_other_namespace() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let first = &Namespace::try_new("test-repo/first").unwrap();
            let second = &Namespace::try_new("test-repo/second").unwrap();
            let content = b"shared blob content";
            let digest = put_blob_direct(&registry.blob_store, content).await;
            let ownership = &registry.metadata_store;

            ownership.grant(first, &digest).await.unwrap();
            ownership.grant(second, &digest).await.unwrap();

            registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: first.clone(),
                    digest: digest.clone(),
                })
                .await
                .unwrap();

            assert_eq!(registry.blob_store.read(&digest).await.unwrap(), content);
            assert!(!ownership.can_read(first, &digest).await.unwrap());
            assert!(ownership.can_read(second, &digest).await.unwrap());

            registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: second.clone(),
                    digest: digest.clone(),
                })
                .await
                .unwrap();

            // Every owner revoked: the bytes wait for the collector.
            assert!(registry.blob_store.read(&digest).await.is_ok());
            assert!(!ownership.can_read(second, &digest).await.unwrap());
        })
        .await;
    }

    #[tokio::test]
    async fn delete_blob_rejects_unowned_blob() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let content = b"unowned delete content";
            let digest = put_blob_direct(&registry.blob_store, content).await;

            let result = registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                })
                .await;
            assert!(matches!(result, Err(Error::BlobUnknown)));

            let stored_content = registry.blob_store.read(&digest).await.unwrap();
            assert_eq!(stored_content, content);
        })
        .await;
    }

    #[tokio::test]
    async fn cache_blob_grants_the_namespace_what_it_fetched() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo").unwrap();
            let content = b"cached pull-through blob content";
            let digest = Digest::sha256_of_bytes(content);
            let stream = Box::new(Cursor::new(content.to_vec()));

            cache_blob(
                &registry.collector,
                &namespace,
                &digest,
                stream,
                content.len() as u64,
            )
            .await
            .unwrap();

            let store = &registry.metadata_store;
            let hold = readable(store, &namespace, &digest, Access::Granted).await;
            assert!(hold.unwrap().is_some());

            let repository = registry.repository_for_namespace(&namespace).unwrap();
            let response = get_blob(registry, repository, &[], &namespace, &digest, None)
                .await
                .unwrap();

            assert_eq!(response_body(response).await, content);
        })
        .await;
    }

    /// A range over a blob the cache does not hold yet must be forwarded to
    /// the upstream and answered `206`, not refused with `416`, so one URL
    /// answers the same whatever the cache state.
    #[tokio::test]
    async fn ranged_get_of_an_uncached_pull_through_blob_serves_partial_content() {
        let content = b"pull-through ranged blob content";
        let digest = Digest::sha256_of_bytes(content);
        let content_range = format!("bytes 5-10/{}", content.len());

        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v2/repo/blobs/{digest}")))
            .and(header("range", "bytes=5-10"))
            .respond_with(
                ResponseTemplate::new(206)
                    .insert_header("content-range", content_range.as_str())
                    .set_body_bytes(&content[5..=10]),
            )
            .mount(&mock_server)
            .await;

        let config = Config {
            upstream: vec![test_client_config(mock_server.uri())],
            ..Default::default()
        };
        let cache_backend = CacheConfig::Memory.to_backend().unwrap();
        let repository = Repository::try_new(
            "local",
            &config,
            &cache_backend,
            DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        )
        .await
        .unwrap();

        let dir = TempDir::new().unwrap();
        let object: Arc<dyn ObjectStore> =
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        let registry = create_test_registry(
            Arc::new(BlobStore::new(object.clone(), None)),
            metadata_store_over(object),
        );
        let namespace = &Namespace::try_new("local/repo").unwrap();
        let range = Some(RequestRange::FromTo(ByteWindow {
            start: 5,
            end: Some(10),
        }));

        let response = get_blob(&registry, &repository, &[], namespace, &digest, range)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(*response_header(&response, &CONTENT_RANGE), content_range);
        assert_eq!(response_body(response).await, &content[5..=10]);
        assert_eq!(
            metrics_provider()
                .pull_through_total
                .with_label_values(&["local", "blob", "miss"])
                .get(),
            1,
            "a blob the upstream served counts one pull-through miss"
        );
    }

    #[tokio::test]
    async fn redirected_get_of_a_cached_blob_counts_a_pull_through_hit() {
        let mock_server = MockServer::start().await;
        let config = Config {
            upstream: vec![test_client_config(mock_server.uri())],
            ..Default::default()
        };
        let cache_backend = CacheConfig::Memory.to_backend().unwrap();
        let repository = Repository::try_new(
            "redirect-cache",
            &config,
            &cache_backend,
            DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        )
        .await
        .unwrap();

        let dir = TempDir::new().unwrap();
        let object: Arc<dyn ObjectStore> =
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        let metadata_store = metadata_store_over(object.clone());
        let blob_store = Arc::new(BlobStore::new(
            object,
            Some((Arc::new(FixedPresigner), Duration::from_secs(60))),
        ));
        let registry = Registry::new(
            blob_store,
            metadata_store.clone(),
            single_repo_resolver("redirect-cache", repository),
            RegistryConfig::new(test_job_store(&metadata_store)),
        );
        let namespace = Namespace::try_new("redirect-cache/alpine").unwrap();
        let digest = upload_blob(&registry, &namespace, b"cached blob").await;
        let hits = || {
            metrics_provider()
                .pull_through_total
                .with_label_values(&["redirect-cache", "blob", "hit"])
                .get()
        };
        let before = hits();

        let response = registry
            .handle_get_blob(
                None,
                GetBlobRequest {
                    namespace,
                    digest,
                    accepted_types: Vec::new(),
                    range: None,
                },
                true,
            )
            .await
            .unwrap();

        assert!(
            matches!(response, BlobGet::Redirect { .. }),
            "a cached blob with a presigner must take the redirect fast path"
        );
        assert_eq!(
            hits(),
            before + 1,
            "a redirected pull of a cached blob counts one pull-through hit"
        );
    }

    /// A pull-through manifest fill references digests it never fetched, so a
    /// layer another namespace stores later is still the upstream's to serve.
    #[tokio::test]
    async fn a_pull_through_namespace_serves_only_blobs_it_fetched() {
        let upstream = MockServer::start().await;
        let config = Config {
            upstream: vec![test_client_config(upstream.uri())],
            ..Default::default()
        };
        let cache_backend = CacheConfig::Memory.to_backend().unwrap();
        let repository = Repository::try_new(
            "mirror",
            &config,
            &cache_backend,
            DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        )
        .await
        .unwrap();
        let resolver = single_repo_resolver("mirror", repository);

        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let registry = Registry::new(
                test_case.blob_store(),
                metadata_store.clone(),
                resolver.clone(),
                RegistryConfig::new(test_job_store(&metadata_store)),
            );
            let namespace = Namespace::try_new("mirror/app").unwrap();
            let manifest = Digest::sha256_of_bytes(b"upstream manifest");
            let content = b"a layer another namespace pushed";
            let digest = Digest::sha256_of_bytes(content);
            metadata_store
                .pin_references(
                    &namespace,
                    &[(digest.clone(), LinkKind::ReferencedBy(manifest.clone()))],
                )
                .await
                .unwrap();
            metadata_store
                .put_revision(&namespace, &manifest, None, None, None)
                .await
                .unwrap();
            put_blob_direct(&test_case.blob_store(), content).await;
            assert!(
                metadata_store.can_read(&namespace, &digest).await.unwrap(),
                "the pin must count as a reference, or nothing here is tested"
            );

            let head = registry
                .handle_head_blob(HeadBlobRequest {
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                    accepted_types: Vec::new(),
                })
                .await;
            assert!(matches!(head, Err(Error::BlobUnknown)), "got: {head:?}");
            let get = registry
                .handle_get_blob(
                    None,
                    GetBlobRequest {
                        namespace,
                        digest,
                        accepted_types: Vec::new(),
                        range: None,
                    },
                    false,
                )
                .await;
            assert!(matches!(get, Err(Error::BlobUnknown)));
        })
        .await;
    }

    /// What the blob store holds once the sessions were swept long after.
    async fn left_in_store(test_case: &dyn RegistryTestCase) -> Vec<String> {
        let collector = &test_case.registry().collector;
        let window = collector.metadata_store.settings.request_window();
        collector
            .sweep_sessions(Utc::now() + window * 4)
            .await
            .unwrap();
        keys_below(test_case, "").await
    }

    async fn keys_below(test_case: &dyn RegistryTestCase, prefix: &str) -> Vec<String> {
        let blob_store = test_case.blob_store();
        let object = blob_store.object_store();
        object.list_all(prefix).try_collect().await.unwrap()
    }

    /// A reader that fails on its first poll, standing in for an upstream
    /// dropping mid-fill.
    struct FailingReader;

    impl AsyncRead for FailingReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<IoResult<()>> {
            Poll::Ready(Err(IoError::other("upstream dropped mid-fill")))
        }
    }

    /// A fill that fails partway must not strand its staged session: the bytes
    /// are layer-sized, so leaving them for scrub turns an ordinary upstream
    /// fault into disk pressure.
    #[tokio::test]
    async fn cache_blob_reclaims_its_session_when_the_fill_fails() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo").unwrap();
            let digest = Digest::sha256_of_bytes(b"bytes that never arrive");

            let result = cache_blob(
                &registry.collector,
                &namespace,
                &digest,
                Box::new(FailingReader),
                64,
            )
            .await;

            assert!(result.is_err(), "a fill whose upstream drops must fail");
            assert_eq!(
                keys_below(test_case, REPOS_ROOT).await,
                Vec::<String>::new(),
                "a failed fill must not strand its staged upload session"
            );
            assert_eq!(left_in_store(test_case).await, Vec::<String>::new());
        })
        .await;
    }

    /// Cache-poisoning guard: bytes that do not hash to the requested digest
    /// must be rejected and never cached under it.
    #[tokio::test]
    async fn cache_blob_rejects_content_not_matching_requested_digest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo").unwrap();
            let poisoned = b"bytes an upstream served for the wrong digest";
            let requested = Digest::sha256_of_bytes(b"what the client actually asked for");

            let result = cache_blob(
                &registry.collector,
                &namespace,
                &requested,
                Box::new(Cursor::new(poisoned.to_vec())),
                poisoned.len() as u64,
            )
            .await;

            assert!(
                matches!(result, Err(Error::DigestInvalid)),
                "mismatched pull-through content must be rejected; got: {result:?}"
            );
            assert!(
                registry.blob_store.read(&requested).await.is_err(),
                "poisoned bytes must not be cached under the requested digest"
            );
            for root in [REPOS_ROOT, DATA_ROOT] {
                assert_eq!(
                    keys_below(test_case, root).await,
                    Vec::<String>::new(),
                    "the rejected fill must not leave its bytes behind"
                );
            }
            assert_eq!(left_in_store(test_case).await, Vec::<String>::new());
        })
        .await;
    }

    #[tokio::test]
    async fn get_blob_rejects_range_start_at_blob_length() {
        for_each_backend(async |test_case| {
            let content = b"range boundary";
            held_either_way(
                test_case,
                content,
                async |registry, repository, namespace, digest| {
                    let range = Some(RequestRange::FromTo(ByteWindow {
                        start: content.len() as u64,
                        end: None,
                    }));
                    let result =
                        get_blob(registry, repository, &[], namespace, digest, range).await;

                    assert!(matches!(result, Err(Error::RangeNotSatisfiable)));
                },
            )
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn get_blob_ignores_ranges_for_empty_blobs() {
        for_each_backend(async |test_case| {
            held_either_way(
                test_case,
                b"",
                async |registry, repository, namespace, digest| {
                    let range = Some(RequestRange::FromTo(ByteWindow {
                        start: 0,
                        end: None,
                    }));
                    let response = get_blob(registry, repository, &[], namespace, digest, range)
                        .await
                        .unwrap();

                    // An empty blob has no satisfiable window, so the range is
                    // ignored.
                    assert_eq!(response.status(), StatusCode::OK);
                    let body = response_body(response).await;
                    assert!(body.is_empty(), "{body:?}");
                },
            )
            .await;
        })
        .await;
    }
}
