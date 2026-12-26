use std::collections::HashMap;
use std::io::Cursor;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use bytesize::ByteSize;
use chrono::{DateTime, Utc};
use http::Response;
use http::header::{HeaderName, HeaderValue};
use http_body_util::BodyExt;
use reqwest::Client;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, empty};
use uuid::Uuid;

use angos_cache::Config as CacheConfig;
use angos_oci::header::{DOCKER_CONTENT_DIGEST, DOCKER_UPLOAD_UUID};
use angos_oci::http_range::RequestRange;
use angos_oci::request::{
    CompleteUploadRequest, GetBlobRequest, GetManifestRequest, GetReferrersRequest,
    GetUploadRequest, StartUploadRequest,
};
use angos_oci::{
    Descriptor, Digest, Manifest, MediaRange, MediaType, Namespace, Reference, Tag, UploadSessionId,
};
use angos_oci_client::RegistryClient;
use angos_oci_service::{BlobGet, ManifestGet, ManifestWritten, StartUpload};
use angos_s3_client::Backend as S3HttpBackend;
use angos_s3_client::test_util::{
    TEST_ACCESS_KEY, TEST_BUCKET, TEST_REGION, TEST_SECRET_KEY, test_endpoint,
};
use angos_secret::Secret;
use angos_storage::fs::Backend as StorageFsBackend;
use angos_storage::s3::Backend as StorageS3Backend;
use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
use angos_storage::{Error as StorageError, ObjectStore, PresignedStore};
use angos_transport::ResponseBody;

use crate::configuration::RegexPattern;
use crate::event_webhook::event::EventActor;
use crate::jobs::Queue;
use crate::jobs::store::{ClaimMode, JobStore};
use crate::metrics_provider;
use crate::policy::RetentionPolicy;
use crate::registry::blob_store::config::TransportFields;
use crate::registry::blob_store::{BlobStore, BlobStoreConfig, FsBackendConfig, S3BackendConfig};
use crate::registry::holding::{Access, readable};
use crate::registry::keys::{LAYOUT_KEY, NamespaceExt};
use crate::registry::manifest::{
    DEFAULT_MAX_MANIFEST_SIZE_BYTES, ReferencePolicy, StoreManifest, hosted_manifest_error,
};
use crate::registry::metadata_store::{AccessEntry, LinkKind, MetadataStore, Settings};
use crate::registry::repository_resolver::RepositoryResolver;
use crate::registry::s3_connection::S3ConnectionConfig;
use crate::registry::{Error, Registry, RegistryConfig, Repository};
use crate::replication::{ReplicationDownstream, ReplicationJob, ReplicationMode};

/// Connection to the live S3 test backend, single-sourced from the s3-client
/// fixtures so credentials, bucket, and the endpoint override live in one place.
pub fn s3_test_connection(key_prefix: String) -> S3ConnectionConfig {
    S3ConnectionConfig {
        access_key_id: Secret::new(TEST_ACCESS_KEY.to_string()),
        secret_key: Secret::new(TEST_SECRET_KEY.to_string()),
        endpoint: test_endpoint(),
        region: TEST_REGION.to_string(),
        bucket: TEST_BUCKET.to_string(),
        key_prefix,
    }
}

/// A cache-less [`MetadataStore`] and a presign-less [`BlobStore`] over
/// separate roots of a fresh temp directory, so a read from the wrong store
/// finds nothing. Keep the stack alive for the test's duration: dropping it
/// deletes the directory.
pub struct FsTestStack {
    pub dir: TempDir,
    pub metadata_store: Arc<MetadataStore>,
    pub blob_store: Arc<BlobStore>,
}

/// A [`fs_test_stack`] of that `layout`.
pub async fn fs_test_stack_in(layout: BlobLayout) -> FsTestStack {
    let stack = fs_test_stack();
    if layout == BlobLayout::InPlace {
        switch_to_in_place_blobs(&stack.metadata_store).await;
    }
    stack
}

pub fn fs_test_stack() -> FsTestStack {
    metrics_provider::initialize_metrics();
    let dir = TempDir::new().expect("temp dir for fs test stack");
    let metadata_store = Arc::new(MetadataStore::new(
        Arc::new(StorageFsBackend::new(&dir.path().join("meta"), false)),
        Settings::default(),
    ));
    let blob_store = Arc::new(BlobStore::new(
        Arc::new(StorageFsBackend::new(&dir.path().join("blob"), false)),
        None,
    ));
    FsTestStack {
        dir,
        metadata_store,
        blob_store,
    }
}

/// Hands out a fixed URL so the redirect fast path runs over any store.
pub struct FixedPresigner;

#[async_trait]
impl PresignedStore for FixedPresigner {
    async fn presign_get(
        &self,
        key: &str,
        _ttl: Duration,
        _content_type: Option<&str>,
    ) -> Result<String, StorageError> {
        Ok(format!("https://presigned.test/{key}"))
    }
}

/// Resolver over a single named repository.
pub fn single_repo_resolver(name: &str, repository: Repository) -> Arc<RepositoryResolver> {
    let mut repositories = HashMap::new();
    repositories.insert(name.to_string(), repository);
    Arc::new(RepositoryResolver::try_new(Arc::new(repositories)).expect("test resolver"))
}

/// The blob layout of a test's store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobLayout {
    /// The one 1.14 reads, which a store keeps until it is told to switch.
    Former,
    InPlace,
}

pub const EVERY_LAYOUT: &[BlobLayout] = &[BlobLayout::Former, BlobLayout::InPlace];

/// Run `test` once per registry backend and layout, for the behaviour both
/// layouts owe. One that looks at the keys of a layout pins it with
/// [`for_each_backend_in`].
pub async fn for_each_backend<F>(test: F)
where
    F: AsyncFn(&dyn RegistryTestCase),
{
    for_each_backend_in(EVERY_LAYOUT, test).await;
}

/// [`for_each_backend`] over the former layout alone, the one that scrub and
/// prune know how to maintain.
pub async fn for_each_former_backend<F>(test: F)
where
    F: AsyncFn(&dyn RegistryTestCase),
{
    for_each_backend_in(&[BlobLayout::Former], test).await;
}

/// Run `test` once per registry backend and layout given, naming the active
/// ones in the captured output and running the case's cleanup afterwards.
pub async fn for_each_backend_in<F>(layouts: &[BlobLayout], test: F)
where
    F: AsyncFn(&dyn RegistryTestCase),
{
    for layout in layouts {
        let cases: [Box<dyn RegistryTestCase>; 2] = [
            Box::new(FSRegistryTestCase::new()),
            Box::new(S3RegistryTestCase::new()),
        ];
        for case in cases {
            eprintln!("running against the {} backend, {layout:?}", case.name());
            if *layout == BlobLayout::InPlace {
                switch_to_in_place_blobs(&case.metadata_store()).await;
            }
            test(case.as_ref()).await;
            case.cleanup().await;
        }
    }
}

/// Have `store` use the in-place layout, for so long that its collector runs.
pub async fn switch_to_in_place_blobs(store: &MetadataStore) {
    let body = json!({"switched_at": DateTime::UNIX_EPOCH}).to_string();
    store
        .object_store()
        .put(LAYOUT_KEY, Bytes::from(body))
        .await
        .unwrap();
    assert!(store.switched_now().await.unwrap());
}

/// A [`MetadataStore`] over `object`.
pub fn metadata_store_over(object: Arc<dyn ObjectStore>) -> Arc<MetadataStore> {
    // Tests exercise reclamation immediately; the race tests needing the grace
    // protection set their own.
    Arc::new(MetadataStore::new(
        object,
        Settings {
            gc_grace_secs: 0,
            // Tests sleep this out; the real linger would stall every run.
            release_linger_ms: 100,
            ..Settings::default()
        },
    ))
}

/// Counts the store operations its predicate matches.
struct OpCounter<F> {
    counted: F,
    count: Arc<AtomicUsize>,
}

#[async_trait]
impl<F: Fn(&StoreOp<'_>) -> bool + Send + Sync> StoreHook for OpCounter<F> {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if (self.counted)(&op) {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// A [`MetadataStore`] over `object` counting the operations `counted` matches.
pub fn counting_metadata_store(
    object: Arc<dyn ObjectStore>,
    counted: impl Fn(&StoreOp<'_>) -> bool + Send + Sync + 'static,
) -> (Arc<MetadataStore>, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let hook = OpCounter {
        counted,
        count: count.clone(),
    };
    (
        metadata_store_over(Arc::new(HookedStore::new(object, hook))),
        count,
    )
}

/// Plant one access entry stamped `at` with a raw put, as a sibling replica's
/// pull would land.
pub async fn put_access_entry_at(
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    link: &LinkKind,
    client: &str,
    at: DateTime<Utc>,
) {
    let body = serde_json::to_vec(&AccessEntry {
        client: client.to_string(),
        client_ip: None,
        method: None,
        at,
    })
    .unwrap();
    metadata_store
        .object_store()
        .put(
            &namespace.atime_entry_path(link, at, client).unwrap(),
            Bytes::from(body),
        )
        .await
        .unwrap();
}

/// The queue a test registry enqueues into. Nothing drains it unless the test
/// spawns the loops itself, which is the point: building a registry starts no
/// background work.
pub fn test_job_store(metadata_store: &MetadataStore) -> Arc<JobStore> {
    Arc::new(JobStore::new(metadata_store, "test", ClaimMode::Atomic))
}

pub fn create_test_repositories() -> Arc<HashMap<String, Repository>> {
    metrics_provider::initialize_metrics();

    let mut repositories = HashMap::new();
    repositories.insert(
        "test-repo".to_string(),
        repository_with_replication("test-repo", Vec::new()),
    );

    Arc::new(repositories)
}

pub fn create_test_registry(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
) -> Arc<Registry> {
    create_test_registry_with(blob_store, metadata_store, true)
}

/// Like [`create_test_registry`] but pins whether `handle_put_manifest`
/// enforces manifest-reference validation.
pub fn create_test_registry_with(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    validate_manifest_references: bool,
) -> Arc<Registry> {
    let resolver = Arc::new(
        RepositoryResolver::try_new(create_test_repositories())
            .expect("test repositories must not have overlapping prefixes"),
    );
    let config = RegistryConfig {
        validate_manifest_references,
        ..RegistryConfig::new(test_job_store(&metadata_store))
    };

    Registry::new(blob_store, metadata_store, resolver, config)
}

/// Like [`create_test_registry`] but records pull times, which the default
/// configuration leaves off.
pub fn create_test_registry_recording_pulls(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
) -> Arc<Registry> {
    let resolver = Arc::new(
        RepositoryResolver::try_new(create_test_repositories())
            .expect("test repositories must not have overlapping prefixes"),
    );

    let config = RegistryConfig {
        update_pull_time: true,
        ..RegistryConfig::new(test_job_store(&metadata_store))
    };

    Registry::new(blob_store, metadata_store, resolver, config)
}

/// Like [`create_test_registry`] but with its own manifest size limit.
pub fn create_test_registry_with_max_manifest_size(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    max_manifest_size_bytes: usize,
) -> Arc<Registry> {
    let resolver = Arc::new(
        RepositoryResolver::try_new(create_test_repositories())
            .expect("test repositories must not have overlapping prefixes"),
    );
    let config = RegistryConfig {
        max_manifest_size_bytes,
        ..RegistryConfig::new(test_job_store(&metadata_store))
    };

    Registry::new(blob_store, metadata_store, resolver, config)
}

/// Parse a media type that tests know to be valid.
pub fn media_type(value: &str) -> MediaType {
    MediaType::try_new(value).unwrap()
}

/// An unfiltered referrers listing of `subject` at the default page size.
pub fn referrers_request(namespace: &Namespace, subject: &Digest) -> GetReferrersRequest {
    GetReferrersRequest {
        namespace: namespace.clone(),
        digest: subject.clone(),
        artifact_type: None,
        last: None,
    }
}

/// Open an upload session as a client does, in the layout the store uses.
pub async fn start_upload(registry: &Registry, namespace: &Namespace) -> UploadSessionId {
    let request = StartUploadRequest {
        namespace: namespace.clone(),
        digest_algorithm: None,
        target: None,
    };
    match registry.handle_start_upload(None, request, empty()).await {
        Ok(StartUpload::Session(session)) => session.session_id,
        started => panic!("expected an upload session, got {started:?}"),
    }
}

/// Upload `content` through the full registry upload state machine, returning
/// its SHA-256 digest.
pub async fn upload_blob(registry: &Registry, namespace: &Namespace, content: &[u8]) -> Digest {
    let session_id = start_upload(registry, namespace).await;
    let body = content.to_vec();
    let digest = Digest::sha256_of_bytes(&body);
    registry
        .handle_complete_upload(
            None,
            CompleteUploadRequest {
                namespace: namespace.clone(),
                session_id: session_id.clone(),
                digest: digest.clone(),
                content_range: None,
                content_length: Some(body.len() as u64),
            },
            Cursor::new(body),
        )
        .await
        .unwrap();
    digest
}

/// How much of an upload the registry says it has.
pub async fn received(
    registry: &Registry,
    namespace: &Namespace,
    session_id: &UploadSessionId,
) -> Result<u64, Error> {
    let request = GetUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
    };
    Ok(registry.handle_upload_status(request).await?.received)
}

/// The blob as `namespace` reads it.
pub async fn stored(
    registry: &Registry,
    namespace: &Namespace,
    digest: &Digest,
) -> Result<Vec<u8>, Error> {
    let request = GetBlobRequest {
        namespace: namespace.clone(),
        digest: digest.clone(),
        accepted_types: Vec::new(),
        range: None,
    };
    let served = registry
        .handle_get_blob(None, request, /* allow_redirect= */ false)
        .await?;
    let BlobGet::Content(content) = served else {
        panic!("no redirect was allowed");
    };
    let mut body = Vec::new();
    content
        .reader
        .take(content.total_length)
        .read_to_end(&mut body)
        .await?;
    Ok(body)
}

/// Test seeding: make each `(link, target)` exist, through the same write the
/// repair path uses. Batching is a fixture convenience; the store itself only
/// ever writes one key at a time.
pub async fn seed_links(
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    links: &[(LinkKind, Digest)],
) -> Result<(), Error> {
    for (link, target) in links {
        metadata_store.write_link(namespace, link, target).await?;
    }
    Ok(())
}

/// Test teardown: take each link's records away. A tag loses its entries
/// outright rather than gaining a tombstone, since the tombstone is the delete
/// path's write and a fixture copying it would be a second definition of its
/// format. Every other kind lives as a reference key alone, which only the
/// collector removes.
pub async fn drop_links(
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    links: &[LinkKind],
) -> Result<(), Error> {
    let store = metadata_store.object_store();
    for link in links {
        match link {
            LinkKind::Tag(tag) => store.delete_prefix(&namespace.tag_entry_dir(tag)).await?,
            LinkKind::Digest(digest) => {
                store
                    .delete(&namespace.revision_record_path(digest))
                    .await?;
            }
            LinkKind::Referrer { subject, referrer } => {
                store
                    .delete(&namespace.referrer_record_path(subject, referrer))
                    .await?;
            }
            _ => {}
        }
    }
    Ok(())
}

pub async fn create_link(m: &MetadataStore, namespace: &str, link: &LinkKind, digest: &Digest) {
    let namespace = Namespace::try_new(namespace).unwrap();
    seed_links(m, &namespace, &[(link.clone(), digest.clone())])
        .await
        .unwrap();
}

/// Seed `content` through the blob store, the one production reads bodies from.
/// Seeding through the metadata store's object store instead only resolves when
/// both share a root, which hides a split-backend bug.
pub async fn put_blob_direct(blob_store: &BlobStore, content: &[u8]) -> Digest {
    let digest = Digest::sha256_of_bytes(content);
    blob_store
        .put_blob(&digest, Bytes::copy_from_slice(content))
        .await
        .unwrap();
    digest
}

/// A downstream of the `nginx` repository with the defaults: event+reconcile
/// mode, a match-all filter, no prune and a verbatim namespace mapping.
pub fn test_downstream(
    name: String,
    registry_client: Arc<RegistryClient>,
) -> ReplicationDownstream {
    ReplicationDownstream {
        name,
        registry_client,
        mode: ReplicationMode::default(),
        namespace_filter: Vec::new(),
        max_concurrent_pushes: NonZeroUsize::new(4).unwrap(),
        prune: false,
        local_namespace: Namespace::try_new("nginx").unwrap(),
        target_namespace: None,
    }
}

/// Fetch a blob the way `handle_get_blob` does for an explicit `repository`,
/// minus the resolver, the redirect and the event.
pub async fn get_blob(
    registry: &Registry,
    repository: &Repository,
    accepted_types: &[MediaRange],
    namespace: &Namespace,
    digest: &Digest,
    range: Option<RequestRange>,
) -> Result<Response<ResponseBody>, Error> {
    let access = if repository.is_pull_through() {
        Access::Granted
    } else {
        Access::Referenced
    };
    let hold = readable(&registry.metadata_store, namespace, digest, access).await?;
    let request = GetBlobRequest {
        namespace: namespace.clone(),
        digest: digest.clone(),
        accepted_types: accepted_types.to_vec(),
        range,
    };
    let served = if repository.is_pull_through() {
        registry
            .get_cached_blob(repository, &request, hold, /* allow_redirect= */ false)
            .await?
    } else if let Some(hold) = hold {
        registry
            .serve_local_blob(&request, hold, /* allow_redirect= */ false)
            .await?
    } else {
        return Err(Error::BlobUnknown);
    };
    Ok(served
        .into_response(registry.blob_stream_frame_size())
        .expect("a served blob renders"))
}

/// Fetch a manifest the way `handle_get_manifest` does for an explicit
/// `repository`, minus the resolver, the redirect and the event.
pub async fn get_manifest(
    registry: &Registry,
    repository: Option<&Repository>,
    accepted_types: &[MediaRange],
    namespace: &Namespace,
    reference: Reference,
    is_tag_immutable: bool,
    client: &EventActor,
) -> Result<ManifestGet, Error> {
    let request = GetManifestRequest {
        namespace: namespace.clone(),
        reference,
        accepted_types: accepted_types.to_vec(),
    };
    match repository.filter(|repository| repository.is_pull_through()) {
        Some(upstream) => {
            registry
                .get_cached_manifest(
                    upstream,
                    &request,
                    is_tag_immutable,
                    /* may_redirect= */ false,
                    client,
                )
                .await
        }
        None => registry
            .get_local_manifest(
                namespace,
                &request.reference,
                /* may_redirect= */ false,
                client,
            )
            .await
            .map_err(|error| hosted_manifest_error(namespace, &request.reference, error)),
    }
}

/// Store a manifest the way a push does, minus the events, replication and
/// immutability check.
pub async fn put_manifest_direct(
    registry: &Registry,
    namespace: &Namespace,
    reference: &Reference,
    content_type: Option<&MediaType>,
    body: &[u8],
) -> Result<ManifestWritten, Error> {
    registry
        .store_manifest(
            StoreManifest {
                namespace,
                reference,
                content_type,
                created_tags: &[],
                reference_policy: ReferencePolicy::Strict,
                created_at: None,
                repository: None,
                actor: None,
            },
            body,
        )
        .await
}

pub async fn create_test_blob(
    registry: &Registry,
    namespace: &Namespace,
    content: &[u8],
) -> (Digest, Repository) {
    let digest = put_blob_direct(&registry.blob_store, content).await;

    seed_links(
        &registry.metadata_store,
        namespace,
        &[
            (
                LinkKind::Tag(Tag::try_new("latest").unwrap()),
                digest.clone(),
            ),
            (LinkKind::ReferencedBy(digest.clone()), digest.clone()),
        ],
    )
    .await
    .unwrap();

    let repository = repository_with_replication("test-repo", Vec::new());

    (digest, repository)
}

#[async_trait(?Send)]
pub trait RegistryTestCase {
    fn name(&self) -> &'static str;
    fn registry(&self) -> &Registry;
    fn blob_store(&self) -> Arc<BlobStore>;
    fn metadata_store(&self) -> Arc<MetadataStore>;
    async fn cleanup(&self) {}
}

pub struct FSRegistryTestCase {
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    registry: Arc<Registry>,
    temp_dir: TempDir,
}

impl FSRegistryTestCase {
    /// Blob and metadata stores over separate roots, the split-backend topology
    /// a deployment can configure, so a read from the wrong store finds
    /// nothing.
    pub fn new() -> Self {
        let temp_dir = TempDir::new().expect("Failed to create temp dir for split backends");
        let blob_path = temp_dir.path().join("blob");
        let meta_path = temp_dir.path().join("meta");

        let config = BlobStoreConfig::FS(FsBackendConfig {
            root_dir: blob_path,
            sync_to_disk: false,
        });
        let blob_store = Arc::new(config.build_backend().expect("fs blob backend"));

        let meta_storage: Arc<dyn ObjectStore> = Arc::new(StorageFsBackend::new(&meta_path, false));
        let metadata_store = metadata_store_over(meta_storage);
        let registry = create_test_registry(blob_store.clone(), metadata_store.clone());

        Self {
            blob_store,
            metadata_store,
            registry,
            temp_dir,
        }
    }

    /// A registry whose `test-repo` freezes every tag but `latest`, for the
    /// immutable-tag write path.
    pub fn with_immutable_tags() -> Self {
        let case = Self::new();
        let mut repository = repository_with_replication("test-repo", Vec::new());
        repository.immutable_tags = true;
        repository.immutable_tags_exclusions =
            vec![RegexPattern::compile("^latest$").expect("test pattern")];

        Self {
            registry: Registry::new(
                case.blob_store.clone(),
                case.metadata_store.clone(),
                single_repo_resolver("test-repo", repository),
                RegistryConfig::new(test_job_store(&case.metadata_store)),
            ),
            ..case
        }
    }

    /// The same case over a store of that `layout`.
    pub async fn in_layout(self, layout: BlobLayout) -> Self {
        if layout == BlobLayout::InPlace {
            switch_to_in_place_blobs(&self.metadata_store).await;
        }
        self
    }

    pub fn blob_root(&self) -> PathBuf {
        self.temp_dir.path().join("blob")
    }

    pub fn metadata_root(&self) -> PathBuf {
        self.temp_dir.path().join("meta")
    }
}

#[async_trait(?Send)]
impl RegistryTestCase for FSRegistryTestCase {
    fn name(&self) -> &'static str {
        "fs"
    }

    fn registry(&self) -> &Registry {
        &self.registry
    }

    fn blob_store(&self) -> Arc<BlobStore> {
        self.blob_store.clone()
    }

    fn metadata_store(&self) -> Arc<MetadataStore> {
        self.metadata_store.clone()
    }
}

pub struct S3RegistryTestCase {
    key_prefix: String,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    registry: Arc<Registry>,
}

impl S3RegistryTestCase {
    pub fn new() -> Self {
        // Separate prefixes, so a read from the wrong store finds nothing.
        let key_prefix = format!("test-{}", Uuid::new_v4());
        let blob_connection = s3_test_connection(format!("{key_prefix}/blob"));
        let meta_connection = s3_test_connection(format!("{key_prefix}/meta"));

        let s3_config = S3BackendConfig {
            connection: blob_connection,
            transport: TransportFields {
                multipart_copy_threshold: ByteSize::mib(5),
                multipart_copy_chunk_size: ByteSize::mib(5),
                multipart_part_size: ByteSize::mib(5),
                ..TransportFields::default()
            },
        };
        let blob_store = Arc::new(
            BlobStoreConfig::S3(Box::new(s3_config))
                .build_backend()
                .expect("s3 blob backend"),
        );

        let meta_http = Arc::new(
            S3HttpBackend::try_new(&meta_connection.to_client_config()).expect("s3 http client"),
        );
        let meta_object_store: Arc<dyn ObjectStore> =
            Arc::new(StorageS3Backend::builder(meta_http).build());
        let metadata_store = metadata_store_over(meta_object_store);

        let registry = create_test_registry(blob_store.clone(), metadata_store.clone());

        Self {
            key_prefix,
            blob_store,
            metadata_store,
            registry,
        }
    }
}

#[async_trait(?Send)]
impl RegistryTestCase for S3RegistryTestCase {
    fn name(&self) -> &'static str {
        "s3"
    }

    fn registry(&self) -> &Registry {
        &self.registry
    }

    fn blob_store(&self) -> Arc<BlobStore> {
        self.blob_store.clone()
    }

    fn metadata_store(&self) -> Arc<MetadataStore> {
        self.metadata_store.clone()
    }

    /// Both stores are rooted under the case's prefix, so only a bucket-level
    /// store can delete it whole.
    async fn cleanup(&self) {
        let http = Arc::new(
            S3HttpBackend::try_new(&s3_test_connection(String::new()).to_client_config())
                .expect("s3 http client"),
        );
        let bucket = StorageS3Backend::builder(http).build();
        if let Err(e) = bucket.delete_prefix(&self.key_prefix).await {
            println!("Warning: Failed to clean up S3RegistryTestCase data: {e:?}");
        }
    }
}

/// A `RegistryClient` pointed at `uri` with a fresh in-memory cache; callers
/// pass a placeholder URI when the client is never dialed.
pub fn downstream_client(uri: &str) -> Arc<RegistryClient> {
    let backend = CacheConfig::Memory.to_backend().unwrap();
    Arc::new(RegistryClient::new(
        uri.to_string(),
        Client::new(),
        None,
        backend,
        DEFAULT_MAX_MANIFEST_SIZE_BYTES,
    ))
}

/// A test `Repository` named `name` carrying `replication` downstreams. The
/// sole `Repository` test literal lives here, so a new struct field is edited
/// in one place.
pub fn repository_with_replication(
    name: &str,
    replication: Vec<ReplicationDownstream>,
) -> Repository {
    Repository {
        name: Namespace::try_new(name).unwrap(),
        namespace: None,
        upstreams: Vec::new(),
        replication,
        retention_policy: RetentionPolicy::new(Vec::new()),
        immutable_tags: false,
        immutable_tags_exclusions: Vec::new(),
        scan: None,
        index: None,
    }
}

/// A `Repository` carrying exactly one match-all event+reconcile downstream
/// named "eu-region", backed by `client`.
pub fn repository_with_downstream(name: &str, client: Arc<RegistryClient>) -> Repository {
    repository_with_replication(name, vec![test_downstream("eu-region".to_string(), client)])
}

/// Decode the payload of the sole pending replication job, panicking unless
/// exactly one is pending.
pub async fn sole_pending_payload(job_store: &JobStore) -> ReplicationJob {
    let keys = job_store
        .list_pending(Queue::Replication, 16)
        .await
        .unwrap();
    assert_eq!(keys.len(), 1, "pending replication jobs: {keys:?}");
    let envelope = job_store
        .read_pending(Queue::Replication, &keys[0])
        .await
        .unwrap();
    assert_eq!(envelope.queue, Queue::Replication);
    serde_json::from_value(envelope.payload).expect("decode ReplicationJob")
}

/// A scan report as angos attaches it to `subject`, created at `created`
/// (RFC 3339), and its referrer descriptor as the push path records it.
pub fn angos_report(subject: &Digest, created: &str) -> (Vec<u8>, Descriptor) {
    let body = format!(
        r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"application/sarif+json","config":{{"mediaType":"application/vnd.oci.empty.v1+json","digest":"sha256:0000000000000000000000000000000000000000000000000000000000000000","size":2}},"layers":[],"subject":{{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"{subject}","size":0}},"annotations":{{"io.angos.scan.critical":"0","org.opencontainers.image.created":"{created}"}}}}"#
    )
    .into_bytes();
    let digest = Digest::sha256_of_bytes(&body);
    let descriptor = Manifest::from_slice(&body)
        .unwrap()
        .take_descriptor(digest, body.len() as u64);
    (body, descriptor)
}

/// Push a config blob, a layer blob and a manifest naming both to `namespace`
/// as `v1`, returning the (manifest, config, layer) digests.
pub async fn seed_manifest(
    blob_store: &Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    namespace: &Namespace,
) -> (Digest, Digest, Digest) {
    let registry = create_test_registry(blob_store.clone(), metadata_store.clone());
    let config_bytes = br#"{"config":true}"#.to_vec();
    let layer_bytes = b"layer-bytes".to_vec();

    let config_digest = upload_blob(&registry, namespace, &config_bytes).await;
    let layer_digest = upload_blob(&registry, namespace, &layer_bytes).await;

    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config_digest.to_string(),
            "size": config_bytes.len(),
        },
        "layers": [{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": layer_digest.to_string(),
            "size": layer_bytes.len(),
        }],
    });
    let tag = Reference::Tag(Tag::try_new("v1").unwrap());
    let body = manifest.to_string();
    let pushed = put_manifest_direct(&registry, namespace, &tag, None, body.as_bytes()).await;
    (pushed.unwrap().digest, config_digest, layer_digest)
}

/// The value of `name` on a served response, panicking when absent: a test
/// asserting on a header has already decided the response must carry it.
pub fn response_header<'a>(
    response: &'a Response<ResponseBody>,
    name: &HeaderName,
) -> &'a HeaderValue {
    response
        .headers()
        .get(name)
        .unwrap_or_else(|| panic!("response must carry the {name} header"))
}

/// The `Docker-Content-Digest` a response served.
pub fn response_digest(response: &Response<ResponseBody>) -> Digest {
    response_header(response, &DOCKER_CONTENT_DIGEST)
        .to_str()
        .expect("a digest is printable ASCII")
        .parse()
        .expect("the served digest must parse")
}

/// The `Docker-Upload-UUID` an upload session response served.
pub fn response_session_id(response: &Response<ResponseBody>) -> UploadSessionId {
    UploadSessionId::try_new(
        response_header(response, &DOCKER_UPLOAD_UUID)
            .to_str()
            .expect("a session id is printable ASCII"),
    )
    .expect("the served session id must parse")
}

pub async fn response_body(response: Response<ResponseBody>) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("the body must read")
        .to_bytes()
        .to_vec()
}

/// The JSON body a listing response served.
pub async fn response_json(response: Response<ResponseBody>) -> Value {
    serde_json::from_slice(&response_body(response).await).expect("the body must be JSON")
}
