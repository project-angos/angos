use std::collections::HashMap;
use std::fmt::{self, Formatter};
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};

use tokio::sync::{Mutex, Semaphore};
use tracing::{instrument, warn};

pub mod admin;
mod angos_extension;
pub mod blob;
pub mod blob_ownership;
pub mod blob_store;
pub mod collector;
pub mod content_discovery;
mod error;
#[cfg(test)]
mod event_emission_tests;
pub mod holding;
#[cfg(test)]
mod in_place_tests;
#[cfg(test)]
mod interrupted_upload_tests;
pub mod keys;
pub mod layers;
pub mod manifest;
pub mod metadata_store;
pub mod pagination;
pub mod push;
pub mod repository;
pub mod repository_resolver;
pub mod s3_connection;
#[cfg(test)]
pub mod test_utils;
pub mod upload;

use angos_oci::{Digest, Namespace, Reference, Tag};
use angos_oci_service::ApiVersion;

use crate::configuration::RegexPattern;
use crate::configuration::global::{NamespaceCounts, RedirectConfig};
use crate::event_webhook::dispatcher::EventDispatcher;
use crate::event_webhook::event::Event;
use crate::jobs::Queue;
use crate::jobs::store::{Error as JobError, JobEnvelope, JobStore};
use crate::metrics_provider::metrics_provider;
use crate::registry::admin::ManifestAnalysis;
use crate::registry::blob_store::BlobStore;
use crate::registry::collector::Collector;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;
pub use error::Error;
pub use repository::Repository;

pub struct RegistryConfig {
    pub update_pull_time: bool,
    pub redirect: RedirectConfig,
    pub global_immutable_tags: bool,
    pub global_immutable_tags_exclusions: Vec<RegexPattern>,
    pub max_manifest_size_bytes: usize,
    pub max_blob_size_bytes: u64,
    /// Read buffer each frame of a streamed blob response is filled from.
    pub blob_stream_frame_size: usize,
    /// When `true`, a push is rejected with `MANIFEST_BLOB_UNKNOWN` if any
    /// referenced blob or child manifest is not owned by the target namespace;
    /// when `false` the unowned references are left dangling rather than
    /// granted, so a namespace never gains read access to content it did not
    /// push. `subject` references and pull-through cache-fill writes are exempt
    /// either way.
    pub validate_manifest_references: bool,
    /// Concurrent reads an admin listing, or a scan job finding an image's
    /// reports, keeps in flight.
    pub listing_read_concurrency: NonZeroUsize,
    /// Manifests whose analysis the revision listing keeps in memory.
    pub revision_cache_entries: NonZeroUsize,
    /// Whether the namespace listing counts each namespace's content.
    pub namespace_counts: NamespaceCounts,
    /// The queue every cache-fill and replication job is enqueued to. Who
    /// drains it is the caller's business: the registry only enqueues, and
    /// starts nothing of its own.
    pub job_queue: Arc<JobStore>,
    /// Webhook dispatcher operations deliver their events through; `None`
    /// disables delivery entirely.
    pub event_dispatcher: Option<Arc<EventDispatcher>>,
}

impl RegistryConfig {
    /// The defaults, around the one field that has none: a registry always
    /// needs a queue to enqueue into.
    pub fn new(job_queue: Arc<JobStore>) -> Self {
        Self {
            update_pull_time: false,
            redirect: RedirectConfig::default(),
            global_immutable_tags: false,
            global_immutable_tags_exclusions: Vec::new(),
            max_manifest_size_bytes: manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES,
            max_blob_size_bytes: upload::DEFAULT_MAX_BLOB_SIZE_BYTES,
            blob_stream_frame_size: blob::DEFAULT_BLOB_STREAM_FRAME_SIZE_BYTES,
            // Strict here so registries built from these defaults keep
            // validating; the server opts into the permissive production
            // default via `[global]`.
            validate_manifest_references: true,
            listing_read_concurrency: pagination::LISTING_READ_CONCURRENCY,
            revision_cache_entries: admin::DEFAULT_REVISION_CACHE_ENTRIES,
            namespace_counts: NamespaceCounts::Counted,
            job_queue,
            event_dispatcher: None,
        }
    }
}

/// One lock per manifest a pull-through miss or refresh is fetching.
type ManifestFetches = Mutex<HashMap<(Namespace, Reference), Weak<Mutex<()>>>>;

pub struct Registry {
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    resolver: Arc<RepositoryResolver>,
    config: RegistryConfig,
    /// What gives and takes back the grants of the in-place layout. Requests
    /// queue its steps, whoever runs them.
    collector: Collector,
    /// The revision listing's manifest analyses, keyed by digest.
    manifest_analyses: Mutex<HashMap<Digest, Arc<ManifestAnalysis>>>,
    /// Where a flood of gzipped-layer reads queues instead of taking every
    /// blocking thread.
    decodes: Arc<Semaphore>,
    manifest_fetches: ManifestFetches,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registry").finish()
    }
}

/// The OCI API version this registry speaks, served on `/v2/`, branded with
/// `X-Powered-By: Angos`.
#[must_use]
pub fn api_version() -> ApiVersion {
    ApiVersion {
        powered_by: Some("Angos".to_string()),
    }
}

impl Registry {
    /// Whether `reference` names something that may not be overwritten; a
    /// digest is content-addressed, so it is never immutable in this sense.
    pub fn is_reference_immutable(
        &self,
        repository: Option<&Repository>,
        reference: &Reference,
    ) -> bool {
        match reference {
            Reference::Tag(tag) => self.is_tag_immutable(repository, tag),
            Reference::Digest(_) => false,
        }
    }

    /// A repository's own `immutable_tags` opts in on top of the global flag,
    /// and its own exclusions replace the global ones when it declares any.
    pub fn is_tag_immutable(&self, repository: Option<&Repository>, tag: &Tag) -> bool {
        let immutable =
            self.config.global_immutable_tags || repository.is_some_and(|repo| repo.immutable_tags);
        if !immutable {
            return false;
        }

        let exclusions = match repository {
            Some(repo) if !repo.immutable_tags_exclusions.is_empty() => {
                &repo.immutable_tags_exclusions
            }
            _ => &self.config.global_immutable_tags_exclusions,
        };

        !exclusions
            .iter()
            .any(|pattern| pattern.is_match(tag.as_ref()))
    }

    /// The read-buffer size each frame of a streamed blob body is filled from,
    /// which the transport passes when rendering a [`BlobGet`](angos_oci_service::BlobGet).
    #[must_use]
    pub fn blob_stream_frame_size(&self) -> usize {
        self.config.blob_stream_frame_size
    }

    #[must_use]
    pub fn listing_read_concurrency(&self) -> NonZeroUsize {
        self.config.listing_read_concurrency
    }

    #[instrument(skip(blob_store, metadata_store, resolver, config))]
    pub fn new(
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        resolver: Arc<RepositoryResolver>,
        config: RegistryConfig,
    ) -> Arc<Self> {
        let collector = Collector::new(
            blob_store.clone(),
            metadata_store.clone(),
            config.job_queue.clone(),
        );
        Arc::new(Self {
            blob_store,
            metadata_store,
            resolver,
            config,
            collector,
            manifest_analyses: Mutex::new(HashMap::new()),
            decodes: Arc::new(Semaphore::new(layers::CONCURRENT_DECODES)),
            manifest_fetches: Mutex::default(),
        })
    }

    /// The configured webhook dispatcher, shared so externally built handlers
    /// emit through the same instance [`Registry::shutdown`] drains.
    pub fn event_dispatcher(&self) -> Option<Arc<EventDispatcher>> {
        self.config.event_dispatcher.clone()
    }

    /// Delivers the events in order and stops at the first that fails, since
    /// that failure fails the action. Operations call this before performing
    /// the action, so a performed action can never go unnotified
    /// (at-least-once) at the cost of a false-positive notification when the
    /// action then fails.
    pub async fn dispatch_events(&self, events: &[Event]) -> Result<(), Error> {
        let Some(dispatcher) = &self.config.event_dispatcher else {
            return Ok(());
        };
        for event in events {
            dispatcher
                .dispatch(event)
                .await
                .map_err(|error| Error::EventDelivery(error.to_string()))?;
        }
        Ok(())
    }

    /// Drains in-flight async webhook deliveries to completion.
    pub async fn shutdown(&self) {
        if let Some(dispatcher) = &self.config.event_dispatcher {
            dispatcher.shutdown().await;
        }
    }

    /// Probes the metadata backend.
    pub async fn check_ready(&self) -> Result<(), Error> {
        self.metadata_store.check_ready().await
    }

    /// The repository mirroring the registry namespace a proxying client names
    /// in `?ns=`, or `None` when no repository claims it.
    pub fn repository_for_ns(&self, ns: &str) -> Option<&Repository> {
        self.resolver.resolve_ns(ns)
    }

    #[instrument]
    pub fn repository_for_namespace(&self, namespace: &Namespace) -> Option<&Repository> {
        self.resolver.resolve(namespace)
    }

    /// Fire-and-forget enqueue of the follow-up work a write dispatches: a
    /// failure to build or enqueue `envelope` is logged and counted on
    /// `queue`, never the client's problem.
    async fn enqueue_best_effort(
        &self,
        queue: Queue,
        envelope: Result<JobEnvelope, JobError>,
        what: &str,
    ) {
        let outcome = match envelope {
            Ok(envelope) => self.config.job_queue.enqueue(envelope).await,
            Err(error) => Err(error),
        };
        if let Err(error) = outcome {
            warn!("Failed to enqueue {what}: {error}");
            metrics_provider()
                .job_queue_enqueue_failures_total
                .with_label_values(&[queue.as_str()])
                .inc();
        }
    }
}

/// Publishes every outcome series of the pull-through `repository` at zero, so
/// the first pull after a start or a reload is a step Prometheus can rate.
pub fn prime_pull_through(repository: &str) {
    for (kind, outcome) in [
        ("manifest", "hit"),
        ("manifest", "miss"),
        ("manifest", "refresh"),
        ("manifest", "stale"),
        ("blob", "hit"),
        ("blob", "miss"),
    ] {
        metrics_provider()
            .pull_through_total
            .with_label_values(&[repository, kind, outcome]);
    }
}

/// Records one cache outcome for the pull-through `repository` serving the
/// pull.
pub fn record_pull_through(repository: &str, kind: &str, outcome: &str) {
    metrics_provider()
        .pull_through_total
        .with_label_values(&[repository, kind, outcome])
        .inc();
}

/// The event `repository` field for an already-resolved repository, empty when
/// no `[repository]` entry matched.
pub fn repository_name(repository: Option<&Repository>) -> String {
    repository.map_or_else(String::new, |repository| repository.name.to_string())
}

#[cfg(test)]
mod immutable_tag_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use tempfile::TempDir;

    use angos_oci::{Digest, Namespace, Reference, Tag};
    use angos_storage::ObjectStore;
    use angos_storage::fs::{Backend as StorageFsBackend, Durability};

    use crate::configuration::RegexPattern;
    use crate::registry::blob_store::BlobStore;
    use crate::registry::repository::Repository;
    use crate::registry::repository_resolver::RepositoryResolver;
    use crate::registry::test_utils::{
        metadata_store_over, repository_with_replication, test_job_store,
    };
    use crate::registry::{Registry, RegistryConfig};

    /// A registry whose sole `myrepo/*` repository carries the immutability
    /// settings under test, over the global ones.
    fn registry_with(
        global_immutable_tags: bool,
        global_exclusions: &[&str],
        repository_immutable_tags: bool,
        repository_exclusions: &[&str],
    ) -> (Arc<Registry>, TempDir) {
        let mut repository = repository_with_replication("myrepo", Vec::new());
        repository.immutable_tags = repository_immutable_tags;
        repository.immutable_tags_exclusions = patterns(repository_exclusions);

        let mut repositories = HashMap::new();
        repositories.insert("myrepo".to_string(), repository);

        let dir = TempDir::new().expect("temp dir");
        let object: Arc<dyn ObjectStore> =
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        let metadata_store = metadata_store_over(object.clone());
        let registry = Registry::new(
            Arc::new(BlobStore::new(object, None)),
            metadata_store.clone(),
            Arc::new(RepositoryResolver::try_new(Arc::new(repositories)).expect("test resolver")),
            RegistryConfig {
                global_immutable_tags,
                global_immutable_tags_exclusions: patterns(global_exclusions),
                ..RegistryConfig::new(test_job_store(&metadata_store))
            },
        );
        (registry, dir)
    }

    fn patterns(sources: &[&str]) -> Vec<RegexPattern> {
        sources
            .iter()
            .map(|source| RegexPattern::compile(source).expect("test pattern must compile"))
            .collect()
    }

    fn repository_of(registry: &Registry) -> Option<&Repository> {
        registry.repository_for_namespace(&Namespace::try_new("myrepo/app").unwrap())
    }

    fn tag(name: &str) -> Tag {
        Tag::try_new(name).unwrap()
    }

    #[tokio::test]
    async fn the_global_flag_freezes_every_tag() {
        let (registry, _dir) = registry_with(true, &[], false, &[]);

        assert!(registry.is_tag_immutable(repository_of(&registry), &tag("v1.0.0")));
    }

    #[tokio::test]
    async fn global_exclusions_stay_mutable() {
        let (registry, _dir) = registry_with(true, &["^latest$", "^dev-.*"], false, &[]);

        assert!(!registry.is_tag_immutable(repository_of(&registry), &tag("latest")));
        assert!(!registry.is_tag_immutable(repository_of(&registry), &tag("dev-branch")));
        assert!(registry.is_tag_immutable(repository_of(&registry), &tag("v1.0.0")));
    }

    #[tokio::test]
    async fn a_repository_can_freeze_its_own_tags() {
        let (registry, _dir) = registry_with(false, &[], true, &[]);

        assert!(registry.is_tag_immutable(repository_of(&registry), &tag("v1.0.0")));
    }

    /// A repository declaring exclusions replaces the global list rather than
    /// adding to it, so `latest` is frozen here despite the global exclusion.
    #[tokio::test]
    async fn repository_exclusions_replace_the_global_ones() {
        let (registry, _dir) = registry_with(true, &["^latest$"], true, &["^test-.*"]);

        assert!(!registry.is_tag_immutable(repository_of(&registry), &tag("test-123")));
        assert!(registry.is_tag_immutable(repository_of(&registry), &tag("latest")));
    }

    #[tokio::test]
    async fn a_digest_reference_is_never_immutable() {
        let (registry, _dir) = registry_with(true, &[], true, &[]);
        let digest: Digest =
            "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                .parse()
                .unwrap();

        assert!(
            !registry.is_reference_immutable(repository_of(&registry), &Reference::Digest(digest))
        );
        assert!(
            registry
                .is_reference_immutable(repository_of(&registry), &Reference::Tag(tag("v1.0.0")))
        );
    }
}

#[cfg(test)]
mod api_version_tests {
    use http::header::HeaderName;

    use angos_oci::header::DOCKER_DISTRIBUTION_API_VERSION;

    use crate::registry::api_version;
    use crate::registry::test_utils::response_header;

    #[test]
    fn api_version_announces_the_v2_protocol() {
        let response = api_version().into_response().unwrap();

        assert_eq!(
            *response_header(&response, &DOCKER_DISTRIBUTION_API_VERSION),
            "registry/2.0"
        );
        let powered_by = HeaderName::from_static("x-powered-by");
        assert_eq!(*response_header(&response, &powered_by), "Angos");
    }
}
