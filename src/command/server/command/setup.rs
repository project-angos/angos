use std::iter::repeat_n;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{info, warn};

use angos_cache::Cache;

use crate::cache_fill::CacheFillJobHandler;
use crate::command::bootstrap::{self, StoreContext};
use crate::command::server::command::upkeep::Upkeep;
use crate::command::server::error::Error;
use crate::configuration::{Configuration, GlobalConfig, RegistryStorageConfig};
use crate::event_webhook::dispatcher::EventDispatcher;
use crate::jobs::Queue;
use crate::jobs::runner::claim_loop;
use crate::jobs::store::{
    ClaimMode, JobHandler, JobStore, QueueDepthRefresh, ensure_claim_support,
};
use crate::layer::handler::IndexLayerJobHandler;
use crate::registry::blob_store::{BlobStore, BlobStoreConfig};
use crate::registry::collector::Collector;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::metadata_store::layout::LayoutAccess;
use crate::registry::repository_resolver::RepositoryResolver;
use crate::registry::{Registry, RegistryConfig};
use crate::replication::ReplicationJobHandler;
use crate::scan::handler::ScanJobHandler;

/// A built registry and what the server owns around it: the handle its
/// queue-depth gauges refresh from when `[global.job_queue]` is configured,
/// and otherwise the pools of claim loops draining the in-process queue.
pub struct BuiltRegistry {
    pub registry: Arc<Registry>,
    pub depth_refresh: Option<QueueDepthRefresh>,
    pub claim_pools: Vec<ClaimPool>,
    pub upkeep: Upkeep,
}

/// The claim loops one queue gets, built apart from spawning them so a reload
/// refused after the build never starts them.
pub struct ClaimPool {
    job_store: Arc<JobStore>,
    handler: Arc<dyn JobHandler>,
    queue: Queue,
    count: NonZeroUsize,
}

/// The claim loops draining the server's own job queue, and the upkeep of its
/// store. Dropping them stops their claiming, so a displaced generation
/// finishes only what it holds.
#[derive(Default)]
pub struct InProcessLoops {
    shutdown: CancellationToken,
    tracker: TaskTracker,
}

impl InProcessLoops {
    pub fn spawn(pools: Vec<ClaimPool>, upkeep: Upkeep) -> Self {
        let loops = Self::default();
        loops.tracker.spawn(upkeep.run(loops.shutdown.clone()));
        for pool in pools {
            for handler in repeat_n(pool.handler, pool.count.get()) {
                loops.tracker.spawn(claim_loop(
                    pool.job_store.clone(),
                    handler,
                    pool.queue,
                    loops.shutdown.clone(),
                ));
            }
        }
        loops
    }

    /// Stop claiming and wait up to `grace` for the jobs in flight, which
    /// cancellation lets run to completion rather than interrupting.
    pub async fn shutdown_with_timeout(&self, grace: Duration) {
        self.shutdown.cancel();
        self.tracker.close();
        if timeout(grace, self.tracker.wait()).await.is_err() {
            warn!("In-process job loops did not drain within shutdown grace period");
        }
    }
}

impl Drop for InProcessLoops {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// The claim pools draining `job_store`. Replication drains only when a
/// downstream is configured: an always-empty queue would just storm the object
/// store with `LIST`s.
fn in_process_pools(
    job_store: &Arc<JobStore>,
    resolver: &Arc<RepositoryResolver>,
    blob_store: &Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    event_dispatcher: Option<Arc<EventDispatcher>>,
    global: &GlobalConfig,
) -> Vec<ClaimPool> {
    let pool = |handler: Arc<dyn JobHandler>, queue, count| ClaimPool {
        job_store: job_store.clone(),
        handler,
        queue,
        count,
    };

    let mut pools = vec![
        // Any image may be indexed on demand, so the queue always drains.
        pool(
            Arc::new(IndexLayerJobHandler::new(
                blob_store.clone(),
                metadata_store.clone(),
                global.index_limits(),
            )),
            Queue::Index,
            global.max_concurrent_index_jobs,
        ),
        pool(
            Arc::new(CacheFillJobHandler::new(
                resolver.clone(),
                Collector::new(
                    blob_store.clone(),
                    metadata_store.clone(),
                    job_store.clone(),
                ),
                event_dispatcher,
                global.max_blob_size.as_u64(),
            )),
            Queue::Cache,
            global.max_concurrent_cache_jobs,
        ),
    ];

    let any_downstream = resolver
        .values()
        .any(|repository| !repository.replication.is_empty());
    if any_downstream {
        // Mesh cycles terminate: only state-changing writes dispatch, and
        // receiver-side no-op suppression stops any remaining replays.
        pools.push(pool(
            Arc::new(ReplicationJobHandler::new(
                resolver.clone(),
                blob_store.clone(),
                metadata_store.clone(),
                global.replication_jobs_per_downstream(),
            )),
            Queue::Replication,
            global.max_concurrent_replication_jobs,
        ));
    }

    pools
}

/// Build the runtime `Registry` and the job queue it enqueues into. With
/// `[global.job_queue]` that queue is durable and draining it stays
/// `angos worker`'s job; without it the server drains an in-process queue
/// through loops it owns.
pub async fn build_registry(
    config: &Configuration,
    auth_cache: &Arc<Cache>,
) -> Result<BuiltRegistry, Error> {
    if matches!(config.registry_storage, RegistryStorageConfig::Inherit)
        && matches!(config.blob_store, BlobStoreConfig::S3(_))
    {
        info!("Auto-configuring S3 metadata-store from blob-store");
    }
    let StoreContext {
        blob_store: blob_backend,
        metadata_store,
        repositories,
    } = bootstrap::build_context(config, auth_cache, LayoutAccess::Keep).await?;

    let event_dispatcher = EventDispatcher::from_config(config)?;

    // With [global.job_queue] the jobs survive a restart and `angos worker`
    // drains them; without it the queue lives beside the metadata store and
    // the server drains it through the pools built here.
    let (job_store, depth_refresh, mut claim_pools) =
        if let Some(jq_config) = &config.global.job_queue {
            let claim_mode = ensure_claim_support(&metadata_store).await?;
            let job_store = Arc::new(JobStore::with_retry_policy(
                &metadata_store,
                "server",
                claim_mode,
                jq_config,
            ));
            let refresh = QueueDepthRefresh::new(job_store.clone(), jq_config);
            (job_store, Some(refresh), Vec::new())
        } else {
            // Atomic mode: in-process draining runs no startup probe to pick one.
            let job_store = Arc::new(JobStore::new(
                &metadata_store,
                "in-process",
                ClaimMode::Atomic,
            ));
            let pools = in_process_pools(
                &job_store,
                &repositories,
                &blob_backend,
                &metadata_store,
                event_dispatcher.clone(),
                &config.global,
            );
            (job_store, None, pools)
        };

    let upkeep = Upkeep {
        collector: Arc::new(Collector::new(
            blob_backend.clone(),
            metadata_store.clone(),
            job_store.clone(),
        )),
        depth_refresh: QueueDepthRefresh::new(
            job_store.clone(),
            &config.global.job_queue.clone().unwrap_or_default(),
        ),
    };

    let registry_config = RegistryConfig {
        update_pull_time: config.global.update_pull_time,
        redirect: config.global.redirect,
        max_manifest_size_bytes: config.global.max_manifest_size_bytes(),
        max_blob_size_bytes: config.global.max_blob_size.as_u64(),
        blob_stream_frame_size: config.global.blob_stream_frame_size_bytes(),
        validate_manifest_references: !config.global.allow_missing_manifest_references,
        global_immutable_tags: config.global.immutable_tags,
        global_immutable_tags_exclusions: config.global.immutable_tags_exclusions.clone(),
        listing_read_concurrency: config.global.listing_read_concurrency,
        revision_cache_entries: config.global.revision_cache_entries,
        namespace_counts: config.global.namespace_counts,
        event_dispatcher,
        ..RegistryConfig::new(job_store.clone())
    };
    let registry = Registry::new(
        blob_backend.clone(),
        metadata_store.clone(),
        repositories,
        registry_config,
    );
    // The scan handler pushes reports through the registry, so its pool can
    // only be built once the registry exists.
    if let Some(scan) = &config.global.scan
        && config.global.job_queue.is_none()
    {
        claim_pools.push(ClaimPool {
            job_store,
            handler: Arc::new(ScanJobHandler::try_new(
                registry.clone(),
                blob_backend,
                metadata_store,
                scan,
            )?),
            queue: Queue::Scan,
            count: config.global.max_concurrent_scan_jobs,
        });
    }

    Ok(BuiltRegistry {
        registry,
        depth_refresh,
        claim_pools,
        upkeep,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio::time::{sleep, timeout};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_oci::header::DOCKER_CONTENT_DIGEST;
    use angos_oci::{Namespace, Tag};
    use angos_oci_client::RegistryClient;

    use super::{InProcessLoops, in_process_pools};
    use crate::command::server::command::upkeep::Upkeep;
    use crate::configuration::GlobalConfig;
    use crate::jobs::Queue;
    use crate::jobs::store::{ClaimMode, JobEnvelope, JobQueueConfig, JobStore, QueueDepthRefresh};
    use crate::metrics_provider::initialize_metrics;
    use crate::registry::blob_store::BlobStore;
    use crate::registry::collector::Collector;
    use crate::registry::manifest::DispatchTarget;
    use crate::registry::metadata_store::MetadataStore;
    use crate::registry::test_utils::{
        FsTestStack, downstream_client, fs_test_stack, repository_with_downstream,
        repository_with_replication, seed_manifest, single_repo_resolver,
    };
    use crate::registry::{Registry, RegistryConfig, Repository};
    use crate::replication::REPLICATION_PUSH_MANIFEST_KIND;
    use crate::test_fixtures::mocks::mount_blob_upload_accepted;

    const NAMESPACE: &str = "nginx";
    const REPO: &str = "nginx";

    /// A registry whose queue the server's own loops drain, as it is wired
    /// without `[global.job_queue]`.
    struct InProcessStack {
        registry: Arc<Registry>,
        blob_store: Arc<BlobStore>,
        job_store: Arc<JobStore>,
        metadata_store: Arc<MetadataStore>,
        _loops: InProcessLoops,
        _dir: TempDir,
    }

    fn build_stack(repository: Repository) -> InProcessStack {
        initialize_metrics();
        let FsTestStack {
            dir,
            metadata_store,
            blob_store,
        } = fs_test_stack();
        let resolver = single_repo_resolver(REPO, repository);
        let job_store: Arc<JobStore> = Arc::new(JobStore::new(
            &metadata_store,
            "in-process",
            ClaimMode::Atomic,
        ));
        let pools = in_process_pools(
            &job_store,
            &resolver,
            &blob_store,
            &metadata_store,
            None,
            &GlobalConfig::default(),
        );
        let upkeep = Upkeep {
            collector: Arc::new(Collector::new(
                blob_store.clone(),
                metadata_store.clone(),
                job_store.clone(),
            )),
            depth_refresh: QueueDepthRefresh::new(job_store.clone(), &JobQueueConfig::default()),
        };
        let loops = InProcessLoops::spawn(pools, upkeep);
        let registry = Registry::new(
            blob_store.clone(),
            metadata_store.clone(),
            resolver,
            RegistryConfig::new(job_store.clone()),
        );
        InProcessStack {
            registry,
            blob_store,
            job_store,
            metadata_store,
            _loops: loops,
            _dir: dir,
        }
    }

    /// The drained job runs the whole push pipeline (HEAD before PUT for each
    /// blob, then the manifest) against a wiremock downstream.
    #[tokio::test]
    async fn the_in_process_loops_drain_a_replication_push() {
        let mock_server = MockServer::start().await;
        let client: Arc<RegistryClient> = downstream_client(&mock_server.uri());
        let stack = build_stack(repository_with_downstream(REPO, client));
        let namespace = Namespace::try_new(NAMESPACE).unwrap();

        let (manifest_digest, config_digest, layer_digest) =
            seed_manifest(&stack.blob_store, &stack.metadata_store, &namespace).await;

        mount_blob_upload_accepted(&mock_server, NAMESPACE, &[&config_digest, &layer_digest]).await;
        Mock::given(method("PUT"))
            .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
            .respond_with(
                ResponseTemplate::new(201)
                    .insert_header(DOCKER_CONTENT_DIGEST, manifest_digest.to_string().as_str()),
            )
            .expect(1..)
            .mount(&mock_server)
            .await;

        let repository = stack.registry.repository_for_namespace(&namespace);
        let tag = Tag::try_new("v1").unwrap();
        stack
            .registry
            .dispatch_replication(
                repository,
                &namespace,
                DispatchTarget::Push {
                    tag: Some(&tag),
                    digest: &manifest_digest,
                },
                None,
            )
            .await;

        let manifest_path = format!("/v2/{NAMESPACE}/manifests/v1");
        let saw_put = timeout(Duration::from_secs(10), async {
            loop {
                let received = mock_server.received_requests().await.unwrap_or_default();
                if received
                    .iter()
                    .any(|r| r.method.as_str() == "PUT" && r.url.path() == manifest_path)
                {
                    return true;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or(false);
        assert!(
            saw_put,
            "the in-process loops must drain the job and push the manifest downstream"
        );

        // Zero pending proves the loop completed the job rather than retrying.
        let drained = timeout(Duration::from_secs(10), async {
            loop {
                if stack
                    .job_store
                    .count_pending(Queue::Replication, 0)
                    .await
                    .unwrap_or(u64::MAX)
                    == 0
                {
                    return true;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or(false);
        assert!(drained, "the replication queue must drain to zero pending");
        assert_eq!(
            stack
                .job_store
                .list_failed_page(Queue::Replication, 16, None)
                .await
                .map_or(usize::MAX, |page| page.items.len()),
            0,
            "a successful push must not dead-letter the job"
        );
    }

    /// With no downstream configured no replication loop is spawned, so the job
    /// stays pending rather than being drained.
    #[tokio::test]
    async fn no_replication_loop_without_a_downstream() {
        let stack = build_stack(repository_with_replication(REPO, Vec::new()));

        stack
            .job_store
            .enqueue(
                JobEnvelope::try_new(
                    Queue::Replication,
                    REPLICATION_PUSH_MANIFEST_KIND,
                    &format!("{}.eu:nginx:v1", Queue::Replication),
                    &(),
                )
                .unwrap(),
            )
            .await
            .unwrap();

        // The enqueue wakes any loop idling on the queue, so one would have
        // claimed the job well within 500 ms.
        sleep(Duration::from_millis(500)).await;

        assert_eq!(
            stack
                .job_store
                .count_pending(Queue::Replication, 0)
                .await
                .unwrap(),
            1,
            "no downstream means no replication loop, so the job must stay pending"
        );
    }
}
