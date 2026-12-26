use std::collections::HashSet;
use std::iter::zip;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use argh::FromArgs;
use async_trait::async_trait;
use humantime::Duration as HumanDuration;
use tokio::select;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error, warn};
use uuid::Uuid;

use angos_backoff::Backoff;

use crate::cache_fill::CacheFillJobHandler;
use crate::command::bootstrap;
use crate::command::bootstrap::{Error, StoreContext};
use crate::configuration::Configuration;
use crate::configuration::reloader::ConfigNotifier;
use crate::jobs::Queue;
use crate::jobs::runner::{IDLE_POLL_CEILING, execute_one};
use crate::jobs::store::{
    ClaimMode, ClaimOutcome, Error as JobStoreError, JobHandler, JobQueueConfig, JobStore,
    ensure_claim_support,
};
use crate::layer::IndexLimits;
use crate::layer::handler::IndexLayerJobHandler;
use crate::registry::Registry;
use crate::registry::blob_store::BlobStore;
use crate::registry::collector::Collector;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;
use crate::replication::ReplicationJobHandler;
use crate::scan::ScanConfig;
use crate::scan::handler::ScanJobHandler;

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "worker",
    description = "Process durable background jobs"
)]
pub struct Options {
    /// queue to drain; repeatable. Defaults to every queue the configuration
    /// can drain, each on its own worker pool.
    #[argh(option)]
    pub queue: Vec<String>,
    /// idle poll interval when the queue is empty
    #[argh(option, default = "HumanDuration::from(Duration::from_secs(1))")]
    pub poll_interval: HumanDuration,
}

/// Hot-reloadable worker subcommand draining one or more queues, each on its own
/// pool. Components swap atomically on reload, so in-flight jobs finish on the
/// ones they started with.
pub struct Command {
    queues: Vec<QueueRunner>,
    poll_interval: Duration,
    shutdown: CancellationToken,
    workers: TaskTracker,
}

struct QueueRunner {
    inner: Arc<ArcSwap<Components>>,
    queue: Queue,
    concurrency: NonZeroUsize,
}

struct Components {
    consumer: Arc<JobStore>,
    handler: Arc<dyn JobHandler>,
    registry: Arc<Registry>,
}

fn queue_concurrency(config: &Configuration, queue: Queue) -> NonZeroUsize {
    match queue {
        Queue::Replication => config.global.max_concurrent_replication_jobs,
        Queue::Cache => config.global.max_concurrent_cache_jobs,
        Queue::Scan => config.global.max_concurrent_scan_jobs,
        Queue::Index => config.global.max_concurrent_index_jobs,
        Queue::Gc => NonZeroUsize::MIN,
    }
}

/// Parses and de-duplicates `--queue` values preserving command-line order,
/// defaulting to every queue the configuration can drain but the gc one, which
/// the servers drain themselves.
fn resolve_queues(requested: &[String], scan_configured: bool) -> Result<Vec<Queue>, Error> {
    if requested.is_empty() {
        let mut queues = vec![Queue::Cache, Queue::Replication, Queue::Index];
        if scan_configured {
            queues.push(Queue::Scan);
        }
        return Ok(queues);
    }
    let mut seen = HashSet::new();
    let mut queues = Vec::new();
    for name in requested {
        let queue: Queue = name
            .parse()
            .map_err(|e| Error::JobQueue(JobStoreError::Initialization(e)))?;
        if seen.insert(queue) {
            queues.push(queue);
        }
    }
    Ok(queues)
}

impl Command {
    pub async fn try_new(options: &Options, config: &Configuration) -> Result<Self, Error> {
        let context = WorkerContext::build(config).await?;

        let mut queues = Vec::new();
        for queue in resolve_queues(&options.queue, context.scan.is_some())? {
            let concurrency = queue_concurrency(config, queue);
            let components = context.components_for(queue)?;
            queues.push(QueueRunner {
                inner: Arc::new(ArcSwap::from_pointee(components)),
                queue,
                concurrency,
            });
        }

        Ok(Self {
            queues,
            poll_interval: *options.poll_interval,
            shutdown: CancellationToken::new(),
            workers: TaskTracker::new(),
        })
    }

    /// Cancel the worker pool and wait up to `grace` for tasks to finish.
    /// Surviving tasks are dropped on process exit; the durable queue's lease
    /// TTL guarantees re-claim by another worker.
    pub async fn shutdown_with_timeout(&self, grace: Duration) {
        self.shutdown.cancel();
        self.workers.close();
        if timeout(grace, self.workers.wait()).await.is_err() {
            warn!("Worker pool did not drain within shutdown grace period");
        }
        // Drain in-flight async webhook deliveries; the queues share one
        // registry per configuration generation, so the repeat is a no-op.
        for runner in &self.queues {
            runner.inner.load().registry.shutdown().await;
        }
    }

    /// Spawn `concurrency` claim-loop tasks per drained queue and return once
    /// every one of them has observed the shutdown signal.
    pub async fn run(&self) {
        for runner in &self.queues {
            for _ in 0..runner.concurrency.get() {
                let inner = Arc::clone(&runner.inner);
                let queue = runner.queue;
                let poll_interval = self.poll_interval;
                let shutdown = self.shutdown.clone();
                self.workers.spawn(async move {
                    worker_loop(inner, queue, poll_interval, shutdown).await;
                });
            }
        }
        self.workers.close();
        self.workers.wait().await;
    }
}

/// Single claim-loop task. Claim-error backoff is handled inside the job queue
/// (`JobStore::claim_one`), so a broken backend is not hammered. Each poll is
/// a `LIST`, so the wait grows while the queue stays empty.
async fn worker_loop(
    inner: Arc<ArcSwap<Components>>,
    queue: Queue,
    poll_interval: Duration,
    shutdown: CancellationToken,
) {
    let idle_backoff =
        Backoff::exponential(poll_interval, poll_interval.max(IDLE_POLL_CEILING)).with_jitter();
    let mut empty_polls: u32 = 0;
    loop {
        let snapshot = inner.load_full();
        let wait = select! {
            () = shutdown.cancelled() => break,
            result = snapshot.consumer.claim_one(queue) => match result {
                // `claim_one` self-throttles on a backend error; just log it.
                Err(e) => {
                    error!(error = %e, "claim_one failed; backing off");
                    continue;
                }
                Ok(ClaimOutcome { claimed: Some(claimed), .. }) => {
                    empty_polls = 0;
                    execute_one(
                        snapshot.consumer.as_ref(),
                        snapshot.handler.as_ref(),
                        claimed,
                    )
                    .await;
                    continue;
                }
                Ok(idle) if idle.next_ready.is_some() => idle.idle_sleep(poll_interval),
                Ok(_) => {
                    empty_polls = empty_polls.saturating_add(1);
                    idle_backoff.delay(empty_polls - 1)
                }
            },
        };
        // A sibling's claim that leaves more ready jobs cuts the wait short.
        select! {
            () = shutdown.cancelled() => break,
            _ = timeout(wait, snapshot.consumer.waker(queue).notified()) => {}
        }
    }
    debug!("Worker poll loop stopping");
}

#[async_trait]
impl ConfigNotifier for Command {
    async fn notify_config_change(&self, config: &Configuration) -> bool {
        let context = match WorkerContext::build(config).await {
            Ok(context) => context,
            Err(e) => {
                error!("Failed to rebuild worker context on reload: {e}");
                return false;
            }
        };
        // Every queue is built before any is swapped, so a refusal switches none.
        let mut rebuilt = Vec::with_capacity(self.queues.len());
        for runner in &self.queues {
            match context.components_for(runner.queue) {
                Ok(components) => rebuilt.push(components),
                Err(e) => {
                    error!(
                        "Failed to rebuild the {} queue on reload: {e}",
                        runner.queue
                    );
                    return false;
                }
            }
        }
        for (runner, components) in zip(&self.queues, rebuilt) {
            runner.inner.store(Arc::new(components));
        }
        true
    }
}

/// Queue-independent worker resources, built once and shared so draining N
/// queues does not rebuild storage and stores N times.
struct WorkerContext {
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    repositories: Arc<RepositoryResolver>,
    registry: Arc<Registry>,
    job_queue: JobQueueConfig,
    claim_mode: ClaimMode,
    scan: Option<ScanConfig>,
    index_limits: IndexLimits,
    replication_jobs_per_downstream: NonZeroUsize,
    max_blob_size: u64,
}

impl WorkerContext {
    async fn build(config: &Configuration) -> Result<Self, Error> {
        let StoreContext {
            blob_store,
            metadata_store,
            repositories,
        } = bootstrap::maintenance_context(config, /* dry_run= */ false).await?;

        let Some(job_queue) = config.global.job_queue.as_ref() else {
            return Err(Error::JobQueue(JobStoreError::Initialization(
                "[global.job_queue] is required for the worker subcommand".to_string(),
            )));
        };

        let claim_mode = ensure_claim_support(&metadata_store).await?;
        let registry = bootstrap::registry(
            config,
            blob_store.clone(),
            metadata_store.clone(),
            repositories.clone(),
            Arc::new(JobStore::new_with_config(
                &metadata_store,
                "worker",
                claim_mode,
                job_queue,
            )),
        )?;

        Ok(Self {
            blob_store,
            metadata_store,
            repositories,
            registry,
            job_queue: job_queue.clone(),
            claim_mode,
            scan: config.global.scan.clone(),
            index_limits: config.global.index_limits(),
            replication_jobs_per_downstream: config.global.replication_jobs_per_downstream(),
            max_blob_size: config.global.max_blob_size.as_u64(),
        })
    }

    /// A fresh `JobStore` consumer over the shared storage, plus the handler
    /// bound to `queue`.
    fn components_for(&self, queue: Queue) -> Result<Components, Error> {
        let consumer = Arc::new(JobStore::new_with_config(
            &self.metadata_store,
            &Uuid::new_v4().to_string(),
            self.claim_mode,
            &self.job_queue,
        ));
        let handler: Arc<dyn JobHandler> = match queue {
            Queue::Replication => Arc::new(ReplicationJobHandler::new(
                self.repositories.clone(),
                self.blob_store.clone(),
                self.metadata_store.clone(),
                self.replication_jobs_per_downstream,
            )),
            Queue::Cache => Arc::new(CacheFillJobHandler::new(
                self.repositories.clone(),
                Collector::new(
                    self.blob_store.clone(),
                    self.metadata_store.clone(),
                    consumer.clone(),
                ),
                self.registry.event_dispatcher(),
                self.max_blob_size,
            )),
            Queue::Scan => {
                let scan = self.scan.as_ref().ok_or_else(|| {
                    Error::JobQueue(JobStoreError::Initialization(
                        "[global.scan] is required to drain the scan queue".to_string(),
                    ))
                })?;
                Arc::new(ScanJobHandler::try_new(
                    self.registry.clone(),
                    self.blob_store.clone(),
                    self.metadata_store.clone(),
                    scan,
                )?)
            }
            Queue::Index => Arc::new(IndexLayerJobHandler::new(
                self.blob_store.clone(),
                self.metadata_store.clone(),
                self.index_limits,
            )),
            Queue::Gc => Arc::new(Collector::new(
                self.blob_store.clone(),
                self.metadata_store.clone(),
                consumer.clone(),
            )),
        };

        Ok(Components {
            consumer,
            handler,
            registry: self.registry.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::iter::zip;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use arc_swap::ArcSwap;
    use async_trait::async_trait;
    use humantime::Duration as HumanDuration;
    use serde_json::json;
    use tempfile::TempDir;
    use tokio::spawn;
    use tokio::time::{sleep, timeout};
    use tokio_util::sync::CancellationToken;

    use angos_storage::fs::{Backend as StorageFsBackend, Durability};
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
    use angos_storage::{Error as StorageError, ObjectStore};

    use super::{Command, Components, Options, WorkerContext, resolve_queues, worker_loop};
    use crate::cache_fill::CACHE_FETCH_BLOB_KIND;
    use crate::configuration::Configuration;
    use crate::configuration::global::GlobalConfig;
    use crate::configuration::reloader::ConfigNotifier;
    use crate::jobs::Queue;
    use crate::jobs::store::{ClaimMode, JobEnvelope, JobQueueConfig, JobStore};
    use crate::metrics_provider;
    use crate::registry::blob_store::BlobStore;
    use crate::registry::metadata_store::{MetadataStore, Settings};
    use crate::registry::repository_resolver::RepositoryResolver;
    use crate::registry::test_utils::metadata_store_over;
    use crate::registry::{Registry, RegistryConfig};
    use crate::replication::REPLICATION_PUSH_MANIFEST_KIND;
    use crate::test_fixtures::configuration::parse_config;

    #[test]
    fn resolve_queues_defaults_to_scan_only_when_a_scanner_is_configured() {
        assert_eq!(
            resolve_queues(&[], false).unwrap(),
            vec![Queue::Cache, Queue::Replication, Queue::Index]
        );
        assert_eq!(
            resolve_queues(&[], true).unwrap(),
            vec![Queue::Cache, Queue::Replication, Queue::Index, Queue::Scan]
        );
    }

    #[test]
    fn resolve_queues_dedups_preserving_command_line_order() {
        assert_eq!(
            resolve_queues(
                &[
                    "replication".to_string(),
                    "cache".to_string(),
                    "replication".to_string(),
                ],
                false,
            )
            .unwrap(),
            vec![Queue::Replication, Queue::Cache],
            "explicit --queue order must be preserved, duplicates dropped"
        );
    }

    #[test]
    fn resolve_queues_rejects_unknown_queue() {
        let Err(err) = resolve_queues(&["some-other-queue".to_string()], false) else {
            panic!("an unknown queue must be rejected");
        };
        assert!(
            err.to_string().contains("some-other-queue"),
            "unknown-queue error did not name the bad queue: {err}"
        );
    }

    /// Builds a `WorkerContext` literal, bypassing `build` and its
    /// `[global.job_queue]` requirement; the `TempDir` keeps the store alive.
    fn worker_context() -> (WorkerContext, TempDir) {
        metrics_provider::initialize_metrics();
        let dir = TempDir::new().unwrap();
        let storage: Arc<dyn ObjectStore> =
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        let metadata_store = Arc::new(MetadataStore::new(storage.clone(), Settings::default()));
        let blob_store = Arc::new(BlobStore::new(storage, None));
        let repositories = Arc::new(RepositoryResolver::try_new(Arc::new(HashMap::new())).unwrap());

        let registry = Registry::new(
            blob_store.clone(),
            metadata_store.clone(),
            repositories.clone(),
            RegistryConfig::new(Arc::new(JobStore::new(
                &metadata_store,
                "worker-test",
                ClaimMode::Atomic,
            ))),
        );
        let context = WorkerContext {
            job_queue: JobQueueConfig::default(),
            claim_mode: ClaimMode::Atomic,
            blob_store,
            metadata_store,
            repositories,
            registry,
            scan: None,
            index_limits: GlobalConfig::default().index_limits(),
            replication_jobs_per_downstream: GlobalConfig::default()
                .replication_jobs_per_downstream(),
            max_blob_size: GlobalConfig::default().max_blob_size.as_u64(),
        };
        (context, dir)
    }

    /// The handler is an opaque `Arc<dyn JobHandler>`, so the binding is
    /// asserted via each handler rejecting a foreign job kind.
    #[tokio::test]
    async fn components_for_binds_each_queue_to_its_handler() {
        let (context, _dir) = worker_context();

        for (queue, foreign_queue, foreign_kind) in [
            (Queue::Replication, Queue::Cache, CACHE_FETCH_BLOB_KIND),
            (
                Queue::Cache,
                Queue::Replication,
                REPLICATION_PUSH_MANIFEST_KIND,
            ),
        ] {
            let envelope =
                JobEnvelope::try_new(foreign_queue, foreign_kind, "lock", &json!({})).unwrap();
            let handler = context.components_for(queue).unwrap().handler;
            let err = handler
                .execute(&envelope)
                .await
                .expect_err("a handler must reject a foreign job kind");
            assert!(
                err.to_string().contains("unsupported job kind"),
                "{queue} queue bound to the wrong handler: {err}"
            );
        }
    }

    #[tokio::test]
    async fn the_scan_queue_needs_a_scanner_service() {
        let (context, _dir) = worker_context();
        let Err(err) = context.components_for(Queue::Scan) else {
            panic!("draining the scan queue needs a scanner service");
        };
        assert!(err.to_string().contains("[global.scan]"), "{err}");
    }

    #[tokio::test]
    async fn components_for_mints_a_fresh_consumer_per_call() {
        let (context, _dir) = worker_context();
        let a = context.components_for(Queue::Cache).unwrap().consumer;
        let b = context.components_for(Queue::Replication).unwrap().consumer;
        assert!(
            !Arc::ptr_eq(&a, &b),
            "each queue must get its own JobStore consumer"
        );
    }

    /// Counts the polls of a pending queue.
    #[derive(Clone, Default)]
    struct PollCount(Arc<AtomicUsize>);

    #[async_trait]
    impl StoreHook for PollCount {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if let StoreOp::List { prefix } = op
                && prefix.contains("/pending")
            {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_worker_loop_backs_off_and_stops_at_shutdown() {
        let (context, dir) = worker_context();
        let polls = PollCount::default();
        let object: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered)),
            polls.clone(),
        ));
        let components = Components {
            consumer: Arc::new(JobStore::new(
                &metadata_store_over(object),
                "worker-test",
                ClaimMode::Atomic,
            )),
            ..context.components_for(Queue::Cache).unwrap()
        };
        let shutdown = CancellationToken::new();
        let task = spawn(worker_loop(
            Arc::new(ArcSwap::from_pointee(components)),
            Queue::Cache,
            Duration::from_secs(1),
            shutdown.clone(),
        ));

        sleep(Duration::from_mins(2)).await;
        // A fixed 1 s interval would poll about 120 times; waits doubling to
        // 15 s poll at most 12 times.
        let polled = polls.0.load(Ordering::Relaxed);
        assert!(
            polled <= 12,
            "an idle loop polled {polled} times in 2 minutes"
        );

        shutdown.cancel();
        timeout(Duration::from_millis(1), task)
            .await
            .expect("an idle loop must stop at shutdown, not at the end of its wait")
            .unwrap();
    }

    /// A worker configuration over filesystem stores in `dir`, with `extra`
    /// appended after `[global.job_queue]`.
    fn worker_config(dir: &TempDir, extra: &str) -> Configuration {
        metrics_provider::initialize_metrics();
        parse_config(&format!(
            r#"
            [blob_store.fs]
            root_dir = "{root}/blobs"

            [metadata_store.fs]
            root_dir = "{root}/meta"

            [cache.memory]

            [server]
            bind_address = "127.0.0.1"
            port = 8080

            [global]
            update_pull_time = false

            [global.job_queue]

            {extra}
        "#,
            root = dir.path().display(),
        ))
        .unwrap()
    }

    /// The scan queue comes last by default, so the earlier queues are built
    /// before the missing scanner refuses the reload.
    #[tokio::test]
    async fn a_reload_refused_by_one_queue_switches_none() {
        let dir = TempDir::new().unwrap();
        let options = Options {
            queue: Vec::new(),
            poll_interval: HumanDuration::from(Duration::from_secs(1)),
        };
        let with_scanner = worker_config(
            &dir,
            r#"
            [global.scan]
            url = "http://127.0.0.1:1"
            token = "scan-secret"
        "#,
        );
        let command = Command::try_new(&options, &with_scanner).await.unwrap();
        let running: Vec<Arc<Components>> = command
            .queues
            .iter()
            .map(|runner| runner.inner.load_full())
            .collect();

        assert!(!command.notify_config_change(&worker_config(&dir, "")).await);

        for (runner, components) in zip(&command.queues, &running) {
            assert!(
                Arc::ptr_eq(&runner.inner.load_full(), components),
                "the {} queue switched on a refused reload",
                runner.queue
            );
        }
    }
}
