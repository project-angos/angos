use std::iter::repeat_n;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use chrono::Utc;
use futures_util::future::join_all;
use tokio::time::sleep;
use tokio::{join, select};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use angos_backoff::Backoff;

use crate::jobs::Queue;
use crate::jobs::runner::claim_loop;
use crate::jobs::store::{QueueDepthRefresh, queue_depth_refresh_loop};
use crate::registry::collector::Collector;

/// Loops draining the gc queue. Its jobs are a few small requests each, and a
/// pushed layer queues one or two.
const GC_LOOPS: usize = 4;

/// Pause between two checks whether the store has switched. Checking more often
/// learns nothing: the store's key is read at most once a minute.
const LAYOUT_POLL: Backoff =
    Backoff::exponential(Duration::from_mins(1), Duration::from_mins(1)).with_jitter();

/// What a store that keeps blobs in place needs done all the time. Every server
/// does it, whoever drains its other queues.
pub struct Upkeep {
    pub collector: Arc<Collector>,
    /// Refreshes the gauges of the gc queue. Its `store` is also the one the
    /// loops claim from.
    pub depth_refresh: QueueDepthRefresh,
}

impl Upkeep {
    /// Once the store has switched, drain the gc queue and publish its depth, end
    /// idle uploads and put back what an older scrub took away. The first check
    /// switches the store itself where `in_place_blobs` is set.
    pub async fn run(self, shutdown: CancellationToken) {
        while !self.collector.metadata_store.switched().await {
            select! {
                () = shutdown.cancelled() => return,
                () = sleep(LAYOUT_POLL.delay(0)) => {}
            }
        }
        let drains = repeat_n(self.collector.clone(), GC_LOOPS).map(|collector| {
            claim_loop(
                self.depth_refresh.store.clone(),
                collector,
                Queue::Gc,
                shutdown.clone(),
            )
        });
        // A reload replaces the whole upkeep, so nothing swaps this one.
        let depth = queue_depth_refresh_loop(
            Arc::new(ArcSwap::from_pointee(self.depth_refresh.clone())),
            Queue::Gc,
            shutdown.clone(),
        );
        // A round may stop anywhere, as it may crash anywhere.
        let rounds = async {
            select! {
                () = shutdown.cancelled() => {}
                () = self.rounds() => {}
            }
        };
        join!(join_all(drains), depth, rounds);
    }

    /// Replicas do the same work without harm, but better one after the other.
    async fn rounds(&self) {
        let window = self.collector.metadata_store.settings.request_window_secs;
        let quarter = Duration::from_secs(window.get()) / 4;
        let pause = Backoff::exponential(quarter, quarter).with_jitter();
        loop {
            let now = Utc::now();
            if let Err(e) = self.collector.restore(now).await {
                warn!("Failed to look for the keys an older scrub took away: {e}");
            }
            match self.collector.sweep_sessions(now).await {
                Ok(0) => {}
                Ok(swept) => info!("Ended {swept} uploads that nobody went on with"),
                Err(e) => warn!("Failed to sweep the upload sessions: {e}"),
            }
            sleep(pause.delay(0)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use tokio::spawn;
    use tokio::time::sleep;
    use tokio_util::sync::CancellationToken;

    use angos_storage::Error as StorageError;
    use angos_storage::test_util::{HookedStore, MemoryStore, StoreHook, StoreOp};

    use super::{LAYOUT_POLL, Upkeep};
    use crate::jobs::store::{JobQueueConfig, QueueDepthRefresh};
    use crate::registry::blob_store::BlobStore;
    use crate::registry::collector::Collector;
    use crate::registry::test_utils::{
        metadata_store_over, switch_to_in_place_blobs, test_job_store,
    };

    /// Records what is listed of the gc queue.
    #[derive(Clone, Default)]
    struct GcListings(Arc<Mutex<Vec<String>>>);

    #[async_trait]
    impl StoreHook for GcListings {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if let StoreOp::List { prefix } | StoreOp::ListChildren { prefix } = op
                && prefix.starts_with("_jobs/")
                && prefix.contains("/gc")
            {
                self.0.lock().unwrap().push(prefix.to_string());
            }
            Ok(())
        }
    }

    /// Only the gauge looks at the dead letters, on a server that has no
    /// `[global.job_queue]` too. A store that has not switched has no such
    /// queue to pay listings for.
    #[tokio::test(start_paused = true)]
    async fn the_gc_queue_is_drained_and_measured_once_the_store_has_switched() {
        let listings = GcListings::default();
        let store = HookedStore::new(Arc::new(MemoryStore::default()), listings.clone());
        let metadata_store = metadata_store_over(Arc::new(store));
        let blob_store = BlobStore::new(Arc::new(MemoryStore::default()), None);
        let jobs = test_job_store(&metadata_store);
        let collector = Collector::new(Arc::new(blob_store), metadata_store.clone(), jobs.clone());
        let upkeep = Upkeep {
            collector: Arc::new(collector),
            depth_refresh: QueueDepthRefresh::new(jobs, &JobQueueConfig::default()),
        };
        let shutdown = CancellationToken::new();
        let running = spawn(upkeep.run(shutdown.clone()));

        sleep(LAYOUT_POLL.delay(0) * 10).await;
        assert_eq!(*listings.0.lock().unwrap(), Vec::<String>::new());

        switch_to_in_place_blobs(&metadata_store).await;
        sleep(LAYOUT_POLL.delay(0) * 4).await;
        let listed = listings.0.lock().unwrap().clone();
        for state in ["pending", "failed"] {
            let queue = format!("_jobs/{state}/gc");
            assert!(listed.contains(&queue), "{queue}: {listed:?}");
        }
        shutdown.cancel();
        running.await.unwrap();
    }
}
