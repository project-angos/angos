//! Which blob layout the store uses: the one of 1.14, or the in-place one.
//!
//! The store says so, not the configuration of whoever reads it: it has
//! switched once [`LAYOUT_KEY`] is there, for good. Nothing announces the
//! switch, and a process may miss it for [`REREAD_AFTER`], or for
//! [`STALE_AFTER`] while the store does not answer, so every path has to be
//! right in a store where others already use the new shapes.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;
use tokio::sync::watch::Sender;
use tokio::time::Instant;
use tracing::{info, warn};

use angos_storage::Error as StorageError;

use crate::registry::Error;
use crate::registry::keys::LAYOUT_KEY;
use crate::registry::metadata_store::MetadataStore;

/// How long an answer of the store stands before it is asked again.
const REREAD_AFTER: Duration = Duration::from_mins(1);

/// How old the answer that the store has not switched may be for whoever writes
/// the former layout, when the store gives no newer one. The collector waits
/// that long for them.
const STALE_AFTER: Duration = Duration::from_mins(5);

/// The body of [`LAYOUT_KEY`].
#[derive(Debug, Deserialize)]
struct Layout {
    switched_at: DateTime<Utc>,
}

/// What this process knows of the switch, shared by the store's clones. Nobody
/// receives from the channel: it is a lock that a panic does not poison.
#[derive(Default)]
pub struct Switch(Sender<Known>);

/// Every instant is when the store was asked, not when it answered: it may have
/// switched between the two.
#[derive(Clone, Copy, Default)]
enum Known {
    #[default]
    Nothing,
    Former {
        /// The request whose answer still stands.
        confirmed: Instant,
        /// The last request, perhaps in vain.
        asked: Instant,
    },
    Switched(Instant),
}

impl MetadataStore {
    /// Whether the store uses the in-place layout. Once true, always true. The
    /// store is asked every [`REREAD_AFTER`], by one caller, and no caller
    /// fails for it: until it answers, its last answer stands.
    pub async fn switched(&self) -> bool {
        if self.switch.take_due()
            && let Err(e) = self.switched_now().await
        {
            warn!("Failed to read the key '{LAYOUT_KEY}': {e}");
        }
        self.known_switched()
    }

    /// [`Self::switched`] for whoever is about to write the former layout, or to
    /// tell a client that a blob is there: fails when the last answer is older
    /// than [`STALE_AFTER`] and the store gives no other.
    pub async fn switched_or_fail(&self) -> Result<bool, Error> {
        let switched = self.switched().await;
        if self.switch.is_stale() {
            return self.switched_now().await;
        }
        Ok(switched)
    }

    /// Whether this process knows that the store has switched, which costs
    /// nothing to ask.
    pub fn known_switched(&self) -> bool {
        matches!(self.switch.known(), Known::Switched(_))
    }

    /// [`Self::switched`], as the store says right now: for whoever deletes
    /// what the former layout alone would let go.
    pub async fn switched_now(&self) -> Result<bool, Error> {
        let asked = Instant::now();
        let known = if self.settle_switch().await?.is_some() {
            Known::Switched(asked)
        } else {
            Known::Former {
                confirmed: asked,
                asked,
            }
        };
        Ok(self.switch.learn(known))
    }

    /// Something only the in-place layout has was found in the store, so it has
    /// switched, whatever it said last.
    pub fn met_in_place_layout(&self) {
        self.switch.learn(Known::Switched(Instant::now()));
    }

    /// Whether the collector may run: no request that began under the former
    /// layout, whose keys it does not mind, is still at work.
    pub async fn collects(&self) -> Result<bool, Error> {
        if !self.switched().await {
            return Ok(false);
        }
        let missed = TimeDelta::from_std(STALE_AFTER).unwrap_or(TimeDelta::MAX);
        Ok(self
            .settle_switch()
            .await?
            .is_some_and(|at| !self.settings.may_be_in_flight(at, Utc::now() - missed)))
    }

    /// When the store switched, or `None` if it has not, read from the store.
    async fn settle_switch(&self) -> Result<Option<DateTime<Utc>>, Error> {
        match self.object.get(LAYOUT_KEY).await {
            Ok(body) => Ok(Some(serde_json::from_slice::<Layout>(&body)?.switched_at)),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

impl Switch {
    fn known(&self) -> Known {
        *self.0.borrow()
    }

    /// Whether the store is to be asked again. Says so to one caller, for whom
    /// the others do not wait, unless the store never answered.
    fn take_due(&self) -> bool {
        self.0.send_if_modified(|known| match known {
            Known::Nothing => true,
            Known::Former { asked, .. } | Known::Switched(asked) => {
                let due = asked.elapsed() >= REREAD_AFTER;
                if due {
                    *asked = Instant::now();
                }
                due
            }
        })
    }

    /// Whether what is known is too old to write the former layout by.
    fn is_stale(&self) -> bool {
        match self.known() {
            Known::Nothing => true,
            Known::Former { confirmed, .. } => confirmed.elapsed() > STALE_AFTER,
            Known::Switched(_) => false,
        }
    }

    /// Take in what the store said, and tell whether it has switched. A slow
    /// read that says it has not may end after another that says it has.
    fn learn(&self, learned: Known) -> bool {
        let switched = matches!(learned, Known::Switched(_));
        let mut already = false;
        let is_news = self.0.send_if_modified(|known| {
            already = matches!(known, Known::Switched(_));
            if switched || !already {
                *known = learned;
            }
            switched && !already
        });
        if is_news {
            info!("The store keeps blobs in place, which nothing undoes");
        }
        switched || already
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    use async_trait::async_trait;
    use bytes::Bytes;
    use serde_json::json;
    use tokio::join;
    use tokio::sync::Notify;
    use tokio::task::yield_now;
    use tokio::time::{advance, pause, resume};

    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

    use super::*;
    use crate::registry::metadata_store::Settings;
    use crate::registry::test_utils::{BlobLayout, RegistryTestCase, for_each_backend_in};

    /// Another process over the case's store.
    fn process(case: &dyn RegistryTestCase) -> MetadataStore {
        MetadataStore::new(case.metadata_store().object.clone(), Settings::default())
    }

    async fn put_layout(case: &dyn RegistryTestCase, switched_at: DateTime<Utc>) {
        let body = json!({"switched_at": switched_at}).to_string();
        let object = &case.metadata_store().object;
        object.put(LAYOUT_KEY, Bytes::from(body)).await.unwrap();
    }

    /// Let `REREAD_AFTER` go by, but only for this process: the S3 client
    /// times out by the same clock.
    async fn wait() {
        pause();
        advance(REREAD_AFTER).await;
        resume();
    }

    #[tokio::test]
    async fn a_switched_store_binds_every_process() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let running = process(case);
            assert!(!running.switched().await);
            put_layout(case, Utc::now()).await;

            assert!(process(case).switched().await);
            assert!(!running.switched().await, "asked again too soon");
            wait().await;
            assert!(running.switched().await);

            // A process that meets the new layout first need not wait.
            let meeting = process(case);
            case.metadata_store()
                .object
                .delete(LAYOUT_KEY)
                .await
                .unwrap();
            assert!(!meeting.switched().await);
            meeting.met_in_place_layout();
            assert!(meeting.switched().await);
        })
        .await;
    }

    /// Counts the calls, holds one of them back, and fails them once told to.
    struct Calls {
        count: AtomicUsize,
        /// Which one to hold back, counted from 1; 0 for none.
        held: usize,
        go_on: Notify,
        down: AtomicBool,
    }

    struct Watch(Arc<Calls>);

    #[async_trait]
    impl StoreHook for Watch {
        async fn before(&self, _: StoreOp<'_>) -> Result<(), StorageError> {
            if self.0.count.fetch_add(1, Ordering::SeqCst) + 1 == self.0.held {
                self.0.go_on.notified().await;
            }
            if self.0.down.load(Ordering::SeqCst) {
                return Err(StorageError::Backend("down".to_string()));
            }
            Ok(())
        }
    }

    impl Calls {
        /// Wait for the call to hold back.
        async fn holding(&self) {
            while self.count.load(Ordering::SeqCst) < self.held {
                yield_now().await;
            }
        }
    }

    fn watched(case: &dyn RegistryTestCase, held: usize) -> (MetadataStore, Arc<Calls>) {
        let calls = Arc::new(Calls {
            count: AtomicUsize::new(0),
            held,
            go_on: Notify::new(),
            down: AtomicBool::new(false),
        });
        let object = case.metadata_store().object.clone();
        let hooked = Arc::new(HookedStore::new(object, Watch(calls.clone())));
        (MetadataStore::new(hooked, Settings::default()), calls)
    }

    #[tokio::test]
    async fn a_store_is_asked_once_a_minute_with_one_request() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            for switched in [false, true] {
                if switched {
                    put_layout(case, Utc::now()).await;
                }
                let (store, calls) = watched(case, 0);
                assert_eq!(store.switched().await, switched);
                let determined = calls.count.load(Ordering::SeqCst);
                for asked in 1..3 {
                    assert_eq!(store.switched().await, switched);
                    wait().await;
                    for _ in 0..3 {
                        assert_eq!(store.switched().await, switched);
                    }
                    assert_eq!(calls.count.load(Ordering::SeqCst), determined + asked);
                }
            }
        })
        .await;
    }

    /// Over many switches, for the callers to meet at some of them.
    #[test]
    fn of_many_callers_at_once_one_alone_asks_again() {
        let asked = Instant::now().checked_sub(REREAD_AFTER).unwrap();
        let known = Known::Switched(asked);
        let switches: Vec<Switch> = (0..10_000).map(|_| Switch(Sender::new(known))).collect();
        let ask_all = || switches.iter().filter(|switch| switch.take_due()).count();
        let due: usize = thread::scope(|scope| {
            let callers: Vec<_> = (0..4).map(|_| scope.spawn(ask_all)).collect();
            callers
                .into_iter()
                .map(|caller| caller.join().unwrap())
                .sum()
        });
        assert_eq!(due, switches.len());
    }

    /// No request waits for the one that asks the store again.
    #[tokio::test]
    async fn the_last_answer_stands_while_one_caller_asks_again() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let (store, calls) = watched(case, 0);
            store.switched().await;
            let determined = calls.count.load(Ordering::SeqCst);

            let (store, calls) = watched(case, determined + 1);
            assert!(!store.switched().await);
            put_layout(case, Utc::now()).await;
            wait().await;
            let others = async {
                calls.holding().await;
                for _ in 0..3 {
                    assert!(!store.switched().await);
                }
                assert_eq!(calls.count.load(Ordering::SeqCst), determined + 1);
                calls.go_on.notify_one();
            };
            let (asking, ()) = join!(store.switched(), others);
            assert!(asking);
            assert!(store.switched().await);
        })
        .await;
    }

    /// A pull needs no answer. Whoever writes or promises goes by an old one no
    /// longer than the collector waits for that.
    #[tokio::test]
    async fn only_a_write_fails_for_a_store_that_does_not_say_its_layout() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            for switched in [false, true] {
                if switched {
                    put_layout(case, Utc::now()).await;
                }
                let (store, calls) = watched(case, 0);
                calls.down.store(true, Ordering::SeqCst);
                assert!(!store.switched().await, "never answered");
                assert!(store.switched_or_fail().await.is_err());
                calls.down.store(false, Ordering::SeqCst);
                let answer = store.switched_or_fail().await;
                assert_eq!(answer.unwrap(), switched, "asked again");

                calls.down.store(true, Ordering::SeqCst);
                for minute in 1..=5 {
                    wait().await;
                    assert_eq!(store.switched().await, switched);
                    assert!(store.switched_now().await.is_err());
                    let answer = store.switched_or_fail().await.ok();
                    let expected = (switched || minute < 5).then_some(switched);
                    assert_eq!(answer, expected, "after {minute} minutes");
                }
                calls.down.store(false, Ordering::SeqCst);
                assert_eq!(store.switched_or_fail().await.unwrap(), switched);
            }
        })
        .await;
    }

    /// A read that started before the switch may end after one that saw it.
    #[tokio::test]
    async fn a_slow_read_does_not_undo_what_a_faster_one_learnt() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let (store, calls) = watched(case, 1);
            let slow = store.switched();
            let fast = async {
                calls.holding().await;
                // The slow one is about to find no key.
                store.met_in_place_layout();
                calls.go_on.notify_one();
            };
            let (slow, ()) = join!(slow, fast);
            assert!(slow);
            assert!(store.switched().await);
        })
        .await;
    }

    #[tokio::test]
    async fn the_collector_waits_for_every_request_of_the_former_layout() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let store = process(case);
            let window = store.settings.request_window();
            let missed = TimeDelta::from_std(STALE_AFTER).unwrap();
            for (ago, collects) in [
                (window * 2 + missed - TimeDelta::minutes(1), false),
                (window * 2 + missed + TimeDelta::seconds(1), true),
            ] {
                put_layout(case, Utc::now() - ago).await;
                assert_eq!(store.collects().await.unwrap(), collects, "{ago}");
            }
        })
        .await;
    }
}
