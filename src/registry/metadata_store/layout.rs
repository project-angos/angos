//! Which blob layout the store uses: the one of 1.14, or the in-place one.
//!
//! The store says so, not the configuration of whoever reads it: it has
//! switched once [`LAYOUT_KEY`] is there, for good. Nothing announces the
//! switch, and a process may miss it for [`REREAD_AFTER`], or for
//! [`STALE_AFTER`] while the store does not answer, so every path has to be
//! right in a store where others already use the new shapes.

use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::watch::Sender;
use tokio::time::Instant;
use tracing::{info, warn};

use angos_storage::Error as StorageError;

use crate::metrics_provider::metrics_provider;
use crate::registry::Error;
use crate::registry::keys::{LAYOUT_KEY, LOST_AND_FOUND_PREFIX, OWN_ROOT};
use crate::registry::metadata_store::MetadataStore;

/// How long an answer of the store stands before it is asked again.
const REREAD_AFTER: Duration = Duration::from_mins(1);

/// How old the answer that the store has not switched may be for whoever writes
/// the former layout, when the store gives no newer one. The collector waits
/// that long for them.
const STALE_AFTER: Duration = Duration::from_mins(5);

/// What this process may do to the key that says which layout the store uses.
/// Read from the `in_place_blobs` bool of `[global]`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(from = "bool")]
pub enum LayoutAccess {
    /// Nothing but read it: a `--dry-run`.
    Read,
    /// Put it back in a store that has switched and lost it.
    #[default]
    Keep,
    /// Also switch a store that has not.
    Switch,
}

impl From<bool> for LayoutAccess {
    fn from(in_place_blobs: bool) -> Self {
        if in_place_blobs {
            Self::Switch
        } else {
            Self::Keep
        }
    }
}

/// The body of [`LAYOUT_KEY`].
#[derive(Debug, Serialize, Deserialize)]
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
        Ok(self.switch.learn(known, self.settings.layout))
    }

    /// Something only the in-place layout has was found in the store, so it has
    /// switched, whatever it said last.
    pub fn met_in_place_layout(&self) {
        self.switch
            .learn(Known::Switched(Instant::now()), self.settings.layout);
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
    /// Writes the key where [`LayoutAccess`] says to.
    async fn settle_switch(&self) -> Result<Option<DateTime<Utc>>, Error> {
        let known = self.switch.known();
        let unreadable = match self.object.get(LAYOUT_KEY).await {
            Ok(body) => match serde_json::from_slice::<Layout>(&body) {
                Ok(layout) => return Ok(Some(layout.switched_at)),
                Err(e) => {
                    warn!("The key '{LAYOUT_KEY}' is unreadable: {e}");
                    true
                }
            },
            Err(StorageError::NotFound) => false,
            Err(e) => return Err(e.into()),
        };
        let now = Utc::now();
        let has_switched = match known {
            Known::Switched(_) => true,
            // It would have been written with the first new key.
            Known::Former { .. } if !unreadable => return Ok(None),
            Known::Former { .. } | Known::Nothing => {
                self.holds_any(OWN_ROOT).await?
                    || self
                        .holds_any(&format!("{LOST_AND_FOUND_PREFIX}/{OWN_ROOT}"))
                        .await?
            }
        };
        match self.settings.layout {
            LayoutAccess::Read => return Ok(has_switched.then_some(now)),
            LayoutAccess::Keep if !has_switched => return Ok(None),
            LayoutAccess::Keep | LayoutAccess::Switch => {}
        }

        if has_switched {
            warn!(
                "Putting back the key '{LAYOUT_KEY}', which this store lost: no `angos scrub` \
                 before 1.15 may run against it"
            );
        }
        // For an empty store too: a process that has yet to hear of the switch
        // may be about to write the first keys of the former layout.
        let body = Bytes::from(serde_json::to_vec(&Layout { switched_at: now })?);
        if unreadable {
            self.object.put(LAYOUT_KEY, body).await?;
        } else {
            // Another process may come first. Its time is earlier then, which
            // only the collector minds, and that asks again.
            self.object.create_if_absent(LAYOUT_KEY, body).await?;
        }
        Ok(Some(now))
    }

    /// Whether a key exists below `prefix`. A page may end before the first
    /// one, which its token says.
    async fn holds_any(&self, prefix: &str) -> Result<bool, Error> {
        let mut token = None;
        loop {
            let page = self.object.list(prefix, 1, token).await?;
            if !page.items.is_empty() {
                return Ok(true);
            }
            token = page.next_token;
            if token.is_none() {
                return Ok(false);
            }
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
    fn learn(&self, learned: Known, access: LayoutAccess) -> bool {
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
            metrics_provider().storage_layout_switched.set(1);
            match access {
                LayoutAccess::Switch => info!("The store keeps blobs in place"),
                LayoutAccess::Read | LayoutAccess::Keep => info!(
                    "The store keeps blobs in place, which nothing undoes: \
                     `[global] in_place_blobs = false` has no effect on it"
                ),
            }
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
    use tokio::join;
    use tokio::sync::Notify;
    use tokio::task::yield_now;
    use tokio::time::{advance, pause, resume};
    use wiremock::matchers::{method, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_s3_client::Backend as S3Client;
    use angos_storage::ObjectStore;
    use angos_storage::s3::Backend as S3Backend;
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

    use super::*;
    use crate::metrics_provider;
    use crate::registry::metadata_store::Settings;
    use crate::registry::s3_connection::S3ConnectionConfig;
    use crate::registry::test_utils::{
        BlobLayout, RegistryTestCase, for_each_backend_in, s3_test_connection,
    };

    fn over(object: Arc<dyn ObjectStore>, layout: LayoutAccess) -> MetadataStore {
        let settings = Settings {
            layout,
            ..Settings::default()
        };
        MetadataStore::new(object, settings)
    }

    /// Another process over the case's store.
    fn process(case: &dyn RegistryTestCase, layout: LayoutAccess) -> MetadataStore {
        over(case.metadata_store().object.clone(), layout)
    }

    async fn put(case: &dyn RegistryTestCase, key: &str, body: &str) {
        let body = Bytes::copy_from_slice(body.as_bytes());
        case.metadata_store().object.put(key, body).await.unwrap();
    }

    async fn put_layout(case: &dyn RegistryTestCase, switched_at: DateTime<Utc>) {
        let body = serde_json::to_string(&Layout { switched_at }).unwrap();
        put(case, LAYOUT_KEY, &body).await;
    }

    async fn stored(case: &dyn RegistryTestCase) -> Option<DateTime<Utc>> {
        match case.metadata_store().object.get(LAYOUT_KEY).await {
            Ok(body) => Some(serde_json::from_slice::<Layout>(&body).unwrap().switched_at),
            Err(StorageError::NotFound) => None,
            Err(e) => panic!("{e}"),
        }
    }

    /// Let `REREAD_AFTER` go by, but only for this process: the S3 client
    /// times out by the same clock.
    async fn wait() {
        pause();
        advance(REREAD_AFTER).await;
        resume();
    }

    /// A rollback to 1.14 stays possible until somebody asks for the switch.
    #[tokio::test]
    async fn only_a_process_told_to_switches_a_store() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            for layout in [LayoutAccess::Read, LayoutAccess::Keep] {
                let store = process(case, layout);
                assert!(!store.switched().await, "{layout:?}");
                assert!(!store.collects().await.unwrap(), "{layout:?}");
                assert_eq!(stored(case).await, None, "{layout:?}");
            }
            // The store is empty, but another process may be about to write to
            // it what the collector must wait for.
            let before = Utc::now();
            let store = process(case, LayoutAccess::Switch);
            assert!(store.switched().await);
            assert!(stored(case).await.unwrap() >= before);
            assert!(!store.collects().await.unwrap());
        })
        .await;
    }

    /// S3 may end a page before its first key, among delete markers.
    #[tokio::test]
    async fn a_proof_of_the_switch_is_found_past_an_empty_page() {
        let page = |prefix: &str, rest: &str| {
            let body = format!(
                "<ListBucketResult><Name>bucket</Name><Prefix>{prefix}/</Prefix>{rest}\
                 </ListBucketResult>"
            );
            ResponseTemplate::new(200).set_body_string(body)
        };
        let server = MockServer::start().await;
        let truncated = "<IsTruncated>true</IsTruncated>\
                         <NextContinuationToken>more</NextContinuationToken>";
        let grant = "<IsTruncated>false</IsTruncated><Contents><Key>v2/own/key</Key>\
                     <LastModified>2026-12-25T00:00:00.000Z</LastModified><Size>0</Size></Contents>";
        for (continued, rest) in [(true, grant), (false, truncated)] {
            let mut list = Mock::given(method("GET")).and(query_param("prefix", "v2/own/"));
            if continued {
                list = list.and(query_param("continuation-token", "more"));
            }
            list.respond_with(page(OWN_ROOT, rest)).mount(&server).await;
        }
        Mock::given(method("GET"))
            .and(query_param("list-type", "2"))
            .respond_with(page("", "<IsTruncated>false</IsTruncated>"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let connection = S3ConnectionConfig {
            endpoint: server.uri(),
            ..s3_test_connection(String::new())
        };
        let client = S3Client::try_new(&connection.to_client_config()).unwrap();
        let object = S3Backend::builder(Arc::new(client)).build();

        let store = over(Arc::new(object), LayoutAccess::Keep);
        assert!(store.switched().await);
    }

    #[tokio::test]
    async fn a_switched_store_binds_every_process_whatever_its_configuration() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let running = process(case, LayoutAccess::Keep);
            assert!(!running.switched().await);
            put_layout(case, Utc::now()).await;

            for layout in [LayoutAccess::Read, LayoutAccess::Keep, LayoutAccess::Switch] {
                assert!(process(case, layout).switched().await, "{layout:?}");
            }
            assert!(!running.switched().await, "asked again too soon");
            wait().await;
            assert!(running.switched().await);

            // A process that meets the new layout first need not wait.
            let meeting = process(case, LayoutAccess::Keep);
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
            let begin = Instant::now();
            while self.count.load(Ordering::SeqCst) < self.held {
                let waited = begin.elapsed();
                assert!(waited < Duration::from_mins(1), "the store was not asked");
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
        (over(hooked, LayoutAccess::Keep), calls)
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

    /// The log need not repeat it each time the store is asked again.
    #[test]
    fn a_switch_is_news_once() {
        metrics_provider::initialize_metrics();
        let switch = Switch(Sender::new(Known::Nothing));
        let mut news = switch.0.subscribe();
        for is_news in [true, false] {
            let learned = Known::Switched(Instant::now());
            assert!(switch.learn(learned, LayoutAccess::Read));
            assert_eq!(news.has_changed().unwrap(), is_news);
            news.mark_unchanged();
        }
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

    /// The collector allows for a time in which others know nothing of the
    /// switch, however long the store took to answer them.
    #[tokio::test]
    async fn an_answer_ages_from_when_the_store_was_asked() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            // The key is not there, and the look for a proof takes its time.
            let (store, calls) = watched(case, 2);
            let meanwhile = async {
                calls.holding().await;
                put_layout(case, Utc::now()).await;
                wait().await;
                calls.go_on.notify_one();
            };
            let (early, ()) = join!(store.switched(), meanwhile);
            assert!(!early);
            assert!(store.switched().await);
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

    /// An older scrub takes the key away. The switch may be a moment old, so
    /// whoever puts it back starts the collector's wait again.
    #[tokio::test]
    async fn a_switched_store_that_lost_its_key_gets_it_back() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            put_layout(case, DateTime::UNIX_EPOCH).await;
            let running = process(case, LayoutAccess::Keep);
            assert!(running.collects().await.unwrap());

            let object = &running.object;
            object.delete(LAYOUT_KEY).await.unwrap();
            let before = Utc::now();
            assert!(!running.collects().await.unwrap());
            assert!(stored(case).await.unwrap() >= before);

            object.delete(LAYOUT_KEY).await.unwrap();
            wait().await;
            assert!(running.switched().await);
            assert!(stored(case).await.unwrap() >= before);

            // A process that starts has only the store to tell.
            let own = format!("{OWN_ROOT}/key");
            for proof in [own.clone(), format!("{LOST_AND_FOUND_PREFIX}/{own}")] {
                put(case, &proof, "").await;
                for (lost, layout) in [
                    (None, LayoutAccess::Read),
                    (None, LayoutAccess::Keep),
                    (Some("{"), LayoutAccess::Read),
                    (Some("{"), LayoutAccess::Keep),
                ] {
                    object.delete(LAYOUT_KEY).await.unwrap();
                    if let Some(body) = lost {
                        put(case, LAYOUT_KEY, body).await;
                    }
                    let started = process(case, layout);
                    let context = format!("{proof}, {lost:?}, {layout:?}");
                    assert!(started.switched().await, "{context}");
                    assert!(!started.collects().await.unwrap(), "{context}");
                    if layout == LayoutAccess::Keep {
                        assert!(stored(case).await.unwrap() >= before, "{context}");
                    } else {
                        let left = object.get(LAYOUT_KEY).await.ok();
                        assert_eq!(left.as_deref(), lost.map(str::as_bytes), "{context}");
                    }
                }
                object.delete(&proof).await.unwrap();
            }

            // Nothing proves that this one switched.
            put(case, LAYOUT_KEY, "{").await;
            let started = process(case, LayoutAccess::Keep);
            assert!(!started.switched().await);
            assert_eq!(object.get(LAYOUT_KEY).await.unwrap(), b"{");
            // Not even to itself, until the first grant does.
            put(case, &own, "").await;
            wait().await;
            assert!(started.switched().await);
        })
        .await;
    }

    #[tokio::test]
    async fn the_collector_waits_for_every_request_of_the_former_layout() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let store = process(case, LayoutAccess::Keep);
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
