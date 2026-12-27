//! Which request may write to an upload next, however suddenly a server dies.
//!
//! The claims of an upload are numbered and taken in order: whoever creates the
//! next key holds it, and nobody else writes to that key any more. So all the
//! requests of an upload agree on one order, and nothing follows the one that
//! closes it. A holder rewrites its claim every few seconds. Once that stops,
//! the next number is there to take, and a holder that comes back goes on only
//! while nobody took it.
//!
//! A holder that was frozen may still write late, whatever its clock tells it.
//! So a claim writes under names of its own, and a progress names only what the
//! claims it builds on wrote.

use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::select;
use tokio::time::{Instant, sleep, sleep_until};
use tracing::{info, warn};
use uuid::Uuid;

use crate::error::Error;
use crate::object::ObjectStore;
use crate::upload_session::Closing;

/// How often a holder shows that it lives.
const PROOF_INTERVAL: Duration = Duration::from_secs(4);
/// How long a holder goes on without a proof that the store took: well below
/// [`WATCH`], so that it pauses before anyone takes it for dead.
const LEASE: Duration = Duration::from_secs(14);
/// How long a claim stays without a proof before its holder counts as dead. Each
/// measures on its own clock.
const WATCH: Duration = Duration::from_secs(20);
const LOOK_INTERVAL: Duration = Duration::from_secs(2);

/// What a claim holds once its holder gave it back.
const RELEASED: &[u8] = b"released";

/// Whether the caller's session still is the one it took the progress from.
pub type IsCurrent<'a> = dyn Fn() -> BoxFuture<'a, Result<bool, Error>> + Send + Sync + 'a;

/// What a claim holds while its holder lives, another each time.
pub fn proof() -> Bytes {
    format!("append {}", Uuid::new_v4().simple()).into()
}

/// The claim of an append, which covers it until its session is stored. Dropped,
/// it stops proving that its holder lives.
#[derive(Debug)]
pub struct Claim {
    key: String,
    /// The key of the claim that would take the place of this one.
    next: String,
    pub number: u64,
    /// Whether an earlier holder died, and may have left anything at all.
    pub after_death: bool,
    /// When the last proof that the store took was sent.
    proved: Instant,
    /// Whether `key` is there, for as long as the upload is.
    stored: bool,
}

impl Claim {
    /// The first claim of an upload, taken at `proved` by other means than
    /// creating its key.
    #[must_use]
    pub fn first(name: impl Fn(u64) -> String, proved: Instant) -> Self {
        Self {
            key: name(0),
            next: name(1),
            number: 0,
            after_death: false,
            proved,
            stored: false,
        }
    }

    /// Takes the first free claim from number `first` on, `name` giving the key
    /// of each. One that is held is watched, unless `current` is `None`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UploadConflict`] when the holder lives, or the upload
    /// went on, was closed or is gone.
    pub async fn take(
        store: &(impl ObjectStore + ?Sized),
        name: impl Fn(u64) -> String + Sync,
        first: u64,
        current: Option<&IsCurrent<'_>>,
    ) -> Result<Self, Error> {
        let taken = take(store, &name, first, &proof(), current).await?;
        Ok(Self {
            key: name(taken.number),
            next: name(taken.number + 1),
            number: taken.number,
            after_death: taken.after_death,
            proved: taken.at,
            stored: true,
        })
    }

    /// Runs `work`, which this claim covers, and proves meanwhile that its
    /// holder lives. Before others may take it for dead, `work` stands still
    /// until the store takes a proof again.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UploadConflict`], and lets `work` go no further, once
    /// another request took the place of this one.
    pub async fn hold<T, E: From<Error>>(
        &mut self,
        store: &(impl ObjectStore + ?Sized),
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let mut work = pin!(work);
        let mut tried = self.proved;
        loop {
            self.confirm(store).await?;
            tried = tried.max(self.proved);
            let prove = async {
                sleep_until(tried + PROOF_INTERVAL).await;
                let at = Instant::now();
                (at, store.put_volatile(&self.key, proof()).await)
            };
            select! {
                // The clock comes first, for it may have jumped since.
                biased;
                () = sleep_until(self.proved + LEASE) => {}
                (at, proved) = prove => {
                    match proved {
                        Ok(()) => (self.proved, self.stored) = (at, true),
                        Err(e) => warn!("Failed to refresh upload claim '{}': {e}", self.key),
                    }
                    tried = at;
                }
                done = &mut work => return done,
            }
        }
    }

    /// Makes sure that nobody took the place of this request yet, nor will in the
    /// next few seconds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UploadConflict`] when somebody did, or the upload is gone.
    async fn confirm(&mut self, store: &(impl ObjectStore + ?Sized)) -> Result<(), Error> {
        if self.is_live() {
            return Ok(());
        }
        // The claims of those that finished the upload may be gone with it.
        if self.stored && !store.exists(&self.key).await? {
            return Err(Error::UploadConflict);
        }
        let at = Instant::now();
        store.put_volatile(&self.key, proof()).await?;
        // One that looked right before the proof came is about to take over.
        sleep(LOOK_INTERVAL).await;
        if store.exists(&self.next).await? {
            return Err(Error::UploadConflict);
        }
        (self.proved, self.stored) = (at, true);
        Ok(())
    }

    /// Whether nobody takes the holder for dead yet.
    fn is_live(&self) -> bool {
        self.proved.elapsed() < LEASE
    }

    /// Gives the claim back, best effort, when its holder writes no more.
    pub async fn release(self, store: &(impl ObjectStore + ?Sized)) {
        if self.is_live() {
            let released = Bytes::from_static(RELEASED);
            let _ = store.put(&self.key, released).await;
        }
    }
}

/// The claim a request got.
#[derive(Debug)]
pub struct Taken {
    pub number: u64,
    /// When its creation was asked for.
    pub at: Instant,
    /// Whether an earlier holder died, and may have left anything at all.
    pub after_death: bool,
    /// Whether an earlier run of the same request got it.
    pub again: bool,
}

/// Creates the first free claim from number `first` on with `content`, which no
/// other request writes. See [`Claim::take`].
pub async fn take(
    store: &(impl ObjectStore + ?Sized),
    name: &(impl Fn(u64) -> String + Sync),
    first: u64,
    content: &Bytes,
    current: Option<&IsCurrent<'_>>,
) -> Result<Taken, Error> {
    let mut number = first;
    let mut after_death = false;
    loop {
        let key = name(number);
        let taken = Taken {
            number,
            at: Instant::now(),
            after_death,
            again: false,
        };
        let held = match store.create_if_absent(&key, content.clone()).await {
            Ok(true) => return Ok(taken),
            // Even after an error: the store may have applied it and the answer
            // got lost.
            created => match (store.get(&key).await, created) {
                (Ok(held), _) => held,
                // Deleted with the whole upload.
                (Err(Error::NotFound), Ok(_)) => return Err(Error::UploadConflict),
                (_, Err(e)) | (Err(e), _) => return Err(e),
            },
        };
        if held == *content {
            return Ok(Taken {
                again: true,
                ..taken
            });
        }
        if held != RELEASED {
            if Closing::closes(&held) {
                return Err(Error::UploadConflict);
            }
            let Some(current) = current else {
                return Err(Error::UploadConflict);
            };
            // Only the last one can have a holder.
            if !store.exists(&name(number + 1)).await?
                && !is_dead(store, &key, &held, current).await?
            {
                continue;
            }
            after_death = true;
        }
        number += 1;
    }
}

/// Watches the claim at `key`, seen to hold `held`: `true` once its holder gave
/// no sign of life for long enough, `false` when it gave the claim back.
async fn is_dead(
    store: &(impl ObjectStore + ?Sized),
    key: &str,
    held: &[u8],
    current: &IsCurrent<'_>,
) -> Result<bool, Error> {
    let start = Instant::now();
    let mut looked = start;
    loop {
        // A holder that did its work stores its session, which ends the wait too.
        if !current().await? {
            return Err(Error::UploadConflict);
        }
        if looked - start >= WATCH {
            info!("Taking over upload claim '{key}': its holder is gone");
            return Ok(true);
        }
        sleep(LOOK_INTERVAL).await;
        looked = Instant::now();
        match store.get(key).await {
            Ok(now) if now == held => {}
            Ok(now) if now == RELEASED => return Ok(false),
            // Proven again, or deleted with the whole upload.
            Ok(_) | Err(Error::NotFound) => return Err(Error::UploadConflict),
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use futures_util::FutureExt;
    use futures_util::future::{join_all, ready};
    use tokio::join;
    use tokio::sync::Notify;
    use tokio::task::yield_now;
    use tokio::time::{advance, timeout};

    use super::*;
    use crate::test_util::{HookedStore, MemoryStore, StoreHook, StoreOp};

    fn name(number: u64) -> String {
        format!("claim.{number}")
    }

    /// Takes the next claim for a session that did not go on.
    async fn next(store: &impl ObjectStore) -> Result<Claim, Error> {
        let current = || ready(Ok(true)).boxed();
        Claim::take(store, name, 0, Some(&current)).await
    }

    /// Work of a holder that never fails by itself.
    async fn working<T>(work: impl Future<Output = T>) -> Result<T, Error> {
        Ok(work.await)
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_without_a_holder_is_taken_over() {
        // Those of the builds before claims were refreshed too.
        for held in [&b""[..], b"append 0193", &proof()] {
            let store = MemoryStore::default();
            let left = Bytes::copy_from_slice(held);
            store.put(&name(0), left.clone()).await.unwrap();

            let start = Instant::now();
            let claim = next(&store).await.unwrap();
            assert_eq!((claim.number, claim.after_death), (1, true));
            let waited = start.elapsed();
            assert!(
                (WATCH..WATCH + LOOK_INTERVAL * 2).contains(&waited),
                "{held:?}: {waited:?}"
            );
            assert_eq!(store.get(&name(0)).await.unwrap(), left);

            // Nor does another one wait for the first holder again.
            drop(claim);
            let start = Instant::now();
            assert_eq!(next(&store).await.unwrap().number, 2);
            let waited = start.elapsed();
            assert!(waited < WATCH + LOOK_INTERVAL * 2, "{held:?}: {waited:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_holder_at_work_keeps_its_claim() {
        let store = MemoryStore::default();
        let mut claim = next(&store).await.unwrap();
        assert!(!claim.after_death);
        let work = claim.hold(&store, working(sleep(Duration::from_secs(600))));
        let others = async {
            for _ in 0..20 {
                assert_eq!(next(&store).await.unwrap_err(), Error::UploadConflict);
            }
        };
        let (worked, ()) = join!(work, others);
        worked.unwrap();
        assert!(!store.exists(&name(1)).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_given_back_is_taken_at_once() {
        let store = MemoryStore::default();
        next(&store).await.unwrap().release(&store).await;
        let start = Instant::now();
        let claim = next(&store).await.unwrap();
        assert_eq!((claim.number, claim.after_death), (1, false));

        // While others watch it, too.
        let release = async {
            sleep(WATCH / 2).await;
            claim.release(&store).await;
        };
        let (watching, ()) = join!(next(&store), release);
        let claim = watching.unwrap();
        assert_eq!((claim.number, claim.after_death), (2, false));
        let waited = start.elapsed();
        assert!(waited < WATCH, "{waited:?}");

        // One that went with its upload is not made again.
        let delete = async {
            sleep(WATCH / 2).await;
            store.delete(&claim.key).await.unwrap();
        };
        let (watching, ()) = join!(next(&store), delete);
        assert_eq!(watching.unwrap_err(), Error::UploadConflict);
        assert!(!store.exists(&name(2)).await.unwrap());
    }

    /// Deletes a claim right before it is read.
    struct GoesWithItsUpload(Arc<MemoryStore>);

    #[async_trait]
    impl StoreHook for GoesWithItsUpload {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), Error> {
            match op {
                StoreOp::Get { key } => self.0.delete(key).await,
                _ => Ok(()),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_that_went_with_its_upload_has_no_successor() {
        let store = Arc::new(MemoryStore::default());
        drop(next(store.as_ref()).await.unwrap());
        let hooked = HookedStore::new(store.clone(), GoesWithItsUpload(store.clone()));
        assert_eq!(next(&hooked).await.unwrap_err(), Error::UploadConflict);
        assert!(!store.exists(&name(1)).await.unwrap());
    }

    /// Its holder may just have ended its work.
    #[tokio::test(start_paused = true)]
    async fn a_session_that_went_on_is_a_conflict() {
        let store = MemoryStore::default();
        drop(next(&store).await.unwrap());
        for looks in [0, 1, 10] {
            let looked = AtomicUsize::new(0);
            let current = || ready(Ok(looked.fetch_add(1, Ordering::SeqCst) < looks)).boxed();
            let taken = Claim::take(&store, name, 0, Some(&current)).await;
            assert_eq!(taken.unwrap_err(), Error::UploadConflict, "{looks}");
        }
        assert!(!store.exists(&name(1)).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn one_of_many_takes_over() {
        let store = MemoryStore::default();
        drop(next(&store).await.unwrap());
        let takeovers = (0..5).map(|_| async {
            let mut claim = next(&store).await?;
            claim
                .hold(&store, working(sleep(Duration::from_secs(60))))
                .await
        });
        let taken = join_all(takeovers).await;
        assert_eq!(taken.iter().filter(|taken| taken.is_ok()).count(), 1);
    }

    /// After a freeze it must not write what comes next, unless nobody missed it.
    #[tokio::test(start_paused = true)]
    async fn a_holder_that_slept_goes_on_unless_it_was_replaced() {
        for (replaced, finished) in [(false, false), (true, false), (true, true)] {
            let store = MemoryStore::default();
            let mut claim = next(&store).await.unwrap();
            // Done the next time anything looks at it.
            let mut held = Box::pin(claim.hold(&store, working(yield_now())));
            assert!(held.as_mut().now_or_never().is_none());

            advance(WATCH).await;
            if replaced {
                assert!(next(&store).await.unwrap().after_death);
                if finished {
                    store.delete(&name(0)).await.unwrap();
                    store.delete(&name(1)).await.unwrap();
                }
                assert_eq!(held.as_mut().await, Err(Error::UploadConflict));
                drop(held);
                assert!(!claim.is_live());
                let last = store.get(&name(0)).await;
                claim.release(&store).await;
                assert_eq!(store.get(&name(0)).await, last);
            } else {
                assert_eq!(held.as_mut().await, Ok(()));
                drop(held);
                assert!(claim.is_live());
            }
        }

        // One that was taken without its key may go on before that is there.
        let store = MemoryStore::default();
        let mut claim = Claim::first(name, Instant::now());
        advance(WATCH).await;
        claim.confirm(&store).await.unwrap();
        assert!(claim.is_live() && store.exists(&name(0)).await.unwrap());
    }

    /// Tells of the write of claim 1, and lets it wait.
    struct AboutToTakeOver(Arc<Notify>);

    #[async_trait]
    impl StoreHook for AboutToTakeOver {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), Error> {
            if op.writes() && op.target() == Some(name(1).as_str()) {
                self.0.notify_one();
                sleep(LOOK_INTERVAL / 2).await;
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_holder_that_comes_back_right_when_it_is_replaced_goes_no_further() {
        let written = Arc::new(Notify::new());
        let hook = AboutToTakeOver(Arc::clone(&written));
        let store = HookedStore::new(Arc::new(MemoryStore::default()), hook);
        let mut claim = next(&store).await.unwrap();
        let comes_back = async {
            written.notified().await;
            claim.confirm(&store).await
        };
        let (took_over, came_back) = join!(next(&store), comes_back);
        assert!(took_over.unwrap().after_death);
        assert_eq!(came_back, Err(Error::UploadConflict));
    }

    /// Refuses every write once it is told to.
    struct ReadOnly(Arc<AtomicBool>);

    #[async_trait]
    impl StoreHook for ReadOnly {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), Error> {
            if op.writes() && self.0.load(Ordering::SeqCst) {
                return Err(Error::Backend("read only".to_string()));
            }
            Ok(())
        }
    }

    /// Others take it for dead soon.
    #[tokio::test(start_paused = true)]
    async fn a_holder_that_cannot_prove_it_lives_stops() {
        let read_only = Arc::new(AtomicBool::new(false));
        let hook = ReadOnly(Arc::clone(&read_only));
        let store = HookedStore::new(Arc::new(MemoryStore::default()), hook);
        let mut claim = next(&store).await.unwrap();
        let hour = Duration::from_secs(3600);
        let held = timeout(hour, claim.hold(&store, working(pending::<()>())));
        let fails = async {
            sleep(hour / 2).await;
            read_only.store(true, Ordering::SeqCst);
            Instant::now()
        };
        let ((held, stopped), failed) = join!(async { (held.await, Instant::now()) }, fails);
        let held = held.expect("it must stop");
        assert_eq!(held, Err(Error::Backend("read only".to_string())));
        let went_on = stopped - failed;
        assert!(went_on <= LEASE, "{went_on:?}");
    }
}
