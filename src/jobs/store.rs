//! [`JobStore`]: durable job-queue storage, producer, and consumer over the
//! shared object store.
//!
//! Every mutation is an ordered sequence of idempotent object writes: enqueue
//! dedup and claims rest on atomic `create_if_absent` (degrading to advisory
//! put-settle-verify claims where the backend cannot enforce it), and each
//! crash window re-runs work instead of losing it.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::TryStreamExt;
use serde::de::{DeserializeOwned, Error as DeError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval, sleep};
use tokio::{select, spawn};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use uuid::Uuid;

use angos_backoff::{Backoff, jitter_below};
use angos_storage::{Error as StorageError, ObjectStore, Page};

use crate::jobs::{JobState, Queue};
use crate::metrics_provider::metrics_provider;
use crate::registry::Error as RegistryError;
use crate::registry::metadata_store::MetadataStore;

pub const JOBS_ROOT: &str = "_jobs";

fn job_pending_dir(queue: &str) -> String {
    format!("{JOBS_ROOT}/pending/{queue}")
}

pub fn job_pending_path(queue: &str, id: &str) -> String {
    format!("{JOBS_ROOT}/pending/{queue}/{id}.json")
}

fn job_failed_dir(queue: &str) -> String {
    format!("{JOBS_ROOT}/failed/{queue}")
}

pub fn job_failed_path(queue: &str, id: &str) -> String {
    format!("{JOBS_ROOT}/failed/{queue}/{id}.json")
}

/// Path to the `lock_key` to `storage_key` dedup index file, read for an O(1)
/// lookup instead of scanning every pending body. Index and claim files are
/// named by the key's hex SHA-256, so a key built from the longest namespace
/// and tag still fits one file name.
pub fn job_lock_key_index_path(queue: &str, lock_key: &LockKey) -> String {
    format!(
        "{JOBS_ROOT}/index/{queue}/{}.json",
        hex::encode(Sha256::digest(lock_key.as_str()))
    )
}

/// Path of the claim key serialising execution of one `lock_key` across
/// workers: created with `create_if_absent`, leased, refreshed by the holder,
/// and deleted on release; a lapsed lease is taken over by deletion.
fn job_claim_path(lock_key: &LockKey) -> String {
    format!(
        "{JOBS_ROOT}/claims/{}.json",
        hex::encode(Sha256::digest(lock_key.as_str()))
    )
}

/// A job's per-key serialization token: at most one worker executes a given
/// lock key at a time. Valid keys are non-empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
#[serde(try_from = "String")]
pub struct LockKey(String);

impl LockKey {
    /// # Errors
    ///
    /// Returns [`Error::InvalidLockKey`] when `key` is empty.
    pub fn try_new(key: &str) -> Result<Self, Error> {
        Self::try_from(key.to_owned())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for LockKey {
    type Error = Error;

    fn try_from(key: String) -> Result<Self, Error> {
        if key.is_empty() {
            return Err(Error::InvalidLockKey("lock key is empty".to_string()));
        }
        Ok(Self(key))
    }
}

impl Serialize for LockKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl fmt::Display for LockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("job queue initialization failed: {0}")]
    Initialization(String),
    #[error("storage error: {0}")]
    Storage(String),
    /// A handler failed to do its work, kept distinct from [`Self::Storage`] so
    /// a handler fault is not mislabelled as a queue storage error.
    #[error("job execution failed: {0}")]
    Execution(String),
    #[error("invalid lock key: {0}")]
    InvalidLockKey(String),
    #[error("not found")]
    NotFound,
    /// A stored record's body will not deserialize, kept distinct from
    /// [`Self::Storage`] so one poison object is skipped instead of aborting the
    /// scan: it will not fix itself, where a transient fault must stop the scan.
    #[error("corrupt record: {0}")]
    Corrupt(String),
    /// The job can never succeed; the runner dead-letters it on the spot
    /// instead of burning its retry budget.
    #[error("terminal failure: {0}")]
    Terminal(String),
    /// The job cannot start yet; the runner puts it back without spending an
    /// attempt.
    #[error("deferred: {0}")]
    Deferred(String),
}

/// A registry outcome as a job failure: an authorization denial cannot change,
/// so it dead-letters on the spot; anything else is retried.
impl From<RegistryError> for Error {
    fn from(error: RegistryError) -> Self {
        match error {
            RegistryError::Denied(msg) => Error::Terminal(msg),
            other => Error::Execution(other.to_string()),
        }
    }
}

impl From<StorageError> for Error {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::NotFound => Error::NotFound,
            StorageError::Backend(msg) => Error::Storage(msg),
            conflict @ StorageError::UploadConflict => Error::Storage(conflict.to_string()),
        }
    }
}

/// How claim keys serialise workers on this backend, per
/// [`ensure_claim_support`]'s startup probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimMode {
    /// The backend's `create_if_absent` is honest: one atomic create wins.
    Atomic,
    /// The backend cannot enforce the atomic create; claims fall back to a
    /// put-settle-verify sequence that admits transient claim races.
    Advisory,
}

/// Probe claim serialisation by creating a scratch key twice: a backend whose
/// second create fails is [`ClaimMode::Atomic`], one that accepts it degrades to
/// [`ClaimMode::Advisory`], since claims are an efficiency mechanism and
/// correctness rests on handler idempotency. Probe IO errors fail startup.
pub async fn ensure_claim_support(metadata_store: &MetadataStore) -> Result<ClaimMode, Error> {
    let store = metadata_store.object_store();
    let key = format!("{JOBS_ROOT}/claims/.probe-{}", Uuid::new_v4());
    let first = store
        .create_if_absent(&key, Bytes::from_static(b"probe"))
        .await;
    let second = store
        .create_if_absent(&key, Bytes::from_static(b"probe"))
        .await;
    let _ = store.delete(&key).await;
    match (first, second) {
        (Ok(true), Ok(false)) => Ok(ClaimMode::Atomic),
        (Ok(_), Ok(_)) => {
            warn!(
                "job queue: the metadata store's backend did not enforce atomic \
                 create-if-absent; falling back to advisory claims: claim races admit \
                 multiple workers, so idempotent jobs may execute more than once until \
                 the losing claimants self-cancel within a refresh period"
            );
            Ok(ClaimMode::Advisory)
        }
        (Err(e), _) | (_, Err(e)) => Err(Error::Storage(format!(
            "[global.job_queue] claim-support probe failed: {e}"
        ))),
    }
}

/// Job-queue tunables. `[global.job_queue]` does not change durability (jobs
/// persist under the store's `_jobs/` prefix either way); it switches draining
/// to separate `angos worker` processes and enables the queue-depth gauge.
#[derive(Clone, Debug, Deserialize)]
pub struct JobQueueConfig {
    /// Lease on a job claim, in seconds: a crashed worker's jobs are taken over
    /// after this long, and the holder refreshes at a third of it.
    #[serde(
        default = "default_claim_ttl_secs",
        deserialize_with = "at_least::<_, { MIN_CLAIM_TTL_SECS }>"
    )]
    pub claim_ttl_secs: u64,
    #[serde(
        default = "default_pending_refresh_interval_secs",
        deserialize_with = "at_least::<_, { MIN_PENDING_REFRESH_INTERVAL_SECS }>"
    )]
    pub pending_refresh_interval_secs: u64,
    #[serde(default = "default_pending_ready_horizon_secs")]
    pub pending_ready_horizon_secs: u64,
    #[serde(default = "default_job_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_retry_backoff_min_ms")]
    pub retry_backoff_min_ms: u64,
    #[serde(default = "default_retry_backoff_max_ms")]
    pub retry_backoff_max_ms: u64,
}

impl Default for JobQueueConfig {
    fn default() -> Self {
        Self {
            claim_ttl_secs: default_claim_ttl_secs(),
            pending_refresh_interval_secs: default_pending_refresh_interval_secs(),
            pending_ready_horizon_secs: default_pending_ready_horizon_secs(),
            max_attempts: default_job_max_attempts(),
            retry_backoff_min_ms: default_retry_backoff_min_ms(),
            retry_backoff_max_ms: default_retry_backoff_max_ms(),
        }
    }
}

fn default_job_max_attempts() -> u32 {
    5
}

fn default_retry_backoff_min_ms() -> u64 {
    100
}

fn default_retry_backoff_max_ms() -> u64 {
    300_000
}

fn default_claim_ttl_secs() -> u64 {
    60
}

/// Floor on `claim_ttl_secs`. The holder refreshes at a third of the lease,
/// so a shorter lease lapses before its first refresh can land.
const MIN_CLAIM_TTL_SECS: u64 = 3;

/// Floor on `pending_refresh_interval_secs`: sub-5s ticks induce LIST storms
/// when several server replicas refresh in parallel.
const MIN_PENDING_REFRESH_INTERVAL_SECS: u64 = 5;

fn at_least<'de, D: Deserializer<'de>, const MIN: u64>(deserializer: D) -> Result<u64, D::Error> {
    let value = u64::deserialize(deserializer)?;
    if value < MIN {
        return Err(DeError::custom(format!("must be at least {MIN}")));
    }
    Ok(value)
}

fn default_pending_refresh_interval_secs() -> u64 {
    15
}

fn default_pending_ready_horizon_secs() -> u64 {
    600
}

/// Envelope that travels through the queue, with an untyped `payload` handlers
/// deserialize into a concrete type.
///
/// `not_before` is not a field: it is encoded in the storage key by
/// [`make_storage_key`], so the claim loop decides readiness from a LIST result
/// alone.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobEnvelope {
    pub id: String,
    pub queue: Queue,
    /// Job type identifier (e.g. `"cache.fetch_blob"`); handlers reject
    /// envelopes whose `kind` they do not recognize.
    pub kind: String,
    pub lock_key: LockKey,
    pub created_at: DateTime<Utc>,
    pub attempts: u32,
    /// Retry budget, `None` until [`JobStore::enqueue`] stamps the queue's
    /// configured one so a caller can pin its own, zero included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    pub payload: Value,
}

impl JobEnvelope {
    /// Build an envelope with a new UUID v4 and a JSON-serialized payload.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] when `lock_key` is invalid or the payload cannot be
    /// serialized.
    pub fn try_new<P: Serialize>(
        queue: Queue,
        kind: &str,
        lock_key: &str,
        payload: &P,
    ) -> Result<Self, Error> {
        Ok(Self {
            id: Uuid::new_v4().to_string(),
            queue,
            kind: kind.to_owned(),
            lock_key: LockKey::try_new(lock_key)?,
            created_at: Utc::now(),
            attempts: 0,
            max_attempts: None,
            payload: serde_json::to_value(payload).map_err(|e| Error::Execution(e.to_string()))?,
        })
    }

    /// [`Self::try_new`] for a job that never coalesces into another. Its id is its
    /// lock key, so it needs no dedup index.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] when the payload cannot be serialized.
    pub fn try_new_standalone<P: Serialize>(
        queue: Queue,
        kind: &str,
        payload: &P,
    ) -> Result<Self, Error> {
        let id = Uuid::new_v4().to_string();
        Ok(Self {
            id: id.clone(),
            ..Self::try_new(queue, kind, &id, payload)?
        })
    }

    /// Whether another job may carry the same lock key, which the dedup index
    /// then tells of.
    #[must_use]
    pub fn is_indexed(&self) -> bool {
        self.lock_key.as_str() != self.id
    }

    /// The payload, for a handler accepting `kinds`. Neither a foreign kind nor
    /// a payload that does not decode can change on retry, so both are
    /// terminal.
    pub fn payload<T: DeserializeOwned>(&self, kinds: &[&str]) -> Result<T, Error> {
        if !kinds.contains(&self.kind.as_str()) {
            return Err(Error::Terminal(format!(
                "unsupported job kind '{}'; expected one of {kinds:?}",
                self.kind
            )));
        }
        serde_json::from_value(self.payload.clone())
            .map_err(|e| Error::Terminal(format!("failed to deserialize job payload: {e}")))
    }
}

/// Width of the hex unix-millis prefix in a storage key. 16 hex chars cover
/// `u64::MAX` milliseconds, so the prefix is fixed-width and lexicographic sort
/// always matches time order.
const STORAGE_KEY_PREFIX_LEN: usize = 16;

/// Build a storage key encoding `not_before` as a sortable hex unix-millis
/// prefix followed by `-<id>`, so a lexicographic listing returns ready
/// envelopes first and the claim loop stops at the first prefix in the future.
/// Pre-1970 timestamps clamp to 0.
fn make_storage_key(not_before: DateTime<Utc>, id: &str) -> String {
    let millis = u64::try_from(not_before.timestamp_millis()).unwrap_or(0);
    format!("{millis:016x}-{id}")
}

/// Parse the `not_before` instant encoded in a storage-key prefix, `None` for a
/// malformed key.
pub fn parse_not_before(storage_key: &str) -> Option<DateTime<Utc>> {
    let bytes = storage_key.as_bytes();
    if bytes.len() <= STORAGE_KEY_PREFIX_LEN || bytes[STORAGE_KEY_PREFIX_LEN] != b'-' {
        return None;
    }
    let hex = &storage_key[..STORAGE_KEY_PREFIX_LEN];
    let millis = u64::from_str_radix(hex, 16).ok()?;
    DateTime::<Utc>::from_timestamp_millis(i64::try_from(millis).ok()?)
}

/// On-disk shape of the per-`lock_key` dedup index file, holding the
/// `storage_key` of the most-recent pending file for that key.
///
/// The index is best-effort: a crash before it is written costs a missed dedup,
/// and a crash that leaves it orphaned is self-healed by the next enqueue, which
/// sees the pending file absent.
#[derive(Debug, Serialize, Deserialize)]
pub struct LockKeyIndex {
    pub storage_key: String,
}

fn serialize_lock_key_index(storage_key: &str) -> Result<Bytes, Error> {
    serde_json::to_vec(&LockKeyIndex {
        storage_key: storage_key.to_string(),
    })
    .map(Bytes::from)
    .map_err(|e| Error::Storage(format!("failed to serialize lock-key index: {e}")))
}

fn envelope_body(envelope: &JobEnvelope) -> Result<Bytes, Error> {
    serde_json::to_vec(envelope)
        .map(Bytes::from)
        .map_err(|e| Error::Storage(format!("envelope serialization failed: {e}")))
}

fn parse_lock_key_index(bytes: &[u8]) -> Result<LockKeyIndex, Error> {
    serde_json::from_slice(bytes)
        .map_err(|e| Error::Storage(format!("failed to parse lock-key index: {e}")))
}

/// On-disk shape of a dead-letter record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterRecord {
    #[serde(flatten)]
    pub envelope: JobEnvelope,
    pub last_error: String,
    pub failed_at: DateTime<Utc>,
}

/// Executor for a single job kind: `Ok(())` reports success, `Err` fails the
/// job over to the retry/dead-letter policy.
///
/// # Idempotency
///
/// Handlers MUST be idempotent: a lost claim or a crash between execution and
/// cleanup re-runs the job, so a duplicate run is possible but a lost job is not.
#[async_trait]
pub trait JobHandler: Send + Sync {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), Error>;
}

/// Maximum number of pending envelopes inspected per scan; deeper queues rely on
/// claim serialization, which is the actual correctness primitive.
const MAX_SCAN: u16 = 1000;

/// Width of the queue head a claim starts from at a random offset, sized above
/// the claim loops of several replicas so they rarely pick the same job.
const CLAIM_SPREAD: usize = 64;

/// How long the loops of a process work off one listing of the gc queue. A job
/// that another server queued and left behind waits for the next one.
const GC_LISTING_LIFETIME: Duration = Duration::from_secs(30);

/// How many due jobs a listing must still have to be given up for a new one
/// where another server works on them too. S3 charges a listing like twelve reads.
const WORTH_A_LISTING: usize = 12;

/// Cap on the pending/failed gauges. The gauge feeds autoscaling, which needs
/// only ordinal granularity at high depth, and the cap bounds S3 `LIST` cost per
/// refresh tick; read the cap value as "at least this many".
const MAX_REPORTED_PENDING: u64 = 10_000;

/// Advisory-claim settle floor: how long a racing claimant's PUT gets to land
/// before the verify read decides the winner.
const ADVISORY_SETTLE_BASE_MS: u64 = 100;

/// Upper bound on the random extra settle, decorrelating claimants that PUT in
/// the same instant so their verify reads do not tie.
const ADVISORY_SETTLE_JITTER_MS: u64 = 200;

/// Wait before a deferred job is claimable again, so a job that cannot start
/// yet is not reclaimed in a hot loop.
const DEFER_DELAY: Duration = Duration::from_secs(1);

/// Wait after consecutive failed claims. It stays apart from the retry
/// backoff, whose ceiling of minutes would idle the loops long after a brief
/// storage outage.
const CLAIM_ERROR_BACKOFF: Backoff =
    Backoff::exponential(Duration::from_millis(100), Duration::from_secs(10));

/// The stored body of a claim key.
#[derive(Serialize, Deserialize)]
struct ClaimRecord {
    instance: String,
    expires_at: DateTime<Utc>,
}

/// A fresh claim record for `instance`: its expiry and the bytes to store.
fn claim_body(instance: &str, claim_ttl_secs: i64) -> Result<(DateTime<Utc>, Bytes), Error> {
    let record = ClaimRecord {
        instance: instance.to_string(),
        expires_at: Utc::now() + ChronoDuration::seconds(claim_ttl_secs),
    };
    let body = serde_json::to_vec(&record)
        .map_err(|e| Error::Storage(format!("claim serialization failed: {e}")))?;
    Ok((record.expires_at, Bytes::from(body)))
}

/// A held claim: the key, the instance token proving ownership, the token the
/// refresh task raises when the claim is lost, the refresh task itself, and the
/// local reservation of the job's pending key, see [`JobStore::in_flight`].
pub struct JobClaim {
    key: String,
    instance: String,
    lost: CancellationToken,
    refresher: JoinHandle<()>,
    _reservation: Arc<()>,
    /// Won over a lapsed holder's record, whose run never finished.
    taken_over: bool,
}

impl Drop for JobClaim {
    fn drop(&mut self) {
        self.refresher.abort();
    }
}

/// A job claimed by a worker, ready to execute. `storage_key` identifies the
/// pending file the envelope came from so `complete`/`fail` can delete or
/// rewrite it, and the claim is released by those same calls.
pub struct ClaimedJob {
    pub envelope: JobEnvelope,
    pub storage_key: String,
    claim: JobClaim,
}

impl ClaimedJob {
    /// Cancelled the moment the claim's lease is lost, so the runner can abort a
    /// handler mid-execution.
    pub fn lock_lost(&self) -> CancellationToken {
        self.claim.lost.clone()
    }
}

pub enum FailOutcome {
    Retried { next_at: DateTime<Utc> },
    MovedToDeadLetter,
}

/// Outcome of [`JobStore::complete`]. A cleanup failure is not surfaced as an
/// error: the job is failed over instead, so a persistently failing cleanup
/// cannot leave the pending file re-claimable in a hot loop.
pub enum CompleteOutcome {
    Completed,
    /// The cleanup failed and the job was failed over via [`JobStore::fail`].
    FailedOver(FailOutcome),
}

/// Outcome of one `claim_one` attempt. When nothing was claimed, `next_ready`
/// carries the soonest `not_before` seen so the caller can sleep until then
/// instead of polling through unchanged backed-off envelopes.
pub struct ClaimOutcome {
    pub claimed: Option<ClaimedJob>,
    pub next_ready: Option<DateTime<Utc>>,
}

impl ClaimOutcome {
    /// How long to idle before the next `claim_one`: the soonest `not_before`,
    /// clamped to `[poll_interval, max(poll_interval, 1 min)]` so the worker
    /// still picks up newly-enqueued ready jobs promptly.
    pub fn idle_sleep(&self, poll_interval: Duration) -> Duration {
        let max_sleep = poll_interval.max(Duration::from_mins(1));
        self.next_ready.map_or(poll_interval, |t| {
            (t - Utc::now())
                .to_std()
                .unwrap_or_default()
                .clamp(poll_interval, max_sleep)
        })
    }
}

/// Job-queue producer (`enqueue`), consumer (`claim_one` / `complete` / `fail`),
/// and storage primitives.
///
/// All writes go straight to the `ObjectStore`: atomicity rests on
/// `create_if_absent` for dedup and claims, and on ordered idempotent writes
/// everywhere else.
pub struct JobStore {
    store: Arc<dyn ObjectStore>,
    worker_id: String,
    claim_mode: ClaimMode,
    retry_backoff: Backoff,
    consecutive_claim_errors: AtomicU32,
    max_attempts: u32,
    /// Claim-lease seconds, clamped at construction so chrono arithmetic on it
    /// cannot overflow.
    claim_ttl_secs: i64,
    /// The pending keys that a local loop holds, each for as long as the `Arc`
    /// of its reservation lives. Without it every loop walks the same queue
    /// head, paying a body read and a failed claim per job a sibling holds.
    in_flight: Mutex<HashMap<String, Weak<()>>>,
    gc_listing: Mutex<GcListing>,
    wakers: QueueWakers,
}

/// What the claim loops of this process have yet to take of the last listing of
/// the gc queue. They share it because the queue holds a day of jobs due later,
/// which a listing on a filesystem reads all.
#[derive(Default)]
struct GcListing {
    /// In the order they are due.
    keys: VecDeque<String>,
    listed_at: Option<Instant>,
    /// Given up because another server works on the same jobs.
    contended: bool,
}

impl GcListing {
    fn due(&self, now: DateTime<Utc>) -> usize {
        self.keys
            .partition_point(|key| parse_not_before(key).is_some_and(|due| due <= now))
    }
}

/// A wake signal per queue for this process's idle claim loops. `notify_one`
/// keeps a permit while no loop waits, so an enqueue landing between a loop's
/// poll and its wait is not lost.
#[derive(Default)]
struct QueueWakers {
    cache: Notify,
    replication: Notify,
    scan: Notify,
    index: Notify,
    gc: Notify,
}

impl JobStore {
    /// Construct a `JobStore` over the metadata store's backend, which the
    /// queue always shares, with the default queue tunables. `worker_id` is a
    /// structured-log tag (empty for producer-only instances) and `claim_mode`
    /// comes from [`ensure_claim_support`].
    pub fn new(metadata_store: &MetadataStore, worker_id: &str, claim_mode: ClaimMode) -> Self {
        Self::with_retry_policy(
            metadata_store,
            worker_id,
            claim_mode,
            &JobQueueConfig::default(),
        )
    }

    /// [`Self::new`] with the operator-configured retry budget, backoff bounds
    /// and claim lease.
    pub fn with_retry_policy(
        metadata_store: &MetadataStore,
        worker_id: &str,
        claim_mode: ClaimMode,
        retry: &JobQueueConfig,
    ) -> Self {
        Self {
            store: metadata_store.object_store().clone(),
            worker_id: worker_id.to_owned(),
            claim_mode,
            retry_backoff: Backoff::exponential(
                Duration::from_millis(retry.retry_backoff_min_ms),
                Duration::from_millis(retry.retry_backoff_max_ms),
            ),
            consecutive_claim_errors: AtomicU32::new(0),
            max_attempts: retry.max_attempts,
            claim_ttl_secs: i64::try_from(retry.claim_ttl_secs)
                .unwrap_or(i64::MAX)
                .clamp(1, 86_400),
            in_flight: Mutex::default(),
            gc_listing: Mutex::default(),
            wakers: QueueWakers::default(),
        }
    }

    /// Signalled when this process queues claimable work on `queue`; another
    /// process's enqueue is only seen by the next poll.
    pub fn waker(&self, queue: Queue) -> &Notify {
        match queue {
            Queue::Cache => &self.wakers.cache,
            Queue::Replication => &self.wakers.replication,
            Queue::Scan => &self.wakers.scan,
            Queue::Index => &self.wakers.index,
            Queue::Gc => &self.wakers.gc,
        }
    }

    /// List up to `n` pending storage keys in ascending (readiness) order.
    pub async fn list_pending(&self, queue: Queue, n: u16) -> Result<Vec<String>, Error> {
        let prefix = job_pending_dir(queue.as_str());
        let page = self.store.list(&prefix, n, None).await?;

        Ok(page
            .items
            .into_iter()
            .filter_map(|name| name.strip_suffix(".json").map(str::to_string))
            .collect())
    }

    pub async fn read_pending(
        &self,
        queue: Queue,
        storage_key: &str,
    ) -> Result<JobEnvelope, Error> {
        let key = job_pending_path(queue.as_str(), storage_key);
        let data = self.store.get(&key).await?;
        serde_json::from_slice(&data)
            .map_err(|e| Error::Corrupt(format!("failed to parse envelope: {e}")))
    }

    /// Read a dead-letter record, [`Error::NotFound`] for a stale key.
    pub async fn read_failed(
        &self,
        queue: Queue,
        storage_key: &str,
    ) -> Result<DeadLetterRecord, Error> {
        let key = job_failed_path(queue.as_str(), storage_key);
        let data = self.store.get(&key).await?;
        serde_json::from_slice(&data)
            .map_err(|e| Error::Corrupt(format!("failed to parse dead-letter: {e}")))
    }

    /// One keyset page of pending storage keys in ascending (time) order; pass
    /// `after = Some(last_key)` from a previous page to resume.
    pub async fn list_pending_page(
        &self,
        queue: Queue,
        n: u16,
        after: Option<&str>,
    ) -> Result<Page<String>, Error> {
        self.list_page(&job_pending_dir(queue.as_str()), n, after)
            .await
    }

    /// One keyset page of dead-letter storage keys in ascending (failure-time)
    /// order. See [`Self::list_pending_page`] for the cursor contract.
    pub async fn list_failed_page(
        &self,
        queue: Queue,
        n: u16,
        after: Option<&str>,
    ) -> Result<Page<String>, Error> {
        self.list_page(&job_failed_dir(queue.as_str()), n, after)
            .await
    }

    /// Shared keyset pager over a job directory. The cursor is suffixed with
    /// `.json` because `start_after` matches the stored child name.
    async fn list_page(
        &self,
        dir: &str,
        n: u16,
        after: Option<&str>,
    ) -> Result<Page<String>, Error> {
        let start_after = after.map(|k| format!("{k}.json"));
        let page = self.store.list_children(dir, n, None, start_after).await?;
        let keys: Vec<String> = page
            .objects
            .into_iter()
            .filter_map(|name| name.strip_suffix(".json").map(str::to_string))
            .collect();
        // The backend's `next_token` says whether more entries exist, but the
        // cursor we hand back is our own last storage key.
        let next_token = page.next_token.and(keys.last().cloned());
        Ok(Page {
            items: keys,
            next_token,
        })
    }

    /// Count pending envelopes ready for handling within
    /// `[..., now + ready_horizon_secs]`. Capped at `MAX_REPORTED_PENDING`.
    pub async fn count_pending(&self, queue: Queue, ready_horizon_secs: u64) -> Result<u64, Error> {
        let prefix = job_pending_dir(queue.as_str());
        // A horizon too far out to represent saturates into counting every key.
        let now_millis = u64::try_from(Utc::now().timestamp_millis()).unwrap_or(0);
        let cutoff_millis = ready_horizon_secs
            .saturating_mul(1000)
            .saturating_add(now_millis);
        let cutoff_prefix = format!("{cutoff_millis:016x}");
        let mut names = self.store.list_in_order(&prefix);
        let mut count: u64 = 0;
        while count < MAX_REPORTED_PENDING
            && let Some(name) = names.try_next().await?
        {
            let Some(stem) = name.strip_suffix(".json") else {
                continue;
            };
            // Lex order equals `not_before` order, so the first key past the
            // cutoff ends the count.
            if let Some(p) = stem.get(..STORAGE_KEY_PREFIX_LEN)
                && p > cutoff_prefix.as_str()
            {
                break;
            }
            count += 1;
        }
        Ok(count)
    }

    /// Count dead-lettered envelopes in `queue`, capped at
    /// `MAX_REPORTED_PENDING`.
    pub async fn count_failed(&self, queue: Queue) -> Result<u64, Error> {
        let prefix = job_failed_dir(queue.as_str());
        let mut names = self.store.list_in_order(&prefix);
        let mut count: u64 = 0;
        while count < MAX_REPORTED_PENDING
            && let Some(name) = names.try_next().await?
        {
            count += u64::from(name.strip_suffix(".json").is_some());
        }
        Ok(count)
    }

    /// `true` when any pending job in `queue` carries `lock_key`, via the O(1)
    /// [`LockKeyIndex`] rather than a body scan.
    ///
    /// A failure to clear an orphan index is returned as an error rather than
    /// `false`, so the caller never proceeds to an enqueue that the lingering
    /// index would silently coalesce away.
    pub async fn find_pending_with_lock_key(
        &self,
        queue: Queue,
        lock_key: &LockKey,
    ) -> Result<bool, Error> {
        let index_path = job_lock_key_index_path(queue.as_str(), lock_key);
        let data = match self.store.get(&index_path).await {
            Ok(d) => d,
            Err(StorageError::NotFound) => return Ok(false),
            Err(e) => return Err(Error::from(e)),
        };
        let index = parse_lock_key_index(&data)?;

        let pending_key = job_pending_path(queue.as_str(), &index.storage_key);
        if self.store.exists(&pending_key).await? {
            return Ok(true);
        }
        // Orphan index: remove it so the caller's enqueue does not collide on
        // the atomic create and drop a distinct job as a false dedup hit.
        if let Err(e) = self.store.delete(&index_path).await {
            warn!(
                lock_key = %lock_key,
                error = %e,
                "Failed to remove orphan lock-key index",
            );
            return Err(Error::from(e));
        }
        Ok(false)
    }

    /// Delete the dedup index when it still points at `storage_key` (or does not
    /// parse). Read-then-delete, so a producer re-pointing the index in the
    /// window loses its entry: a missed dedup, never a lost job, since pending
    /// files are claimed off the scan and not off the index.
    async fn cleanup_index_if_ours(
        &self,
        envelope: &JobEnvelope,
        storage_key: &str,
    ) -> Result<(), Error> {
        if !envelope.is_indexed() {
            return Ok(());
        }
        let index_path = job_lock_key_index_path(envelope.queue.as_str(), &envelope.lock_key);
        let ours = match self.store.get(&index_path).await {
            Ok(body) => {
                parse_lock_key_index(&body).map_or(true, |index| index.storage_key == storage_key)
            }
            Err(StorageError::NotFound) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        if ours {
            self.store.delete(&index_path).await?;
        }
        Ok(())
    }

    /// Try to claim `lock_key`: a held unexpired claim yields `None`, a lapsed
    /// one is deleted, re-created and marked taken over, and one its holder
    /// released meanwhile leaves the key free. The takeover is
    /// deliberately unfenced, so racing claimants may both execute until each
    /// loser's refresher notices, costing a duplicate run of an idempotent
    /// handler and never a lost job.
    async fn try_claim(
        &self,
        lock_key: &LockKey,
        reservation: Arc<()>,
    ) -> Result<Option<JobClaim>, Error> {
        let key = job_claim_path(lock_key);
        let instance = Uuid::new_v4().to_string();
        let mut taken_over = false;
        let mut stamped_until = self.acquire_claim(&key, &instance).await?;
        if stamped_until.is_none() {
            match self.held_claim(&key).await? {
                HeldClaim::Live => return Ok(None),
                HeldClaim::Released => {}
                HeldClaim::Lapsed => {
                    self.store.delete(&key).await?;
                    taken_over = true;
                }
            }
            stamped_until = self.acquire_claim(&key, &instance).await?;
        }
        let Some(stamped_until) = stamped_until else {
            return Ok(None);
        };
        let lost = CancellationToken::new();
        let refresher = spawn(refresh_claim_loop(
            self.store.clone(),
            key.clone(),
            instance.clone(),
            stamped_until,
            self.claim_ttl_secs,
            lost.clone(),
        ));
        Ok(Some(JobClaim {
            key,
            instance,
            lost,
            refresher,
            _reservation: reservation,
            taken_over,
        }))
    }

    /// Reserve `storage_key` for the calling loop until it drops the answer,
    /// `None` when a sibling loop of this process already holds it.
    async fn reserve(&self, storage_key: &str) -> Option<Arc<()>> {
        let mut in_flight = self.in_flight.lock().await;
        in_flight.retain(|_, held| held.strong_count() > 0);
        if in_flight.contains_key(storage_key) {
            return None;
        }
        let reservation = Arc::new(());
        in_flight.insert(storage_key.to_string(), Arc::downgrade(&reservation));
        Some(reservation)
    }

    /// Acquire the claim record per the probed [`ClaimMode`]. Advisory
    /// acquisition can let two claimants transiently coexist, which stays safe
    /// because every downstream path detects a foreign instance in the record
    /// and stands down.
    async fn acquire_claim(
        &self,
        key: &str,
        instance: &str,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        match self.claim_mode {
            ClaimMode::Atomic => {
                let (expires_at, body) = claim_body(instance, self.claim_ttl_secs)?;
                Ok(self
                    .store
                    .create_if_absent(key, body)
                    .await?
                    .then_some(expires_at))
            }
            ClaimMode::Advisory => self.put_claim_advisory(key, instance).await,
        }
    }

    /// Advisory acquisition: lose to any record, leaving a lapsed one to
    /// [`Self::try_claim`]'s takeover, otherwise put our record, settle, and
    /// win only if the read-back still carries this instance.
    async fn put_claim_advisory(
        &self,
        key: &str,
        instance: &str,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        if self.store.exists(key).await? {
            return Ok(None);
        }
        let (_, body) = claim_body(instance, self.claim_ttl_secs)?;
        self.store.put(key, body).await?;
        sleep(Duration::from_millis(
            ADVISORY_SETTLE_BASE_MS + jitter_below(ADVISORY_SETTLE_JITTER_MS + 1),
        ))
        .await;
        match self.store.get(key).await {
            Ok(raw) => Ok(serde_json::from_slice::<ClaimRecord>(&raw)
                .ok()
                .filter(|read_back| read_back.instance == instance)
                .map(|read_back| read_back.expires_at)),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(Error::from(e)),
        }
    }

    /// What became of the claim at `key`, which another claimant held.
    async fn held_claim(&self, key: &str) -> Result<HeldClaim, Error> {
        let record = match self.store.get(key).await {
            Ok(raw) => serde_json::from_slice::<ClaimRecord>(&raw),
            Err(StorageError::NotFound) => return Ok(HeldClaim::Released),
            Err(e) => return Err(Error::from(e)),
        };
        let lapsed = if let Ok(record) = record {
            record.expires_at < Utc::now()
        } else {
            // Unreadable: age it on its mtime, with double the lease as the
            // margin, so a corrupt claim cannot wedge the lock key forever.
            let meta = match self.store.head(key).await {
                Ok(meta) => meta,
                Err(StorageError::NotFound) => return Ok(HeldClaim::Released),
                Err(e) => return Err(Error::from(e)),
            };
            // With no timestamp there is nothing to age against, so read it as
            // lapsed: duplicate execution is tolerated, a wedged lock key is not.
            meta.last_modified.is_none_or(|modified| {
                Utc::now().signed_duration_since(modified).num_seconds() > self.claim_ttl_secs * 2
            })
        };
        Ok(if lapsed {
            HeldClaim::Lapsed
        } else {
            HeldClaim::Live
        })
    }

    /// Release a claim the holder still owns; a lost or taken-over claim is
    /// left for its new owner.
    async fn release_claim(&self, claim: JobClaim) {
        claim.refresher.abort();
        if claim.lost.is_cancelled() {
            return;
        }
        match self.store.get(&claim.key).await {
            Ok(raw) => {
                if serde_json::from_slice::<ClaimRecord>(&raw)
                    .is_ok_and(|record| record.instance == claim.instance)
                    && let Err(e) = self.store.delete(&claim.key).await
                {
                    warn!("job queue: failed to release claim '{}': {e}", claim.key);
                }
            }
            Err(StorageError::NotFound) => {}
            Err(e) => warn!(
                "job queue: failed to read claim '{}' at release: {e}",
                claim.key
            ),
        }
    }

    /// Enqueue a job, deduplicating on its `lock_key`: the index is checked
    /// first, then created atomically ahead of the pending file. When two
    /// replicas race and both see absence, only one create wins and the loser is
    /// a dedup hit.
    pub async fn enqueue(&self, envelope: JobEnvelope) -> Result<(), Error> {
        self.enqueue_at(envelope, Utc::now()).await
    }

    /// [`Self::enqueue`] a job no worker claims before `not_before`. A job
    /// already pending under the same `lock_key` keeps its own time. One that
    /// never coalesces costs the create of its pending file and nothing else.
    pub async fn enqueue_at(
        &self,
        mut envelope: JobEnvelope,
        not_before: DateTime<Utc>,
    ) -> Result<(), Error> {
        envelope.max_attempts.get_or_insert(self.max_attempts);

        // A lookup error (including a failed orphan self-heal) is propagated
        // rather than read as a miss, so a lingering orphan index cannot make
        // the slow path coalesce this distinct job away.
        if envelope.is_indexed()
            && self
                .find_pending_with_lock_key(envelope.queue, &envelope.lock_key)
                .await?
        {
            metrics_provider()
                .job_queue_enqueued_total
                .with_label_values(&[envelope.queue.as_str(), "hit"])
                .inc();
            return Ok(());
        }

        let storage_key = make_storage_key(not_before, &envelope.id);
        let pending_path = job_pending_path(envelope.queue.as_str(), &storage_key);
        let index_path = job_lock_key_index_path(envelope.queue.as_str(), &envelope.lock_key);

        let pending_body = envelope_body(&envelope)?;
        let index_body = serialize_lock_key_index(&storage_key)?;

        let outcome = if !envelope.is_indexed()
            || self.store.create_if_absent(&index_path, index_body).await?
        {
            self.store
                .create_if_absent(&pending_path, pending_body)
                .await?;
            self.add_to_listing(envelope.queue, storage_key, not_before)
                .await;
            // A loop would list the queue and find nothing to do.
            if not_before <= Utc::now() {
                self.waker(envelope.queue).notify_one();
            }
            "miss"
        } else {
            "hit"
        };
        metrics_provider()
            .job_queue_enqueued_total
            .with_label_values(&[envelope.queue.as_str(), outcome])
            .inc();
        Ok(())
    }

    /// Claim the next available job from `queue`, sleeping a capped exponential
    /// backoff on a storage error so the caller can loop without managing retry
    /// timing itself.
    pub async fn claim_one(&self, queue: Queue) -> Result<ClaimOutcome, Error> {
        match self.try_claim_one(queue).await {
            Ok(outcome) => {
                self.consecutive_claim_errors.store(0, Ordering::Relaxed);
                Ok(outcome)
            }
            Err(error) => {
                let attempt = self
                    .consecutive_claim_errors
                    .fetch_add(1, Ordering::Relaxed);
                sleep(CLAIM_ERROR_BACKOFF.delay(attempt)).await;
                Err(error)
            }
        }
    }

    /// A pending envelope to claim, `None` when it is gone or will not parse.
    /// An unparseable one is dropped: the scan walks keys in ascending time
    /// order, so leaving it would strand every job queued after it. A later
    /// request or `angos reconcile` queues the lost work again; for a gc step
    /// only `angos scrub` does.
    async fn read_claimable(
        &self,
        queue: Queue,
        storage_key: &str,
    ) -> Result<Option<JobEnvelope>, Error> {
        match self.read_pending(queue, storage_key).await {
            Ok(envelope) => Ok(Some(envelope)),
            Err(Error::NotFound) => Ok(None),
            Err(Error::Corrupt(reason)) => {
                let path = job_pending_path(queue.as_str(), storage_key);
                match self.store.delete(&path).await {
                    Ok(()) => warn!(
                        "job queue: discarded unreadable pending job '{storage_key}': {reason}"
                    ),
                    Err(e) => warn!(
                        "job queue: unreadable pending job '{storage_key}' ({reason}) not deleted: {e}"
                    ),
                }
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Walk the ready pending keys and claim the first one that is free, the
    /// oldest [`CLAIM_SPREAD`] from a random offset so concurrent claimants do
    /// not all race for the queue head. The first key scheduled in the future
    /// ends the walk and is reported as `next_ready`. A claim that leaves other
    /// ready keys wakes a sibling loop, so a burst found by polling ramps up.
    async fn try_claim_one(&self, queue: Queue) -> Result<ClaimOutcome, Error> {
        if queue == Queue::Gc {
            return self.try_claim_gc().await;
        }
        let now = Utc::now();
        let mut keys = self.list_pending(queue, MAX_SCAN).await?;
        // The filename prefix is the readiness signal, so a backed-off entry
        // never costs a body GET.
        let ready = keys
            .iter()
            .position(|key| parse_not_before(key).is_some_and(|not_before| not_before > now))
            .unwrap_or(keys.len());
        let next_ready = keys.get(ready).and_then(|key| parse_not_before(key));
        keys.truncate(ready);
        let spread = ready.min(CLAIM_SPREAD);
        let offset = usize::try_from(jitter_below(spread as u64)).unwrap_or(0);
        keys[..spread].rotate_left(offset);
        for storage_key in keys {
            if let Some(claimed) = self.try_claim_key(queue, storage_key).await? {
                if ready > 1 {
                    self.waker(queue).notify_one();
                }
                return Ok(ClaimOutcome {
                    claimed: Some(claimed),
                    next_ready: None,
                });
            }
        }
        Ok(ClaimOutcome {
            claimed: None,
            next_ready,
        })
    }

    /// [`Self::try_claim_one`] of the gc queue, whose loops take the due jobs of
    /// the listing they share one after the other. Where another server was
    /// faster with one, it is probably ahead on the next ones too: the loops then
    /// list again and start at any due job, so that each server goes on alone
    /// until it meets the work of another.
    async fn try_claim_gc(&self) -> Result<ClaimOutcome, Error> {
        // Once at most, or jobs that others hold would keep this going.
        let mut listed = false;
        loop {
            let mut listing = self.gc_listing.lock().await;
            let is_old = listing
                .listed_at
                .is_none_or(|listed_at| listed_at.elapsed() >= GC_LISTING_LIFETIME);
            if !listed && (is_old || listing.keys.is_empty()) {
                *listing = self.list_gc(listing.contended).await?;
                listed = true;
            }
            let due = listing.due(Utc::now());
            let Some(storage_key) = listing.keys.pop_front_if(|_| due > 0) else {
                return Ok(ClaimOutcome {
                    claimed: None,
                    next_ready: listing.keys.front().and_then(|key| parse_not_before(key)),
                });
            };
            drop(listing);

            if let Some(claimed) = self.try_claim_key(Queue::Gc, storage_key).await? {
                if due > 1 {
                    self.waker(Queue::Gc).notify_one();
                }
                return Ok(ClaimOutcome {
                    claimed: Some(claimed),
                    next_ready: None,
                });
            }
            let mut listing = self.gc_listing.lock().await;
            if !listed && listing.due(Utc::now()) > WORTH_A_LISTING {
                *listing = GcListing {
                    contended: true,
                    ..GcListing::default()
                };
            }
        }
    }

    /// List the gc queue. Where it is `contended`, keep only the due jobs from a
    /// random one on: the loops list again at their end.
    async fn list_gc(&self, contended: bool) -> Result<GcListing, Error> {
        let listed_at = Instant::now();
        let mut keys = self.list_pending(Queue::Gc, MAX_SCAN).await?;
        keys.retain(|key| parse_not_before(key).is_some());
        let mut listing = GcListing {
            keys: keys.into(),
            listed_at: Some(listed_at),
            contended: false,
        };
        if contended {
            listing.keys.truncate(listing.due(Utc::now()));
            let skipped = jitter_below(listing.keys.len() as u64);
            listing.keys.drain(..usize::try_from(skipped).unwrap_or(0));
        }
        Ok(listing)
    }

    /// Show the loops of this process a gc job that it queued itself. The next
    /// listing has those due later than that, or than all the listing holds.
    async fn add_to_listing(&self, queue: Queue, storage_key: String, due: DateTime<Utc>) {
        let wait = (due - Utc::now()).to_std().unwrap_or_default();
        if queue != Queue::Gc || wait > GC_LISTING_LIFETIME {
            return;
        }
        let keys = &mut self.gc_listing.lock().await.keys;
        if let Err(at) = keys.binary_search(&storage_key)
            && at < keys.len()
        {
            keys.insert(at, storage_key);
        }
    }

    /// Claim the pending job `storage_key`, `None` when it is gone or another
    /// worker has it. One won from a lapsed claim is failed over instead of run.
    async fn try_claim_key(
        &self,
        queue: Queue,
        storage_key: String,
    ) -> Result<Option<ClaimedJob>, Error> {
        let Some(reservation) = self.reserve(&storage_key).await else {
            return Ok(None);
        };
        let Some(envelope) = self.read_claimable(queue, &storage_key).await? else {
            return Ok(None);
        };
        if let Some(claim) = self.try_claim(&envelope.lock_key, reservation).await? {
            // Re-read under the claim: another worker may have completed this
            // job between the first read and the claim, and re-running the
            // stale envelope could dead-letter a finished job.
            let envelope = match self.read_claimable(queue, &storage_key).await {
                Ok(Some(envelope)) => envelope,
                result => {
                    self.release_claim(claim).await;
                    result?;
                    return Ok(None);
                }
            };
            // Claiming while the index still points here would coalesce every
            // same-`lock_key` enqueue into this job for the whole execution
            // and drop its write, so leave the job for the next scan.
            if let Err(e) = self.cleanup_index_if_ours(&envelope, &storage_key).await {
                warn!(
                    lock_key = %envelope.lock_key,
                    error = %e,
                    "Failed to retire dedup index at claim"
                );
                self.release_claim(claim).await;
                return Ok(None);
            }
            // The lapsed holder's run never finished: it spends an attempt,
            // so a job that kills its worker dead-letters.
            if claim.taken_over {
                warn!(
                    lock_key = %envelope.lock_key,
                    "job queue: took over a lapsed claim; counting its run as a failed attempt"
                );
                let claimed = ClaimedJob {
                    envelope,
                    storage_key,
                    claim,
                };
                self.fail(
                    claimed,
                    "the worker running the job stopped before it finished",
                )
                .await?;
                return Ok(None);
            }
            // The collector tells of its many jobs itself, in a line each.
            if queue != Queue::Gc {
                debug!(
                    lock_key = envelope.lock_key.as_str(),
                    worker_id = self.worker_id.as_str(),
                    "Claimed job"
                );
            }
            return Ok(Some(ClaimedJob {
                envelope,
                storage_key,
                claim,
            }));
        }
        Ok(None)
    }

    /// Mark a claimed job complete: delete its pending file, retire the dedup
    /// index when it still points at it, and release the claim. A lost claim
    /// skips the cleanup, since the key's new holder owns that state now.
    pub async fn complete(&self, claimed: ClaimedJob) -> Result<CompleteOutcome, Error> {
        let ClaimedJob {
            envelope,
            storage_key,
            claim,
        } = claimed;
        if claim.lost.is_cancelled() {
            warn!(
                lock_key = envelope.lock_key.as_str(),
                "job queue: claim lapsed during execution; leaving cleanup to the new holder"
            );
            return Ok(CompleteOutcome::Completed);
        }
        let pending_path = job_pending_path(envelope.queue.as_str(), &storage_key);
        let cleanup = async {
            self.store.delete(&pending_path).await?;
            self.cleanup_index_if_ours(&envelope, &storage_key).await
        };
        match cleanup.await {
            Ok(()) => {
                self.release_claim(claim).await;
                Ok(CompleteOutcome::Completed)
            }
            Err(e) => {
                // Fail the job over rather than leave the pending file
                // re-claimable in a hot loop; the claim is still held.
                let claimed = ClaimedJob {
                    envelope,
                    storage_key,
                    claim,
                };
                self.fail(claimed, &format!("complete: cleanup failed: {e}"))
                    .await
                    .map(CompleteOutcome::FailedOver)
            }
        }
    }

    /// Record a failure: re-queue with backoff, or dead-letter once the retry
    /// budget is exhausted.
    pub async fn fail(&self, claimed: ClaimedJob, err: &str) -> Result<FailOutcome, Error> {
        let new_attempts = claimed.envelope.attempts.saturating_add(1);

        // The queue's budget stands in for an envelope that reached here without
        // going through `enqueue`.
        if new_attempts >= claimed.envelope.max_attempts.unwrap_or(self.max_attempts) {
            return self.fail_terminal(claimed, err).await;
        }

        let delay = self.retry_backoff.delay(new_attempts);
        let next_at = self.reschedule(claimed, new_attempts, delay).await?;
        Ok(FailOutcome::Retried { next_at })
    }

    /// Put a claimed job back for a run after [`DEFER_DELAY`], without spending
    /// an attempt. Returns when it is claimable again.
    pub async fn defer(&self, claimed: ClaimedJob) -> Result<DateTime<Utc>, Error> {
        let attempts = claimed.envelope.attempts;
        self.reschedule(claimed, attempts, DEFER_DELAY).await
    }

    /// Rewrite the pending file under a new storage key encoding the later
    /// `not_before`, then delete the old one; a crash between the two re-runs
    /// the old envelope.
    async fn reschedule(
        &self,
        claimed: ClaimedJob,
        attempts: u32,
        delay: Duration,
    ) -> Result<DateTime<Utc>, Error> {
        let ClaimedJob {
            envelope,
            storage_key: old_storage_key,
            claim,
        } = claimed;
        let next_at = Utc::now() + ChronoDuration::from_std(delay).unwrap_or_default();
        let updated = JobEnvelope {
            attempts,
            ..envelope
        };
        // A lost claim must not touch queue state the key's new holder now owns.
        if claim.lost.is_cancelled() {
            warn!(
                lock_key = updated.lock_key.as_str(),
                "job queue: claim lapsed during execution; leaving the retry to the new holder"
            );
            return Ok(next_at);
        }
        let new_storage_key = make_storage_key(next_at, &updated.id);
        let new_pending_path = job_pending_path(updated.queue.as_str(), &new_storage_key);
        let old_pending_path = job_pending_path(updated.queue.as_str(), &old_storage_key);
        let index_path = job_lock_key_index_path(updated.queue.as_str(), &updated.lock_key);

        let pending_body = envelope_body(&updated)?;
        let index_body = serialize_lock_key_index(&new_storage_key)?;

        let rewrite = async {
            self.store.put(&new_pending_path, pending_body).await?;
            self.store.delete(&old_pending_path).await?;
            // Index the rescheduled job only while the entry is absent: a
            // producer that indexed a fresh job meanwhile keeps its entry, since
            // a missed dedup costs a duplicate job while clobbering the entry
            // would strand that producer's pending file.
            if updated.is_indexed() {
                let _ = self.store.create_if_absent(&index_path, index_body).await?;
            }
            Ok::<_, StorageError>(())
        };
        let result = rewrite.await;
        self.release_claim(claim).await;
        result?;
        self.add_to_listing(updated.queue, new_storage_key, next_at)
            .await;

        Ok(next_at)
    }

    /// Dead-letter a job immediately, bypassing the retry budget: write the
    /// record, then drop the pending file and the dedup index when it still
    /// points at this job. Record first, so a crash duplicates into the dead
    /// letter rather than losing the failure.
    pub async fn fail_terminal(
        &self,
        claimed: ClaimedJob,
        err: &str,
    ) -> Result<FailOutcome, Error> {
        let ClaimedJob {
            envelope,
            storage_key,
            claim,
        } = claimed;
        // A lost claim must not touch queue state the key's new holder now owns.
        if claim.lost.is_cancelled() {
            warn!(
                lock_key = envelope.lock_key.as_str(),
                "job queue: claim lapsed during execution; leaving the dead-letter to the new holder"
            );
            return Ok(FailOutcome::MovedToDeadLetter);
        }
        let failed_path = job_failed_path(envelope.queue.as_str(), &storage_key);
        let pending_path = job_pending_path(envelope.queue.as_str(), &storage_key);

        let record = DeadLetterRecord {
            envelope,
            last_error: err.to_string(),
            failed_at: Utc::now(),
        };
        let failed_body = Bytes::from(
            serde_json::to_vec(&record)
                .map_err(|e| Error::Storage(format!("failed to serialize dead-letter: {e}")))?,
        );
        let envelope = &record.envelope;

        let bury = async {
            self.store.put(&failed_path, failed_body).await?;
            self.store.delete(&pending_path).await?;
            self.cleanup_index_if_ours(envelope, &storage_key).await
        };
        let result = bury.await;
        self.release_claim(claim).await;
        result?;

        Ok(FailOutcome::MovedToDeadLetter)
    }

    /// Move a dead-letter record back to pending with its retry budget reset to
    /// zero, [`Error::NotFound`] for a stale key.
    ///
    /// The dedup index is deliberately not re-established, so a concurrent
    /// producer may create a second pending file for the same `lock_key`; the
    /// per-`lock_key` claim still serialises the two.
    pub async fn retry_failed(&self, queue: Queue, storage_key: &str) -> Result<(), Error> {
        let failed_path = job_failed_path(queue.as_str(), storage_key);
        // Surface a stale key as `NotFound` before touching any state; a
        // double-retry collides on the atomic create below.
        self.store.head(&failed_path).await?;

        let mut envelope = self.read_failed(queue, storage_key).await?.envelope;
        envelope.attempts = 0;

        let new_storage_key = make_storage_key(Utc::now(), &envelope.id);
        let pending_path = job_pending_path(queue.as_str(), &new_storage_key);
        let pending_body = envelope_body(&envelope)?;

        // Pending first, so a crash duplicates into a re-runnable job rather
        // than losing the record.
        let _ = self
            .store
            .create_if_absent(&pending_path, pending_body)
            .await?;
        self.store.delete(&failed_path).await?;
        self.waker(queue).notify_one();
        Ok(())
    }

    /// Delete a job by `state`/`storage_key`, [`Error::NotFound`] for a stale
    /// key. Deleting a pending job is best-effort against a worker that may be
    /// mid-execution: the operator holds no claim, so an in-flight execution
    /// still commits its handler effect.
    pub async fn delete_job(
        &self,
        queue: Queue,
        state: JobState,
        storage_key: &str,
    ) -> Result<(), Error> {
        match state {
            JobState::Failed => {
                let failed_path = job_failed_path(queue.as_str(), storage_key);
                // Surface a stale key as `NotFound` before the idempotent delete.
                self.store.head(&failed_path).await?;
                self.store.delete(&failed_path).await.map_err(Error::from)
            }
            JobState::Pending => self.delete_pending(queue, storage_key).await,
        }
    }

    async fn delete_pending(&self, queue: Queue, storage_key: &str) -> Result<(), Error> {
        let pending_path = job_pending_path(queue.as_str(), storage_key);
        // Only the `lock_key` needs the body, so a record that will not parse is
        // still deletable: retiring it is the one recovery path, and its index
        // entry is reclaimed by the orphan-job sweep.
        let envelope = match self.read_pending(queue, storage_key).await {
            Ok(envelope) => Some(envelope),
            Err(Error::Corrupt(e)) => {
                warn!("job queue: deleting unreadable pending job '{storage_key}': {e}");
                None
            }
            Err(e) => return Err(e),
        };
        // Surface a stale key as `NotFound` before the idempotent delete.
        self.store.head(&pending_path).await?;
        self.store.delete(&pending_path).await?;
        if let Some(envelope) = envelope {
            self.cleanup_index_if_ours(&envelope, storage_key).await?;
        }
        Ok(())
    }
}

/// What reading a claim that another claimant held concluded.
enum HeldClaim {
    Live,
    /// Gone: its holder ended normally.
    Released,
    /// Its lease ran out, or it is unreadable and old enough that no live
    /// refresher can own it.
    Lapsed,
}

/// What one refresh-tick read of the claim key concluded.
enum ClaimCheck {
    Owned {
        expires_at: DateTime<Utc>,
    },
    /// The record is gone, unparseable, expired, or carries another instance.
    Lost,
    /// The read failed, so ownership is unknown this tick.
    Unverifiable,
}

/// Whether the refresher must raise `lost`: a positive loss always cancels,
/// while an unverifiable read only cancels once the last verified expiry has
/// passed, because the lease itself is the tolerance for transient errors.
fn should_cancel_claim(
    check: &ClaimCheck,
    last_verified_expiry: DateTime<Utc>,
    now: DateTime<Utc>,
) -> bool {
    match check {
        ClaimCheck::Owned { .. } => false,
        ClaimCheck::Lost => true,
        ClaimCheck::Unverifiable => now >= last_verified_expiry,
    }
}

/// The claim holder's lease refresher: re-stamp the record at a third of the
/// lease, raising `lost` when the key no longer carries this instance or when
/// read errors persist past the last verified expiry. The re-stamp is an
/// unconditional put that can overwrite a takeover's record, costing at most a
/// bounded duplicate run of an idempotent handler.
async fn refresh_claim_loop(
    store: Arc<dyn ObjectStore>,
    key: String,
    instance: String,
    stamped_until: DateTime<Utc>,
    claim_ttl_secs: i64,
    lost: CancellationToken,
) {
    let period = Duration::from_secs(u64::try_from(claim_ttl_secs / 3).unwrap_or(20).max(1));
    let mut last_verified_expiry = stamped_until;
    loop {
        sleep(period).await;
        let check = match store.get(&key).await {
            Ok(raw) => match serde_json::from_slice::<ClaimRecord>(&raw) {
                Ok(record) if record.instance == instance && record.expires_at >= Utc::now() => {
                    ClaimCheck::Owned {
                        expires_at: record.expires_at,
                    }
                }
                _ => ClaimCheck::Lost,
            },
            Err(StorageError::NotFound) => ClaimCheck::Lost,
            Err(_) => ClaimCheck::Unverifiable,
        };
        if should_cancel_claim(&check, last_verified_expiry, Utc::now()) {
            lost.cancel();
            return;
        }
        let ClaimCheck::Owned { expires_at } = check else {
            continue;
        };
        last_verified_expiry = expires_at;
        let Ok((expires_at, body)) = claim_body(&instance, claim_ttl_secs) else {
            lost.cancel();
            return;
        };
        // A missed stamp is survivable inside the lease: the next tick retries,
        // and an actual lapse is what `lost` reports.
        if store.put(&key, body).await.is_ok() {
            last_verified_expiry = expires_at;
        }
    }
}

/// What the queue-depth gauges are refreshed from: the store to read, how
/// often to read it, and how far ahead an envelope still counts as pending.
/// A configuration reload replaces it wholesale, the way a reload replaces the
/// listener's server context.
#[derive(Clone)]
pub struct QueueDepthRefresh {
    pub store: Arc<JobStore>,
    pub period: Duration,
    pub ready_horizon_secs: u64,
}

impl QueueDepthRefresh {
    pub fn new(store: Arc<JobStore>, config: &JobQueueConfig) -> Self {
        Self {
            store,
            period: Duration::from_secs(config.pending_refresh_interval_secs),
            ready_horizon_secs: config.pending_ready_horizon_secs,
        }
    }
}

/// A ticker firing every `period`, its immediate first tick consumed so the
/// next refresh is a full period away.
async fn refresh_timer(period: Duration) -> Interval {
    let mut timer = interval(period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timer.tick().await;
    timer
}

/// Refresh the `angos_job_queue_pending` and `angos_job_queue_failed` gauges for
/// `queue` until `shutdown` is cancelled, reading `refresh` on every tick so a
/// configuration reload is picked up on the next one: the store the gauges
/// describe is then the store requests are enqueued into.
pub async fn queue_depth_refresh_loop(
    refresh: Arc<ArcSwap<QueueDepthRefresh>>,
    queue: Queue,
    shutdown: CancellationToken,
) {
    let mut period = refresh.load().period;
    let mut timer = refresh_timer(period).await;

    loop {
        select! {
            () = shutdown.cancelled() => return,
            _ = timer.tick() => {}
        }
        let current = refresh.load_full();
        // Only a changed cadence rebuilds the ticker, so an unrelated reload
        // does not shift the refresh phase.
        if current.period != period {
            period = current.period;
            timer = refresh_timer(period).await;
        }
        let store = &current.store;
        match store.count_pending(queue, current.ready_horizon_secs).await {
            Ok(count) => {
                metrics_provider()
                    .job_queue_pending
                    .with_label_values(&[queue.as_str()])
                    .set(i64::try_from(count).unwrap_or(i64::MAX));
            }
            Err(e) => debug!(queue = %queue, error = %e, "Failed to refresh pending gauge"),
        }
        match store.count_failed(queue).await {
            Ok(count) => {
                metrics_provider()
                    .job_queue_failed
                    .with_label_values(&[queue.as_str()])
                    .set(i64::try_from(count).unwrap_or(i64::MAX));
            }
            Err(e) => debug!(queue = %queue, error = %e, "Failed to refresh dead-letter gauge"),
        }
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
pub mod tests;
