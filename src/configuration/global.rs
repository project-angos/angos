use std::num::{NonZeroU64, NonZeroUsize};

use bytesize::ByteSize;
use serde::Deserialize;

use crate::configuration::{RegexPattern, TrustedProxy};
use crate::jobs::store::JobQueueConfig;
use crate::layer::{IndexAction, IndexLimits};
use crate::policy::{AccessMode, PolicyConfig, RetentionPolicyConfig};
use crate::registry::admin::DEFAULT_REVISION_CACHE_ENTRIES;
use crate::registry::metadata_store::layout::LayoutAccess;
use crate::registry::metadata_store::{
    DEFAULT_GC_GRACE_SECS, DEFAULT_GC_WINDOW_SECS, DEFAULT_REFERENCE_WRITE_CONCURRENCY,
    PullHistoryConfig,
};
use crate::registry::pagination::{LISTING_READ_CONCURRENCY, NAMESPACE_WALK_CONCURRENCY};
use crate::scan::ScanConfig;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalConfig {
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: NonZeroUsize,
    #[serde(default = "default_max_concurrent_cache_jobs")]
    pub max_concurrent_cache_jobs: NonZeroUsize,
    #[serde(default = "default_max_concurrent_replication_jobs")]
    pub max_concurrent_replication_jobs: NonZeroUsize,
    #[serde(default = "default_max_concurrent_scan_jobs")]
    pub max_concurrent_scan_jobs: NonZeroUsize,
    #[serde(default = "default_max_concurrent_index_jobs")]
    pub max_concurrent_index_jobs: NonZeroUsize,
    /// Uncompressed bytes an index job reads of one layer, which bounds how
    /// long it runs; a larger layer is not indexed.
    #[serde(default = "default_max_index_size")]
    pub max_index_size: ByteSize,
    /// Entries one layer listing may hold; a layer with more is not indexed.
    #[serde(default = "default_max_index_entries")]
    pub max_index_entries: NonZeroUsize,
    #[serde(default = "default_max_manifest_size")]
    pub max_manifest_size: ByteSize,
    #[serde(default = "default_max_blob_size")]
    pub max_blob_size: ByteSize,
    /// Read buffer each frame of a streamed blob response is filled from.
    /// Larger frames cost fewer allocations and body writes per blob served,
    /// at one buffer per in-flight response.
    #[serde(default = "default_blob_stream_frame_size")]
    pub blob_stream_frame_size: ByteSize,
    #[serde(default)]
    pub update_pull_time: bool,
    #[serde(flatten)]
    pub redirect: RedirectConfig,
    #[serde(default)]
    pub access_policy: PolicyConfig<AccessMode>,
    #[serde(default)]
    pub retention_policy: RetentionPolicyConfig,
    #[serde(default)]
    pub immutable_tags: bool,
    #[serde(default)]
    pub immutable_tags_exclusions: Vec<RegexPattern>,
    /// When `true` (the default), a manifest push is accepted even if blobs or
    /// child manifests it references are not owned by the target namespace, and
    /// those references resolve as unknown on a later pull until their content
    /// is pushed. When `false` such a push is rejected with
    /// `MANIFEST_BLOB_UNKNOWN`; either way the namespace gains no read access to
    /// content it did not push.
    #[serde(default = "default_allow_missing_manifest_references")]
    pub allow_missing_manifest_references: bool,
    pub authorization_webhook: Option<String>,
    #[serde(default)]
    pub event_webhooks: Vec<String>,
    #[serde(default)]
    pub job_queue: Option<JobQueueConfig>,
    /// The scanner service pushes to scanning repositories are sent to, and
    /// how their reports are refreshed.
    #[serde(default)]
    pub scan: Option<ScanConfig>,
    /// The index policy every repository without an `index` table of its own
    /// follows.
    #[serde(default)]
    pub index: Option<PolicyConfig<IndexAction>>,
    /// Seconds to keep draining in-flight work on shutdown before forcing exit.
    /// Align this with the orchestrator's termination grace period.
    #[serde(default = "default_shutdown_drain_secs")]
    pub shutdown_drain_secs: u64,
    /// Concurrent directory scans a catalog / upload-namespace walk keeps in
    /// flight, hiding per-request backend latency on S3.
    #[serde(default = "default_namespace_walk_concurrency")]
    pub namespace_walk_concurrency: NonZeroUsize,
    /// Concurrent reads an admin listing behind the web UI keeps in flight
    /// per request: revision records, referrer descriptors, job records. Also
    /// bounds the referrer reads finding an image's scan reports.
    #[serde(default = "default_listing_read_concurrency")]
    pub listing_read_concurrency: NonZeroUsize,
    /// Reference keys a manifest push or pull-through fill writes at once.
    #[serde(default = "default_reference_write_concurrency")]
    pub reference_write_concurrency: NonZeroUsize,
    /// Manifests whose index children each replica keeps in memory, so paging
    /// the revision listing reads a namespace's manifest bodies once.
    #[serde(default = "default_revision_cache_entries")]
    pub revision_cache_entries: NonZeroUsize,
    /// Whether the namespace listing counts each namespace's tags, manifests
    /// and uploads, three enumerations per namespace it returns.
    #[serde(default)]
    pub namespace_counts: NamespaceCounts,
    /// Whether prune clears the namespaces no configured repository owns.
    #[serde(default)]
    pub prune_orphan_namespaces: OrphanNamespaces,
    /// Reclamation grace period in seconds: scrub leaves unreferenced blobs,
    /// dangling reference keys and stale index entries younger than this alone,
    /// so it cannot race an in-flight push or upload. Lower it only for offline
    /// maintenance against a store with no live traffic.
    #[serde(default = "default_gc_grace_secs")]
    pub gc_grace_secs: u64,
    /// Seconds a blob no manifest uses is kept in a store with in-place blobs
    /// after a client was last told that it is there, and so the most a push may
    /// take from its first layer to its manifest. Raised to the longest a
    /// request may run.
    #[serde(default = "default_gc_window_secs")]
    pub gc_window_secs: NonZeroU64,
    /// Whether to switch the store to in-place blobs, for good: every process
    /// follows a store that has switched, and no version before 1.15 reads it.
    #[serde(default)]
    pub in_place_blobs: LayoutAccess,
    /// How each tag's and revision's pull history is kept and compacted.
    #[serde(default)]
    pub pull_history: PullHistoryConfig,
    /// Proxy IPs or CIDR networks whose `X-Forwarded-For`/`X-Real-IP` headers
    /// are honored as the client IP. From any other peer those headers are
    /// ignored and the socket address is used, so clients cannot spoof IP-gated
    /// policies.
    #[serde(default)]
    pub trusted_proxies: Vec<TrustedProxy>,
}

/// Read from the `namespace_counts` bool of `[global]`.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(from = "bool")]
pub enum NamespaceCounts {
    #[default]
    Counted,
    Omitted,
}

impl From<bool> for NamespaceCounts {
    fn from(counted: bool) -> Self {
        if counted {
            Self::Counted
        } else {
            Self::Omitted
        }
    }
}

/// Read from the `prune_orphan_namespaces` bool of `[global]`.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(from = "bool")]
pub enum OrphanNamespaces {
    #[default]
    Cleared,
    Kept,
}

impl From<bool> for OrphanNamespaces {
    fn from(cleared: bool) -> Self {
        if cleared { Self::Cleared } else { Self::Kept }
    }
}

/// Which responses may redirect the client to the storage backend.
#[derive(Clone, Copy, Debug, Deserialize)]
pub struct RedirectConfig {
    #[serde(rename = "enable_blob_redirect", default = "default_redirect_enabled")]
    pub blob: bool,
    #[serde(
        rename = "enable_manifest_redirect",
        default = "default_redirect_enabled"
    )]
    pub manifest: bool,
}

impl Default for RedirectConfig {
    fn default() -> Self {
        Self {
            blob: default_redirect_enabled(),
            manifest: default_redirect_enabled(),
        }
    }
}

fn default_shutdown_drain_secs() -> u64 {
    30
}

fn default_namespace_walk_concurrency() -> NonZeroUsize {
    NAMESPACE_WALK_CONCURRENCY
}

fn default_listing_read_concurrency() -> NonZeroUsize {
    LISTING_READ_CONCURRENCY
}

fn default_reference_write_concurrency() -> NonZeroUsize {
    DEFAULT_REFERENCE_WRITE_CONCURRENCY
}

fn default_revision_cache_entries() -> NonZeroUsize {
    DEFAULT_REVISION_CACHE_ENTRIES
}

fn default_gc_grace_secs() -> u64 {
    DEFAULT_GC_GRACE_SECS
}

fn default_gc_window_secs() -> NonZeroU64 {
    DEFAULT_GC_WINDOW_SECS
}

/// Default Tokio worker-thread count.
fn default_max_concurrent_requests() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(64 - 1)
}

fn default_max_concurrent_cache_jobs() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(4 - 1)
}

/// A scan is minutes of scanner work.
fn default_max_concurrent_scan_jobs() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(2 - 1)
}

/// Opening an image asks for all its layers at once, each job inflating one
/// on a core.
fn default_max_concurrent_index_jobs() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(4 - 1)
}

fn default_max_concurrent_replication_jobs() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(4 - 1)
}

fn default_max_index_size() -> ByteSize {
    ByteSize::gib(50)
}

/// About half a GiB of listing in memory.
fn default_max_index_entries() -> NonZeroUsize {
    NonZeroUsize::MIN.saturating_add(500_000 - 1)
}

fn default_max_manifest_size() -> ByteSize {
    ByteSize::mib(5)
}

fn default_blob_stream_frame_size() -> ByteSize {
    ByteSize::kib(128)
}

fn default_max_blob_size() -> ByteSize {
    ByteSize::gib(100)
}

fn default_redirect_enabled() -> bool {
    true
}

fn default_allow_missing_manifest_references() -> bool {
    true
}

impl Default for GlobalConfig {
    fn default() -> Self {
        GlobalConfig {
            max_concurrent_requests: default_max_concurrent_requests(),
            max_concurrent_cache_jobs: default_max_concurrent_cache_jobs(),
            max_concurrent_replication_jobs: default_max_concurrent_replication_jobs(),
            max_concurrent_scan_jobs: default_max_concurrent_scan_jobs(),
            max_concurrent_index_jobs: default_max_concurrent_index_jobs(),
            max_index_size: default_max_index_size(),
            max_index_entries: default_max_index_entries(),
            max_manifest_size: default_max_manifest_size(),
            max_blob_size: default_max_blob_size(),
            blob_stream_frame_size: default_blob_stream_frame_size(),
            update_pull_time: false,
            redirect: RedirectConfig::default(),
            access_policy: PolicyConfig::default(),
            retention_policy: RetentionPolicyConfig::default(),
            immutable_tags: false,
            immutable_tags_exclusions: Vec::new(),
            allow_missing_manifest_references: default_allow_missing_manifest_references(),
            authorization_webhook: None,
            event_webhooks: Vec::new(),
            job_queue: None,
            scan: None,
            index: None,
            shutdown_drain_secs: default_shutdown_drain_secs(),
            namespace_walk_concurrency: default_namespace_walk_concurrency(),
            listing_read_concurrency: default_listing_read_concurrency(),
            reference_write_concurrency: default_reference_write_concurrency(),
            revision_cache_entries: default_revision_cache_entries(),
            namespace_counts: NamespaceCounts::default(),
            prune_orphan_namespaces: OrphanNamespaces::default(),
            gc_grace_secs: default_gc_grace_secs(),
            gc_window_secs: default_gc_window_secs(),
            in_place_blobs: LayoutAccess::default(),
            pull_history: PullHistoryConfig::default(),
            trusted_proxies: Vec::new(),
        }
    }
}

impl GlobalConfig {
    pub fn max_manifest_size_bytes(&self) -> usize {
        usize::try_from(self.max_manifest_size.as_u64()).unwrap_or(usize::MAX)
    }

    pub fn blob_stream_frame_size_bytes(&self) -> usize {
        usize::try_from(self.blob_stream_frame_size.as_u64()).unwrap_or(usize::MAX)
    }

    pub fn index_limits(&self) -> IndexLimits {
        IndexLimits {
            max_size: self.max_index_size.as_u64(),
            max_entries: self.max_index_entries.get(),
        }
    }

    /// The replication jobs one downstream may run at once: half the pool,
    /// rounded up, so a hung downstream leaves the rest to the others.
    #[must_use]
    pub fn replication_jobs_per_downstream(&self) -> NonZeroUsize {
        self.max_concurrent_replication_jobs
            .div_ceil(NonZeroUsize::MIN.saturating_add(1))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use crate::configuration::GlobalConfig;

    /// A count gate alone replaces the default age gate rather than adding
    /// to it.
    #[test]
    fn a_lone_count_gate_drops_the_default_age_gate() {
        let config =
            toml::from_str::<GlobalConfig>("[pull_history]\ncompact_after_pulls = 50").unwrap();
        assert_eq!(config.pull_history.compact_after_pulls, NonZeroU32::new(50));
        assert_eq!(config.pull_history.compaction_age_secs(), None);
    }

    #[test]
    fn invalid_trusted_proxy_is_rejected() {
        let result = toml::from_str::<GlobalConfig>(r#"trusted_proxies = ["not-an-ip"]"#);
        assert!(result.is_err(), "invalid entries must fail at parse time");
    }
}
