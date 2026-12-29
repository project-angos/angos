//! [`ReplicationJobHandler`]: the [`JobHandler`] that drives the replication
//! push pipeline, kept idempotent by HEAD-before-PUT under the at-least-once
//! queue contract.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Semaphore};
use tracing::debug;

use angos_oci::{Digest, Namespace, Reference, Tag};
use angos_oci_client::Error as RegistryClientError;

use crate::jobs::Queue;
use crate::jobs::store::{Error, JobEnvelope, JobHandler};
use crate::metrics_provider::metrics_provider;
use crate::registry::Error as MetadataStoreError;
use crate::registry::blob_store::BlobStore;
use crate::registry::metadata_store::{LinkKind, MetadataStore};
use crate::registry::repository_resolver::RepositoryResolver;
use crate::replication::pipeline::{self, PushContext, PushOutcome};
use crate::replication::{
    Error as ReplicationError, REPLICATION_DELETE_MANIFEST_KIND, REPLICATION_PUSH_MANIFEST_KIND,
    ReplicationDownstream,
};

/// Dead-letters a downstream denial and an invalid manifest body instead of
/// retrying an outcome that cannot change.
fn job_error(error: ReplicationError) -> Error {
    match error {
        ReplicationError::Client(RegistryClientError::Denied(msg))
        | ReplicationError::InvalidManifest(msg) => Error::Terminal(msg),
        other => Error::Execution(other.to_string()),
    }
}

/// `outcome` is `enqueued`, `failed` or `skipped`.
pub fn record_reconcile_outcome(outcome: &str) {
    metrics_provider()
        .replication_reconcile_total
        .with_label_values(&[outcome])
        .inc();
}

/// What a replication job acts on, shared by both operations. The handler
/// re-resolves the current local `tag -> digest` at execute time and the queue
/// only coalesces not-yet-claimed jobs, so a write landing mid-push enqueues its
/// own job instead of being dropped.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "ReplicationTargetFields", into = "ReplicationTargetFields")]
pub struct ReplicationTarget {
    /// Local identifier of the target downstream (selects the `RegistryClient`).
    pub downstream: String,
    pub namespace: Namespace,
    pub reference: Reference,
    /// Event instant carried for receiver-side last-writer-wins.
    pub source_ts: Option<DateTime<Utc>>,
}

/// The fields the durable queue stores for a [`ReplicationTarget`].
#[derive(Serialize, Deserialize)]
struct ReplicationTargetFields {
    downstream: String,
    namespace: Namespace,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tag: Option<Tag>,
    /// Read only without a `tag`: older versions store both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_ts: Option<DateTime<Utc>>,
}

impl TryFrom<ReplicationTargetFields> for ReplicationTarget {
    type Error = String;

    fn try_from(fields: ReplicationTargetFields) -> Result<Self, Self::Error> {
        let reference = match (fields.tag, fields.digest) {
            (Some(tag), _) => Reference::Tag(tag),
            (None, Some(digest)) => Reference::Digest(digest),
            (None, None) => return Err("a replication target needs a tag or a digest".to_string()),
        };
        Ok(Self {
            downstream: fields.downstream,
            namespace: fields.namespace,
            reference,
            source_ts: fields.source_ts,
        })
    }
}

impl From<ReplicationTarget> for ReplicationTargetFields {
    fn from(target: ReplicationTarget) -> Self {
        let (tag, digest) = match target.reference {
            Reference::Tag(tag) => (Some(tag), None),
            Reference::Digest(digest) => (None, Some(digest)),
        };
        Self {
            downstream: target.downstream,
            namespace: target.namespace,
            tag,
            digest,
            source_ts: target.source_ts,
        }
    }
}

/// The `kind` tag beside the flat target fields is the layout the durable queue stores.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind")]
pub enum ReplicationJob {
    #[serde(rename = "replication.push_manifest")]
    Push {
        #[serde(flatten)]
        target: ReplicationTarget,
    },
    #[serde(rename = "replication.delete_manifest")]
    Delete {
        #[serde(flatten)]
        target: ReplicationTarget,
        /// Subject digest of a referrer manifest, captured before the delete so
        /// a retry can still prune the downstream fallback index.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subject: Option<Digest>,
    },
}

impl ReplicationJob {
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            ReplicationJob::Push { .. } => REPLICATION_PUSH_MANIFEST_KIND,
            ReplicationJob::Delete { .. } => REPLICATION_DELETE_MANIFEST_KIND,
        }
    }

    #[must_use]
    pub fn target(&self) -> &ReplicationTarget {
        match self {
            ReplicationJob::Push { target } | ReplicationJob::Delete { target, .. } => target,
        }
    }
}

/// The `op` segment keeps a delete from coalescing into a pending push. The
/// event-path delete appends `@{source_ts}` to this key, the scrub prune delete
/// keys on it bare.
fn lock_key_base(op: &str, target: &ReplicationTarget) -> String {
    format!(
        "{}.{op}.{}:{}:{}",
        Queue::Replication,
        target.downstream,
        target.namespace,
        target.reference,
    )
}

/// Identical pending work coalesces on this key. The delete-only timestamp
/// keeps distinct deletions apart, since a delete cannot re-derive its
/// last-writer-wins timestamp at execute time while a push re-resolves it.
fn replication_lock_key(job: &ReplicationJob) -> String {
    let target = job.target();
    match job {
        ReplicationJob::Delete { .. } => format!(
            "{}@{}",
            lock_key_base("delete", target),
            target.source_ts.map_or_default(|ts| ts.to_rfc3339())
        ),
        ReplicationJob::Push { .. } => lock_key_base("push", target),
    }
}

/// Runs a replication job gets: with the default backoff, its retries span a
/// downstream outage of about an hour.
const MAX_ATTEMPTS: u32 = 24;

fn envelope(job: &ReplicationJob, lock_key: &str) -> Result<JobEnvelope, Error> {
    Ok(JobEnvelope {
        max_attempts: Some(MAX_ATTEMPTS),
        ..JobEnvelope::try_new(Queue::Replication, job.kind(), lock_key, job)?
    })
}

pub fn build_envelope(job: &ReplicationJob) -> Result<JobEnvelope, Error> {
    envelope(job, &replication_lock_key(job))
}

/// A scrub prune delete keys on the bare reference so repeated reconcile runs
/// coalesce instead of stacking; keeping the first (older-ts) envelope is the
/// conservative choice under receiver last-writer-wins.
pub fn build_prune_delete_envelope(job: &ReplicationJob) -> Result<JobEnvelope, Error> {
    envelope(job, &lock_key_base("delete", job.target()))
}

pub struct ReplicationJobHandler {
    resolver: Arc<RepositoryResolver>,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    jobs_per_downstream: NonZeroUsize,
    /// The jobs running against each downstream, by name.
    running: Mutex<HashMap<String, Arc<Semaphore>>>,
}

impl ReplicationJobHandler {
    /// A job finding `jobs_per_downstream` others running against its
    /// downstream is deferred, so a hung downstream leaves the remaining claim
    /// loops to the others.
    #[must_use]
    pub fn new(
        resolver: Arc<RepositoryResolver>,
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        jobs_per_downstream: NonZeroUsize,
    ) -> Self {
        Self {
            resolver,
            blob_store,
            metadata_store,
            jobs_per_downstream,
            running: Mutex::default(),
        }
    }

    fn resolve_downstream<'a>(
        &'a self,
        namespace: &Namespace,
        downstream_name: &str,
    ) -> Result<&'a ReplicationDownstream, Error> {
        let repository = self.resolver.resolve(namespace).ok_or_else(|| {
            Error::Execution(format!(
                "no repository configured for namespace '{namespace}'"
            ))
        })?;
        // Failing loudly on an unknown downstream surfaces stale config: the
        // orphaned jobs dead-letter after max attempts instead of vanishing,
        // and `angos prune`'s orphan-job sweep clears them.
        repository
            .replication
            .iter()
            .find(|d| d.name == downstream_name)
            .ok_or_else(|| {
                Error::Execution(format!(
                    "no downstream '{downstream_name}' configured for namespace '{namespace}'"
                ))
            })
    }

    /// `Unsupported` completed without converging, so it must not advance the
    /// staleness gauge.
    fn record_success(downstream: &str, outcome: PushOutcome) {
        let outcome_label = match outcome {
            PushOutcome::Pushed => "pushed",
            PushOutcome::Converged => "converged",
            PushOutcome::Superseded => "superseded",
            PushOutcome::Unsupported => "unsupported",
        };
        metrics_provider()
            .replication_push_total
            .with_label_values(&[downstream, outcome_label])
            .inc();
        if !matches!(outcome, PushOutcome::Unsupported) {
            metrics_provider()
                .replication_last_success_timestamp
                .with_label_values(&[downstream])
                .set(Utc::now().timestamp());
        }
    }

    /// A tag is re-read at execute time (latest-wins); a tag-less job only
    /// confirms its revision link. `Ok(None)` means the target is gone locally.
    async fn resolve_current_digest(
        &self,
        namespace: &Namespace,
        target: &ReplicationTarget,
    ) -> Result<Option<(Digest, Option<DateTime<Utc>>)>, Error> {
        let reference = &target.reference;
        match self
            .metadata_store
            .read_link(namespace, &LinkKind::from(reference))
            .await
        {
            // A content-addressed digest carries no local version timestamp.
            Ok(link) => Ok(Some(match reference {
                Reference::Tag(_) => (link.target, link.created_at),
                Reference::Digest(digest) => (digest.clone(), None),
            })),
            Err(MetadataStoreError::NotFound) => Ok(None),
            Err(e) => Err(Error::Execution(format!(
                "failed to read '{reference}' in '{namespace}': {e}"
            ))),
        }
    }

    /// Must not record `failed`: [`Self::execute`] counts every `Err` once.
    async fn attempt(&self, job: &ReplicationJob) -> Result<(), Error> {
        let target = job.target();
        let namespace = &target.namespace;
        let downstream = self.resolve_downstream(namespace, &target.downstream)?;
        let downstream_namespace = downstream.remote(namespace).map_err(|e| {
            Error::Execution(format!(
                "invalid downstream namespace for '{namespace}': {e}"
            ))
        })?;

        match job {
            ReplicationJob::Delete { target, subject } => {
                self.attempt_delete(target, subject.as_ref(), downstream, &downstream_namespace)
                    .await
            }
            ReplicationJob::Push { target } => {
                self.attempt_push(target, downstream, &downstream_namespace)
                    .await
            }
        }
    }

    async fn attempt_delete(
        &self,
        target: &ReplicationTarget,
        subject: Option<&Digest>,
        downstream: &ReplicationDownstream,
        downstream_namespace: &Namespace,
    ) -> Result<(), Error> {
        let namespace = &target.namespace;
        let reference = &target.reference;
        // The push and delete jobs of one tag do not serialise, so a delete
        // retried after a re-push must not undo it.
        if self
            .resolve_current_digest(namespace, target)
            .await?
            .is_some()
        {
            debug!(
                namespace = %namespace,
                %reference,
                "Delete target exists locally again; treating as converged no-op"
            );
            return Ok(());
        }
        let outcome = pipeline::delete_manifest(
            &downstream.registry_client,
            namespace,
            downstream_namespace,
            reference,
            subject,
            target.source_ts,
        )
        .await
        .map_err(job_error)?;
        Self::record_success(&target.downstream, outcome);
        Ok(())
    }

    async fn attempt_push(
        &self,
        target: &ReplicationTarget,
        downstream: &ReplicationDownstream,
        downstream_namespace: &Namespace,
    ) -> Result<(), Error> {
        let namespace = &target.namespace;
        let Some((digest, created_at)) = self.resolve_current_digest(namespace, target).await?
        else {
            debug!(
                namespace = %namespace,
                reference = %target.reference,
                "Push target no longer exists locally; treating as converged no-op"
            );
            return Ok(());
        };
        // Prefer the resolved tag's created_at over the payload so receiver-side
        // last-writer-wins compares against the digest actually sent; a tag-less
        // push has no local timestamp, so the payload value carries through.
        let source_ts = created_at.or(target.source_ts);
        let body = self.blob_store.read(&digest).await.map_err(|e| {
            Error::Execution(format!("failed to read local manifest '{digest}': {e}"))
        })?;
        let ctx = PushContext {
            downstream,
            blob_store: &self.blob_store,
            metadata_store: &self.metadata_store,
            namespace,
            downstream_namespace,
            source_ts,
            index_depth: 0,
        };
        let outcome = pipeline::push_manifest(&ctx, &digest, target.reference.as_tag(), body)
            .await
            .map_err(job_error)?;
        Self::record_success(&target.downstream, outcome);
        Ok(())
    }
}

#[async_trait]
impl JobHandler for ReplicationJobHandler {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), Error> {
        let job: ReplicationJob = envelope.payload(&[
            REPLICATION_PUSH_MANIFEST_KIND,
            REPLICATION_DELETE_MANIFEST_KIND,
        ])?;
        let downstream = job.target().downstream.as_str();
        let semaphore = self
            .running
            .lock()
            .await
            .entry(downstream.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(self.jobs_per_downstream.get())))
            .clone();
        let Ok(_permit) = semaphore.try_acquire_owned() else {
            return Err(Error::Deferred(format!(
                "downstream '{downstream}' is already running {} job(s)",
                self.jobs_per_downstream
            )));
        };

        // No origin filter: a mutation dispatches replication only when local
        // state changed, so mesh cycles terminate there. The boxing is
        // load-bearing: the future chain below `attempt` overflows rustc's
        // layout query depth in release builds.
        Box::pin(self.attempt(&job)).await.inspect_err(|_| {
            metrics_provider()
                .replication_push_total
                .with_label_values(&[downstream, "failed"])
                .inc();
        })
    }
}

#[cfg(test)]
mod tests;
