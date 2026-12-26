use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures_util::stream::{self, TryStreamExt};
use tracing::{debug, info};
use uuid::Uuid;

use angos_oci::{Digest, Manifest, Namespace, Reference, Tag};
use angos_storage::{Error as StorageError, ObjectStore};

use crate::command::bootstrap;
use crate::command::maintenance::action::{
    ATIME_CONCURRENCY, Action, AtimeCompaction, InPlaceAction, JobAction, WalkedStore,
};
use crate::command::maintenance::error::Error;
use crate::configuration::Configuration;
use crate::event_webhook::event::EventActor;
use crate::jobs::Queue;
use crate::jobs::store::{
    ClaimMode, Error as JobStoreError, JobEnvelope, JobStore, job_pending_path,
};
use crate::layer;
use crate::registry::blob_store::BlobStore;
use crate::registry::collector::{Collector, GcJob};
use crate::registry::keys::{DigestExt, LOST_AND_FOUND_PREFIX, NamespaceExt, Placement};
use crate::registry::manifest::referenced_digests;
use crate::registry::metadata_store::{LinkKind, MetadataStore};
use crate::registry::repository_resolver::RepositoryResolver;
use crate::registry::{Error as RegistryError, Registry};
use crate::replication::{
    ReplicationJob, ReplicationTarget, build_envelope, build_prune_delete_envelope,
    record_reconcile_outcome,
};
use crate::scan;

/// Internal-process name stamped on the events retention deletions emit.
pub const RETENTION_ACTOR: &str = "prune";

/// A fresh uniquely-named job store for one maintenance run.
#[must_use]
pub fn run_job_store(metadata_store: &MetadataStore, prefix: &str) -> Arc<JobStore> {
    // Maintenance runs never probe the backend, so claims go through the
    // unconditional `create_if_absent` mode.
    Arc::new(JobStore::new(
        metadata_store,
        &format!("{prefix}-{}", Uuid::new_v4()),
        ClaimMode::Atomic,
    ))
}

/// A sink that receives `Action` values produced by maintenance checks;
/// `apply` takes `&self` so one sink serves many concurrent producers.
#[async_trait]
pub trait ActionSink: Send + Sync {
    async fn apply(&self, action: Action) -> Result<(), Error>;
}

/// Logs actions as dry-run without applying any mutations to storage.
pub struct DryRunSink;

#[async_trait]
impl ActionSink for DryRunSink {
    async fn apply(&self, action: Action) -> Result<(), Error> {
        info!("DRY RUN: would {action}");
        Ok(())
    }
}

/// A maintenance run's sink: a dry run only logs what it would apply,
/// otherwise `executor` builds the sink that applies it.
///
/// # Errors
///
/// Forwards what building the executor returns.
pub fn run_sink(
    dry_run: bool,
    executor: impl FnOnce() -> Result<Executor, Error>,
) -> Result<Box<dyn ActionSink>, Error> {
    if dry_run {
        info!("Dry-run mode: no changes will be made to the storage");
        return Ok(Box::new(DryRunSink));
    }
    Ok(Box::new(executor()?))
}

/// Whether the object at `key` is younger than `grace_secs`, by the
/// backend's own timestamp; `None` when the key is gone. A missing timestamp
/// reads as young, so an unreadable age never justifies a deletion.
pub async fn object_younger_than_grace(
    store: &dyn ObjectStore,
    key: &str,
    grace_secs: u64,
) -> Result<Option<bool>, StorageError> {
    let meta = match store.head(key).await {
        Ok(meta) => meta,
        Err(StorageError::NotFound) => return Ok(None),
        Err(e) => return Err(e),
    };
    let grace = i64::try_from(grace_secs).unwrap_or(i64::MAX);
    Ok(Some(meta.last_modified.is_none_or(|modified| {
        Utc::now().signed_duration_since(modified).num_seconds() < grace
    })))
}

/// Applies scrub actions against live storage backends.
pub struct Executor {
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    job_store: Arc<JobStore>,
    collector: Collector,
    /// The registry the retention deletions run through, so they take the
    /// standard delete path (locking, blob reclaim, events, replication).
    registry: Option<Arc<Registry>>,
}

impl Executor {
    #[must_use]
    pub fn new(
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        job_store: Arc<JobStore>,
        registry: Option<Arc<Registry>>,
    ) -> Self {
        Self {
            collector: Collector::new(
                blob_store.clone(),
                metadata_store.clone(),
                job_store.clone(),
            ),
            blob_store,
            metadata_store,
            job_store,
            registry,
        }
    }

    /// An executor over a fresh `prefix` run job store, plus the registry its
    /// deletions go through, for the run to drain on exit.
    ///
    /// # Errors
    ///
    /// Returns an error when the registry cannot be built.
    pub fn with_run_registry(
        config: &Configuration,
        blob_store: &Arc<BlobStore>,
        metadata_store: &Arc<MetadataStore>,
        repositories: &Arc<RepositoryResolver>,
        prefix: &str,
    ) -> Result<(Self, Arc<Registry>), Error> {
        let job_store = run_job_store(metadata_store, prefix);
        let registry = bootstrap::registry(
            config,
            blob_store.clone(),
            metadata_store.clone(),
            repositories.clone(),
            job_store.clone(),
        )?;
        let executor = Self::new(
            blob_store.clone(),
            metadata_store.clone(),
            job_store,
            Some(registry.clone()),
        );
        Ok((executor, registry))
    }

    fn retention_registry(&self) -> Result<&Registry, Error> {
        self.registry.as_deref().ok_or_else(|| {
            Error::Initialization(
                "retention actions require a registry; construct the executor with one".to_string(),
            )
        })
    }

    /// Lands the envelope on the durable replication queue, coalescing on the
    /// `lock_key` its builder chose.
    async fn enqueue_replication(
        &self,
        envelope: Result<JobEnvelope, JobStoreError>,
    ) -> Result<(), Error> {
        let envelope = envelope.map_err(|e| {
            record_reconcile_outcome("failed");
            Error::Replication(format!("failed to build replication envelope: {e}"))
        })?;
        self.job_store.enqueue(envelope).await.map_err(|e| {
            record_reconcile_outcome("failed");
            Error::Replication(format!("failed to enqueue replication job: {e}"))
        })?;
        record_reconcile_outcome("enqueued");
        Ok(())
    }

    /// [`object_younger_than_grace`] bound to this executor's grace period
    /// and error domain.
    async fn key_younger_than_grace(
        &self,
        store: &dyn ObjectStore,
        key: &str,
    ) -> Result<Option<bool>, Error> {
        object_younger_than_grace(store, key, self.metadata_store.settings.gc_grace_secs)
            .await
            .map_err(|e| Error::from(RegistryError::from(e)))
    }

    /// Queue a step for the collector, which the servers run. It checks again
    /// what this run found, and waits while a request of the former layout may
    /// still be running.
    async fn enqueue_gc(&self, step: &GcJob) -> Result<(), Error> {
        self.collector
            .run_at(step, Utc::now())
            .await
            .map_err(|e| Error::JobQueue(format!("failed to enqueue gc job: {e}")))
    }

    /// The collector's only irreversible action, fenced by the marker protocol
    /// rather than a lock: age-gate, check liveness, publish a run covering the
    /// digest, re-verify under a refreshed marker, then delete. A writer either
    /// landed its reference before the re-verification or saw the marker in its
    /// own check and backed off. In a store that keeps blobs in place, this only
    /// queues a step for the collector of the servers.
    async fn delete_orphan_blob(&self, digest: Digest) -> Result<(), Error> {
        if self.metadata_store.switched_now().await? {
            let placement = Placement::Digest;
            return self.enqueue_gc(&GcJob::Bytes { digest, placement }).await;
        }
        // Fresh bytes are unconditionally live: an upload's `own` key or a
        // push's reference may still be in flight.
        let Some(fresh) = self
            .key_younger_than_grace(self.blob_store.object_store().as_ref(), &digest.blob_path())
            .await?
        else {
            return Ok(());
        };
        if fresh || self.metadata_store.blob_references_live(&digest).await? {
            info!("skipping orphan blob deletion: '{digest}' reads live");
            return Ok(());
        }

        self.metadata_store
            .with_gc_claim(&digest, &digest, async |claim| {
                // Fence, then re-verify under the published marker.
                if !self.metadata_store.gc_refresh(claim).await?
                    || self.metadata_store.blob_references_live(&digest).await?
                {
                    info!("skipping orphan blob deletion: '{digest}' became live under the marker");
                    return Ok(());
                }
                // Asked last: in a store that switched since, a grant this
                // listing knows nothing of may hold the bytes.
                if self.metadata_store.switched_now().await? {
                    info!("skipping orphan blob deletion: the store now keeps blobs in place");
                    return Ok(());
                }
                match self.blob_store.delete_blob(&digest).await {
                    Ok(()) | Err(RegistryError::BlobUnknown | RegistryError::NotFound) => {}
                    Err(e) => return Err(e),
                }
                self.metadata_store.delete_blob_references(&digest).await?;
                // The layer listing is derived from the bytes and goes with them.
                self.metadata_store.delete_listing(&digest).await
            })
            .await
            .map_err(Error::from)
    }

    /// Remove a blob-index entry, re-checking at apply time that the removal
    /// is still justified. An entry re-legitimized since classification, by an
    /// upload landing the bytes or a push recreating the link, is kept. So is
    /// one a stored manifest backs in a store that keeps blobs in place, where
    /// the bytes may be elsewhere.
    async fn remove_blob_index_link(
        &self,
        namespace: Namespace,
        blob: Digest,
        link: LinkKind,
    ) -> Result<(), Error> {
        let bytes_exist = match self.blob_store.size(&blob).await {
            Ok(_) => true,
            Err(RegistryError::BlobUnknown | RegistryError::NotFound) => false,
            Err(e) => return Err(Error::from(e)),
        };
        // A blob self-grant is its own record.
        let live = if matches!(link, LinkKind::Blob(_)) {
            bytes_exist
        } else {
            (bytes_exist || self.metadata_store.switched_or_fail().await?)
                && self
                    .metadata_store
                    .reference_backed(&namespace, &link, &blob)
                    .await?
        };
        if live {
            info!("skipping blob-index removal: entry for '{namespace}/{blob}' is live again");
            return Ok(());
        }
        // A young reference key may be a concurrent push's re-put between
        // its reference wave and its commit; a gone key needs no removal.
        let ref_key = blob.blob_ref_path(&namespace, &link);
        match self
            .key_younger_than_grace(self.metadata_store.object_store().as_ref(), &ref_key)
            .await?
        {
            None => return Ok(()),
            Some(true) => {
                info!(
                    "skipping blob-index removal: entry for '{namespace}/{blob}' is inside the grace period"
                );
                return Ok(());
            }
            Some(false) => {}
        }
        self.metadata_store
            .remove_reference(&namespace, &blob, &link)
            .await?;
        Ok(())
    }

    /// Re-add a blob-index grant missing for a still-referenced blob. The
    /// bytes are re-checked first, since granting after a concurrent reclaim
    /// would resurrect a reference to a deleted blob.
    async fn grant_blob_index_link(
        &self,
        namespace: Namespace,
        blob: Digest,
        link: LinkKind,
    ) -> Result<(), Error> {
        match self.blob_store.size(&blob).await {
            Ok(_) => {}
            Err(RegistryError::BlobUnknown | RegistryError::NotFound) => {
                info!("skipping blob-index grant: bytes were reclaimed for '{namespace}/{blob}'");
                return Ok(());
            }
            Err(e) => return Err(Error::from(e)),
        }
        self.metadata_store
            .insert_reference(&namespace, &blob, &link)
            .await?;
        Ok(())
    }

    /// Recreate the record of a manifest whose body is still there. It names no
    /// push, so in a store that keeps blobs in place the uses of the manifest are
    /// written too, or the collector could take its blobs for unused.
    async fn recreate_revision(&self, namespace: Namespace, digest: Digest) -> Result<(), Error> {
        let body = match self.blob_store.read(&digest).await {
            Ok(body) => body,
            Err(RegistryError::BlobUnknown) => {
                info!("skipping record repair: the body of '{namespace}@{digest}' is gone");
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        let store = &self.metadata_store;
        let manifest =
            Manifest::from_slice(&body).map_err(|e| RegistryError::manifest_invalid(&e))?;
        store
            .pin_references(
                &namespace,
                &[(digest.clone(), LinkKind::Digest(digest.clone()))],
            )
            .await?;
        if store.switched_or_fail().await? {
            for blob in referenced_digests(&manifest) {
                store
                    .recover_use(&namespace, &blob, &digest, Utc::now())
                    .await?;
            }
        }
        let body = String::from_utf8(body).ok();
        store
            .put_revision(&namespace, &digest, None, None, body)
            .await?;
        Ok(())
    }

    /// Write a manifest's body back from its record, if the record is there
    /// still and holds what the digest names.
    async fn restore_manifest_body(
        &self,
        namespace: Namespace,
        digest: Digest,
    ) -> Result<(), Error> {
        let record = self
            .metadata_store
            .revision_record(&namespace, &digest)
            .await?;
        let Some(body) = record.and_then(|record| record.body) else {
            return Ok(());
        };
        if Digest::from_bytes(digest.algorithm(), &body) != digest {
            return Err(RegistryError::Corrupt(format!(
                "the record of '{namespace}@{digest}' holds another manifest"
            ))
            .into());
        }
        Ok(self.blob_store.put_blob(&digest, Bytes::from(body)).await?)
    }

    async fn remove_orphan_blob_grant(
        &self,
        namespace: Namespace,
        blob: Digest,
    ) -> Result<(), Error> {
        // A manifest reference may have appeared since the checker classified
        // the grant as orphaned.
        let links = match self
            .metadata_store
            .read_blob_index_namespace(&namespace, &blob)
            .await
        {
            Ok(links) => links,
            // A concurrent revoke or delete already took the grant.
            Err(RegistryError::NotFound) => return Ok(()),
            Err(e) => return Err(Error::from(e)),
        };
        if self
            .metadata_store
            .manifest_references_live(&namespace, &blob, &links)
            .await?
        {
            info!(
                "skipping orphan grant revoke: a manifest reference appeared for '{namespace}/{blob}'"
            );
            return Ok(());
        }
        // A young `own` key may be a concurrent upload completion
        // re-granting ownership; a gone key is already revoked.
        let own_key = blob.blob_ref_own_path(&namespace);
        match self
            .key_younger_than_grace(self.metadata_store.object_store().as_ref(), &own_key)
            .await?
        {
            None => return Ok(()),
            Some(true) => {
                info!(
                    "skipping orphan grant revoke: ownership of '{namespace}/{blob}' is inside the grace period"
                );
                return Ok(());
            }
            Some(false) => {}
        }
        // The bytes stay: they are the collector's to reclaim once every
        // reference is stale.
        self.metadata_store
            .revoke_blob_ownership(&namespace, &blob)
            .await?;
        Ok(())
    }

    /// Retention tag deletion through the registry's standard delete path, so
    /// it emits the delete events and, per its internal actor, mirrors only to
    /// `prune = true` downstreams. A `target` is the digest the tag was judged
    /// on, and the tag is left alone when it no longer points there.
    async fn delete_tag(
        &self,
        namespace: Namespace,
        tag: Tag,
        target: Option<Digest>,
    ) -> Result<(), Error> {
        let source_ts = match target {
            None => None,
            Some(target) => {
                let current = self
                    .metadata_store
                    .read_link(&namespace, &LinkKind::Tag(tag.clone()))
                    .await?;
                if current.target != target {
                    info!(
                        "skipping tag deletion: '{namespace}:{tag}' now points at '{}', not the judged '{target}'",
                        current.target
                    );
                    return Ok(());
                }
                // Dated just after the judged entry, the delete loses to any
                // push authored since, whether it lands before the write or
                // after.
                current
                    .created_at
                    .map(|created_at| created_at + TimeDelta::milliseconds(1))
            }
        };

        match self
            .retention_registry()?
            .remove_manifest(
                Some(EventActor::internal(RETENTION_ACTOR)),
                source_ts,
                &namespace,
                &Reference::Tag(tag.clone()),
            )
            .await
        {
            Err(RegistryError::ReplicationSuperseded(reason)) => {
                info!("skipping tag deletion: '{namespace}:{tag}' was pushed since ({reason})");
                Ok(())
            }
            result => result.map_err(Error::from),
        }
    }

    /// Retention orphan-manifest deletion through the registry's standard
    /// delete path, which also reclaims the manifest's bytes once unreferenced.
    /// Age-gated like [`Self::delete_orphan_blob`]: every producer of this
    /// action classifies a revision as orphaned the moment its record exists,
    /// which is before the tag or index that will reference it lands, and a
    /// tag or index naming an old revision may land after it was judged.
    async fn delete_orphan_manifest(
        &self,
        namespace: Namespace,
        digest: Digest,
    ) -> Result<(), Error> {
        // A multi-arch push writes its platform manifests by digest before the
        // index that names them, and a single push has the same window between
        // its record and its tag, so a fresh revision is still being pushed.
        if self
            .key_younger_than_grace(
                self.metadata_store.object_store().as_ref(),
                &namespace.revision_record_path(&digest),
            )
            .await?
            .unwrap_or(false)
        {
            info!("skipping orphan manifest deletion: '{digest}' is younger than the grace period");
            return Ok(());
        }
        if self
            .metadata_store
            .referenced_within_grace(&namespace, &digest)
            .await?
        {
            info!(
                "skipping orphan manifest deletion: '{namespace}@{digest}' was tagged or referenced within the grace period"
            );
            return Ok(());
        }

        if self.used_by_a_push(&namespace, &digest).await? {
            info!("skipping orphan manifest deletion: a push uses '{namespace}@{digest}'");
            return Ok(());
        }

        // Under a marker, a push pinning the digest after the re-check backs
        // off instead of landing a reference the delete then strands.
        let registry = self.retention_registry()?;
        self.metadata_store
            .with_gc_claim(&digest, &digest, async |claim| {
                if !self.metadata_store.gc_refresh(claim).await?
                    || self
                        .metadata_store
                        .referenced_within_grace(&namespace, &digest)
                        .await?
                {
                    info!(
                        "skipping orphan manifest deletion: '{namespace}@{digest}' was referenced under the marker"
                    );
                    return Ok(());
                }
                registry
                    .remove_manifest(
                        Some(EventActor::internal(RETENTION_ACTOR)),
                        None,
                        &namespace,
                        &Reference::Digest(digest.clone()),
                    )
                    .await
            })
            .await
            .map_err(Error::from)
    }

    /// Whether a push still running, or that just ended, stored an index naming
    /// the manifest. In a store that keeps blobs in place, its use says so
    /// before any reference does.
    async fn used_by_a_push(&self, namespace: &Namespace, digest: &Digest) -> Result<bool, Error> {
        let store = &self.metadata_store;
        if !store.switched_or_fail().await? {
            return Ok(false);
        }
        let now = Utc::now();
        let uses = store.list_uses(namespace, digest).await?;
        Ok(uses.iter().any(|entry| {
            store
                .settings
                .may_be_in_flight(entry.nonce.created_at(), now)
        }))
    }

    async fn apply_job(&self, job: JobAction) -> Result<(), Error> {
        match job {
            // The handler stamps `source_ts` from the tag's `created_at` at
            // execute time, so the push carries the same last-writer-wins
            // version as the event path.
            JobAction::EnqueueReplicationPush {
                downstream,
                namespace,
                tag,
                digest,
            } => {
                let job = ReplicationJob::Push {
                    target: ReplicationTarget {
                        downstream,
                        namespace,
                        tag: Some(tag),
                        digest: Some(digest),
                        source_ts: None,
                    },
                };
                self.enqueue_replication(build_envelope(&job)).await
            }
            // The decision-time `source_ts` lets the receiver preserve a
            // downstream tag dated after it. It does NOT make prune
            // active-active safe: a peer's newer tag created before this run
            // is still deleted.
            JobAction::EnqueueReplicationDelete {
                downstream,
                namespace,
                tag,
            } => {
                let job = ReplicationJob::Delete {
                    target: ReplicationTarget {
                        downstream,
                        namespace,
                        tag: Some(tag),
                        digest: None,
                        source_ts: Some(Utc::now()),
                    },
                    subject: None,
                };
                // Keyed on the bare reference so repeated runs coalesce
                // instead of stacking one fresh-ts job each.
                self.enqueue_replication(build_prune_delete_envelope(&job))
                    .await
            }
            JobAction::EnqueueScan(scan) => {
                let envelope = scan::build_envelope(&scan)
                    .map_err(|e| Error::JobQueue(format!("failed to build scan envelope: {e}")))?;
                self.job_store
                    .enqueue(envelope)
                    .await
                    .map_err(|e| Error::JobQueue(format!("failed to enqueue scan job: {e}")))
            }
            JobAction::EnqueueIndex(index) => {
                let envelope = layer::build_envelope(&index)
                    .map_err(|e| Error::JobQueue(format!("failed to build index envelope: {e}")))?;
                self.job_store
                    .enqueue(envelope)
                    .await
                    .map_err(|e| Error::JobQueue(format!("failed to enqueue index job: {e}")))
            }
            JobAction::DeleteOrphanJob {
                queue,
                state,
                storage_key,
                ..
            } => match self.job_store.delete_job(queue, state, &storage_key).await {
                Ok(()) => Ok(()),
                // A stale key means the job completed or was deleted concurrently.
                Err(JobStoreError::NotFound) => {
                    debug!("{queue} job '{storage_key}' already gone; nothing to delete");
                    Ok(())
                }
                Err(e) => Err(Error::JobQueue(format!(
                    "failed to delete {queue} job '{storage_key}': {e}"
                ))),
            },
            JobAction::DeleteOrphanJobIndex {
                queue,
                key,
                storage_key,
            } => self.delete_orphan_job_index(queue, key, storage_key).await,
        }
    }

    async fn apply_in_place(&self, action: InPlaceAction) -> Result<(), Error> {
        let store = &self.metadata_store;
        match action {
            InPlaceAction::Collect(step) => self.enqueue_gc(&step).await,
            InPlaceAction::DeleteLeftover { key, .. } => {
                let objects = store.object_store();
                Ok(objects.delete(&key).await.map_err(RegistryError::from)?)
            }
            InPlaceAction::RecordUse {
                namespace,
                blob,
                manifest,
            } => Ok(store
                .recover_use(&namespace, &blob, &manifest, Utc::now())
                .await?),
        }
    }

    /// A key already gone is the outcome wanted, not a failure.
    async fn reap_catalog_index(&self, namespace: Namespace) -> Result<(), Error> {
        // Deleting the second one while a push runs costs only another walk of
        // the namespace by the collector.
        for key in [namespace.catalog_index_path(), namespace.uses_known_path()] {
            match self.metadata_store.object_store().delete(&key).await {
                Ok(()) | Err(StorageError::NotFound) => {}
                Err(e) => return Err(Error::from(RegistryError::from(e))),
            }
        }
        Ok(())
    }

    /// Delete a dedup index whose pending job never landed, re-checking both
    /// the absence and the index's age so a concurrent enqueue between the
    /// walk and here is never dropped.
    async fn delete_orphan_job_index(
        &self,
        queue: Queue,
        key: String,
        storage_key: String,
    ) -> Result<(), Error> {
        let store = self.metadata_store.object_store();
        let pending = job_pending_path(queue.as_str(), &storage_key);
        if store.exists(&pending).await.map_err(RegistryError::from)? {
            return Ok(());
        }
        match self.key_younger_than_grace(store.as_ref(), &key).await? {
            None => Ok(()),
            Some(true) => {
                info!("skipping job index reclaim: '{key}' is inside the grace period");
                Ok(())
            }
            Some(false) => match store.delete(&key).await {
                Ok(()) | Err(StorageError::NotFound) => Ok(()),
                Err(e) => Err(Error::from(RegistryError::from(e))),
            },
        }
    }

    /// The raw object store behind `store`, for exact-key actions produced by
    /// the walk (quarantine, corrupt-object deletion).
    fn walked_object_store(&self, store: WalkedStore) -> &Arc<dyn ObjectStore> {
        match store {
            WalkedStore::Blob => self.blob_store.object_store(),
            WalkedStore::Metadata => self.metadata_store.object_store(),
        }
    }

    /// Move an unrecognized key under the lost-and-found prefix, preserving its
    /// original path. A missing source counts as success: on a shared physical
    /// root both walks see the alien key, and the second finds it moved.
    async fn quarantine_key(&self, store: WalkedStore, key: String) -> Result<(), Error> {
        let destination = format!("{LOST_AND_FOUND_PREFIX}/{key}");
        if let Err(e) = self
            .walked_object_store(store)
            .move_object(&key, &destination)
            .await
        {
            match RegistryError::from(e) {
                RegistryError::NotFound => {}
                other => return Err(other.into()),
            }
        }
        Ok(())
    }

    /// Store the chunks, in order, before retiring what they pack, so a run
    /// that fails midway never loses a pull.
    async fn compact_atime(&self, compaction: AtimeCompaction) -> Result<(), Error> {
        let AtimeCompaction { chunks, retired } = compaction;
        let store = self.metadata_store.object_store();
        for (key, body) in chunks {
            store.put(&key, body).await.map_err(RegistryError::from)?;
        }
        stream::iter(retired.into_iter().map(Ok))
            .try_for_each_concurrent(ATIME_CONCURRENCY, |key: String| async move {
                store.delete(&key).await.map_err(RegistryError::from)
            })
            .await?;
        Ok(())
    }
}

#[async_trait]
impl ActionSink for Executor {
    async fn apply(&self, action: Action) -> Result<(), Error> {
        info!("{action}");

        match action {
            Action::DeleteOrphanBlob(digest) => self.delete_orphan_blob(digest).await,
            Action::RemoveBlobIndexLink {
                namespace,
                blob,
                link,
            } => self.remove_blob_index_link(namespace, blob, link).await,
            Action::GrantBlobIndexLink {
                namespace,
                blob,
                link,
            } => self.grant_blob_index_link(namespace, blob, link).await,
            Action::EnsureCatalogIndex { namespace } => {
                self.metadata_store.index_namespace(&namespace).await;
                Ok(())
            }
            Action::ReapCatalogIndex { namespace } => self.reap_catalog_index(namespace).await,
            Action::RemoveOrphanBlobGrant { namespace, blob } => {
                self.remove_orphan_blob_grant(namespace, blob).await
            }
            Action::InPlace(action) => self.apply_in_place(action).await,
            Action::RestoreManifestBody { namespace, digest } => {
                self.restore_manifest_body(namespace, digest).await
            }
            Action::RecreateLink {
                namespace,
                link: LinkKind::Digest(digest),
                ..
            } => self.recreate_revision(namespace, digest).await,
            Action::RecreateLink {
                namespace,
                link,
                target,
            } => Ok(self
                .metadata_store
                .write_link(&namespace, &link, &target)
                .await?),
            Action::DeleteTag {
                namespace,
                tag,
                target,
            } => self.delete_tag(namespace, tag, target).await,
            // The metadata store owns the `!hist/` layout and the move's crash ordering.
            Action::DemoteTagEntry {
                namespace,
                tag,
                entry_name,
            } => Ok(self
                .metadata_store
                .demote_tag_entry(&namespace, &tag, &entry_name)
                .await?),
            Action::DeleteInvalidUploadNamespace { name } => {
                Ok(self.blob_store.delete_namespace_directory(&name).await?)
            }
            Action::DeleteOrphanManifest { namespace, digest } => {
                self.delete_orphan_manifest(namespace, digest).await
            }
            Action::DeleteExpiredUpload {
                namespace,
                session_id,
            } => Ok(self
                .blob_store
                .delete_upload(&namespace, &session_id)
                .await?),
            Action::DeleteOrphanReferrer {
                namespace,
                subject,
                referrer,
            } => Ok(self
                .metadata_store
                .delete_referrer(&namespace, &subject, &referrer)
                .await?),
            Action::AbortMultipartUpload { upload } => Ok(self
                .blob_store
                .abort_orphan_multipart_upload(&upload)
                .await?),
            Action::Job(job) => self.apply_job(job).await,
            Action::ReclaimListing(digest) => {
                Ok(self.metadata_store.delete_listing(&digest).await?)
            }
            Action::QuarantineKey { store, key } => self.quarantine_key(store, key).await,
            Action::DeleteCorruptObject { store, key }
            | Action::DeleteUnknownKey { store, key } => Ok(self
                .walked_object_store(store)
                .delete(&key)
                .await
                .map_err(RegistryError::from)?),
            Action::CompactAtime(compaction) => self.compact_atime(compaction).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, SystemTime};

    use bytes::Bytes;
    use chrono::{DateTime, TimeDelta};
    use serde_json::Value;
    use tempfile::TempDir;

    use angos_oci::Digest;
    use angos_storage::fs::{Backend as StorageFsBackend, Durability};
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

    use super::*;
    use crate::cache_fill::{CACHE_FETCH_BLOB_KIND, CacheFetchBlobPayload};
    use crate::command::maintenance::test_helper::test_executor;
    use crate::jobs::JobState;
    use crate::jobs::runner::run_once;
    use crate::jobs::store::{ClaimMode, FailOutcome};
    use crate::registry::keys::{GC_ROOT, UniqueId, UseEntry};
    use crate::registry::metadata_store::{LinkKind, MetadataStore, Settings};
    use crate::registry::test_utils::{
        BlobLayout, FSRegistryTestCase, RegistryTestCase, for_each_backend, for_each_backend_in,
        metadata_store_over, put_blob_direct, seed_links, switch_to_in_place_blobs, test_job_store,
    };
    use crate::replication::REPLICATION_DELETE_MANIFEST_KIND;

    /// A producer `JobStore` over a private store no worker drains, plus the
    /// temp directory backing it. Tests that assert queue depth must not share
    /// the registry store, whose in-process claim loops would otherwise claim
    /// the job and race the assertion.
    fn standalone_job_store(worker_id: &str) -> (Arc<JobStore>, TempDir) {
        let dir = TempDir::new().expect("temp dir");
        let raw = Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
        (
            Arc::new(JobStore::new(
                &metadata_store_over(raw),
                worker_id,
                ClaimMode::Atomic,
            )),
            dir,
        )
    }

    #[tokio::test]
    async fn executor_real_run_deletes_blob() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let orphan_content = b"executor real-run test";
            let orphan_digest = put_blob_direct(&blob_store, orphan_content).await;

            let executor = test_executor(blob_store.clone(), metadata_store.clone());

            executor
                .apply(Action::DeleteOrphanBlob(orphan_digest.clone()))
                .await
                .unwrap();

            if metadata_store.switched().await {
                assert!(
                    blob_store.read(&orphan_digest).await.is_ok(),
                    "the collector alone may delete the blob"
                );
                let jobs = test_job_store(&metadata_store);
                let collector = Collector::new(blob_store.clone(), metadata_store, jobs.clone());
                assert!(run_once(&jobs, &collector, Queue::Gc).await.unwrap());
            }
            assert!(
                blob_store.read(&orphan_digest).await.is_err(),
                "real-run must delete the blob"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn executor_reclaim_listing_deletes_the_layer_directory() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let store = metadata_store.object_store();
            let layer = Digest::sha256_of_bytes(b"listed layer");
            for key in [layer.layer_listing_path(), layer.layer_checkpoints_path(0)] {
                store.put(&key, Bytes::from_static(b"{}")).await.unwrap();
            }

            let executor = test_executor(test_case.blob_store(), metadata_store.clone());
            executor
                .apply(Action::ReclaimListing(layer.clone()))
                .await
                .unwrap();

            for key in [layer.layer_listing_path(), layer.layer_checkpoints_path(0)] {
                assert!(store.get(&key).await.is_err(), "{key} must be gone");
            }
        })
        .await;
    }

    /// A cache fill or upload can land bytes for a grant classified as
    /// byteless; the apply-time re-check must then keep the grant.
    #[tokio::test]
    async fn executor_remove_blob_index_link_keeps_byteless_grant_after_bytes_land() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            // Grant first (as an upload does), then the bytes land before the
            // prune-emitted removal is applied.
            let digest = put_blob_direct(&blob_store, b"bytes landed late").await;
            metadata_store
                .insert_reference(&namespace, &digest, &LinkKind::Blob(digest.clone()))
                .await
                .unwrap();

            let executor = test_executor(blob_store, metadata_store.clone());
            executor
                .apply(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::Blob(digest.clone()),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_ok_and(|links| links.contains(&LinkKind::Blob(digest.clone()))),
                "a grant whose bytes exist must survive the stale removal"
            );
        })
        .await;
    }

    /// A genuinely byteless grant past the window is still removed.
    #[tokio::test]
    async fn executor_remove_blob_index_link_removes_byteless_grant() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            let digest = Digest::sha256_of_bytes(b"never uploaded");
            metadata_store
                .insert_reference(&namespace, &digest, &LinkKind::Blob(digest.clone()))
                .await
                .unwrap();

            let executor = test_executor(blob_store, metadata_store.clone());
            executor
                .apply(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::Blob(digest.clone()),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_err(),
                "a byteless grant must be removed"
            );
        })
        .await;
    }

    /// A push can recreate the revision behind an entry scrub confirmed
    /// dangling; the apply-time re-check must then keep the entry.
    #[tokio::test]
    async fn executor_remove_blob_index_link_keeps_entry_whose_link_reappeared() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            // A pushed layer: its per-referrer entry is backed while the
            // referring manifest's revision resolves.
            let digest = put_blob_direct(&blob_store, b"layer re-pushed").await;
            let parent = put_blob_direct(&blob_store, b"parent manifest").await;
            seed_links(
                &metadata_store,
                &namespace,
                &[(LinkKind::Digest(parent.clone()), parent.clone())],
            )
            .await
            .unwrap();
            metadata_store
                .pin_references(
                    &namespace,
                    &[(digest.clone(), LinkKind::ReferencedBy(parent.clone()))],
                )
                .await
                .unwrap();

            let executor = test_executor(blob_store, metadata_store.clone());
            executor
                .apply(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::ReferencedBy(parent.clone()),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_ok_and(|links| links.contains(&LinkKind::ReferencedBy(parent.clone()))),
                "an entry backed by a live referring revision must survive the stale removal"
            );
        })
        .await;
    }

    /// A dangling entry (its referring revision gone, bytes present) is still
    /// removed.
    #[tokio::test]
    async fn executor_remove_blob_index_link_removes_dangling_entry() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            // A reference entry whose referring revision does not resolve:
            // the dangling state scrub confirms before emitting the removal.
            let digest = put_blob_direct(&blob_store, b"dangling entry").await;
            metadata_store
                .insert_reference(&namespace, &digest, &LinkKind::ReferencedBy(digest.clone()))
                .await
                .unwrap();

            let executor = test_executor(blob_store, metadata_store.clone());
            executor
                .apply(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::ReferencedBy(digest.clone()),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_err(),
                "a dangling entry must be removed"
            );
        })
        .await;
    }

    /// A reference key inside the grace period may be a concurrent push's
    /// re-put between its reference wave and its commit, so a graced executor
    /// must keep it even when it reads stale.
    #[tokio::test]
    async fn executor_remove_blob_index_link_keeps_young_reference_key() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            // Byteless and unbacked, but freshly written.
            let digest = Digest::sha256_of_bytes(b"re-pushed between waves");
            let link = LinkKind::ReferencedBy(digest.clone());
            metadata_store
                .insert_reference(&namespace, &digest, &link)
                .await
                .unwrap();

            let executor = test_executor(blob_store, graced(&metadata_store));
            executor
                .apply(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: link.clone(),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_ok_and(|links| links.contains(&link)),
                "a reference key inside the grace period must be kept"
            );
        })
        .await;
    }

    /// An `own` key inside the grace period may be a concurrent upload
    /// completion re-granting ownership, so a graced executor must keep it.
    #[tokio::test]
    async fn executor_remove_orphan_blob_grant_keeps_young_ownership() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();

            let digest = put_blob_direct(&blob_store, b"grant-only blob").await;
            metadata_store
                .insert_reference(&namespace, &digest, &LinkKind::Blob(digest.clone()))
                .await
                .unwrap();

            let executor = test_executor(blob_store, graced(&metadata_store));
            executor
                .apply(Action::RemoveOrphanBlobGrant {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_ok_and(|links| links.contains(&LinkKind::Blob(digest.clone()))),
                "an ownership grant inside the grace period must be kept"
            );
        })
        .await;
    }

    /// A push of `tag` to `digest`, stamped `at`, landed through `store` just
    /// before the first tombstone write under the tag: the push racing a
    /// retention delete.
    struct PushBeforeTombstone {
        store: Arc<MetadataStore>,
        namespace: Namespace,
        tag: Tag,
        digest: Digest,
        at: DateTime<Utc>,
        fired: AtomicBool,
    }

    #[async_trait]
    impl StoreHook for PushBeforeTombstone {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            let StoreOp::Put { key, .. } = op else {
                return Ok(());
            };
            let tombstone =
                key.starts_with(&self.namespace.tag_entry_dir(&self.tag)) && key.contains(".del.");
            if tombstone && !self.fired.swap(true, Ordering::SeqCst) {
                self.store
                    .put_tag_entry(&self.namespace, &self.tag, &self.digest, Some(self.at))
                    .await
                    .map_err(|e| StorageError::Backend(e.to_string()))?;
            }
            Ok(())
        }
    }

    /// A push landing after the delete checked the tag, but before its
    /// tombstone, still wins: the tombstone is dated just after the judged
    /// entry, so it never outranks a later push whatever the write order.
    #[tokio::test]
    async fn a_push_racing_a_retention_delete_survives_it() {
        let case = FSRegistryTestCase::new();
        let blob_store = case.blob_store();
        let metadata_store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/ci").unwrap();
        let tag = Tag::try_new("latest").unwrap();
        let judged = put_blob_direct(&blob_store, b"what retention judged").await;
        let pushed = put_blob_direct(&blob_store, b"what CI pushed meanwhile").await;
        let judged_at = Utc::now() - TimeDelta::seconds(60);
        metadata_store
            .put_tag_entry(&namespace, &tag, &judged, Some(judged_at))
            .await
            .unwrap();

        let hooked = metadata_store_over(Arc::new(HookedStore::new(
            metadata_store.object_store().clone(),
            PushBeforeTombstone {
                store: metadata_store.clone(),
                namespace: namespace.clone(),
                tag: tag.clone(),
                digest: pushed.clone(),
                at: judged_at + TimeDelta::seconds(5),
                fired: AtomicBool::new(false),
            },
        )));
        test_executor(blob_store, hooked)
            .apply(Action::DeleteTag {
                namespace: namespace.clone(),
                tag: tag.clone(),
                target: Some(judged),
            })
            .await
            .unwrap();

        let current = metadata_store
            .read_link(&namespace, &LinkKind::Tag(tag))
            .await
            .unwrap();
        assert_eq!(current.target, pushed);
    }

    /// CI that re-pushes a tag between the retention snapshot and the delete
    /// must not lose the image it just pushed, and a tag still pointing where
    /// it was judged must still go.
    #[tokio::test]
    async fn executor_deletes_a_tag_only_while_it_points_where_it_was_judged() {
        let case = FSRegistryTestCase::new();
        let blob_store = case.blob_store();
        let metadata_store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/ci").unwrap();
        let tag = Tag::try_new("latest").unwrap();

        let judged = put_blob_direct(&blob_store, b"what retention judged").await;
        let repushed = put_blob_direct(&blob_store, b"what CI just pushed").await;
        // Both in the past, so the delete's own tombstone outranks them.
        let pushed_at = Utc::now() - TimeDelta::seconds(10);
        for (digest, at) in [
            (&judged, pushed_at),
            (&repushed, pushed_at + TimeDelta::seconds(1)),
        ] {
            metadata_store
                .put_tag_entry(&namespace, &tag.clone(), &digest.clone(), Some(at))
                .await
                .unwrap();
        }

        let executor = test_executor(blob_store.clone(), metadata_store.clone());
        executor
            .apply(Action::DeleteTag {
                namespace: namespace.clone(),
                tag: tag.clone(),
                target: Some(judged),
            })
            .await
            .unwrap();

        assert_eq!(
            metadata_store
                .read_link(&namespace, &LinkKind::Tag(tag.clone()))
                .await
                .unwrap()
                .target,
            repushed,
            "a tag re-pointed since it was judged must survive"
        );

        executor
            .apply(Action::DeleteTag {
                namespace: namespace.clone(),
                tag: tag.clone(),
                target: Some(repushed),
            })
            .await
            .unwrap();

        assert!(
            metadata_store
                .read_link(&namespace, &LinkKind::Tag(tag))
                .await
                .is_err(),
            "a tag still pointing where it was judged must be deleted"
        );
    }

    /// Every producer of this action treats a revision as orphaned the moment
    /// its record exists, which is before the index or tag that will reference
    /// it lands. A multi-arch push writes its platform manifests first, so
    /// without the gate retention deletes them mid-push.
    #[tokio::test]
    async fn executor_keeps_an_orphan_manifest_younger_than_the_grace() {
        let case = FSRegistryTestCase::new();
        let blob_store = case.blob_store();
        let metadata_store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/mid-push").unwrap();

        let content = b"a platform manifest whose index has not landed yet";
        let digest = put_blob_direct(&blob_store, content).await;
        seed_links(
            &metadata_store,
            &namespace,
            &[(LinkKind::Digest(digest.clone()), digest.clone())],
        )
        .await
        .unwrap();

        let executor = test_executor(blob_store.clone(), graced(&metadata_store));

        executor
            .apply(Action::DeleteOrphanManifest {
                namespace: namespace.clone(),
                digest: digest.clone(),
            })
            .await
            .unwrap();

        assert!(
            metadata_store
                .read_link(&namespace, &LinkKind::Digest(digest.clone()))
                .await
                .is_ok(),
            "a revision younger than the grace is still being pushed and must survive"
        );
    }

    /// The same store, read through a grace period nothing a test just wrote
    /// can have outlived.
    fn graced(metadata_store: &MetadataStore) -> Arc<MetadataStore> {
        Arc::new(MetadataStore::new(
            metadata_store.object_store().clone(),
            Settings {
                gc_grace_secs: 300,
                ..Settings::default()
            },
        ))
    }

    /// Ages the FS object at `key` past any grace period.
    fn age(case: &FSRegistryTestCase, key: &str) {
        File::options()
            .write(true)
            .open(case.metadata_root().join(key))
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(3600))
            .unwrap();
    }

    /// An old untagged revision with only its own reference key.
    async fn old_revision(case: &FSRegistryTestCase, namespace: &Namespace) -> Digest {
        let metadata_store = case.metadata_store();
        let digest = put_blob_direct(&case.blob_store(), b"an old manifest").await;
        let link = LinkKind::Digest(digest.clone());
        seed_links(
            &metadata_store,
            namespace,
            &[(link.clone(), digest.clone())],
        )
        .await
        .unwrap();
        age(case, &namespace.revision_record_path(&digest));
        age(case, &digest.blob_ref_path(namespace, &link));
        digest
    }

    /// Retention judges a run's revisions long before it deletes them, so a
    /// tag landing on an old revision in between must keep both.
    #[tokio::test]
    async fn executor_keeps_an_old_manifest_tagged_since_it_was_judged() {
        let case = FSRegistryTestCase::new();
        let metadata_store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/retagged").unwrap();
        let digest = old_revision(&case, &namespace).await;
        let tag = LinkKind::Tag(Tag::try_new("prod").unwrap());
        seed_links(
            &metadata_store,
            &namespace,
            &[(tag.clone(), digest.clone())],
        )
        .await
        .unwrap();

        test_executor(case.blob_store(), graced(&metadata_store))
            .apply(Action::DeleteOrphanManifest {
                namespace: namespace.clone(),
                digest: digest.clone(),
            })
            .await
            .unwrap();

        let revision = LinkKind::Digest(digest.clone());
        assert!(
            metadata_store
                .read_link(&namespace, &revision)
                .await
                .is_ok()
        );
        assert_eq!(
            metadata_store
                .read_link(&namespace, &tag)
                .await
                .unwrap()
                .target,
            digest
        );
    }

    /// A tag whose reference key the check missed, as it misses a push landing
    /// just after it, is younger than the grace, so the cascade leaves it.
    #[tokio::test]
    async fn executor_orphan_manifest_delete_spares_a_tag_younger_than_the_grace() {
        let case = FSRegistryTestCase::new();
        let metadata_store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/raced").unwrap();
        let digest = old_revision(&case, &namespace).await;
        let tag = LinkKind::Tag(Tag::try_new("prod").unwrap());
        seed_links(
            &metadata_store,
            &namespace,
            &[(tag.clone(), digest.clone())],
        )
        .await
        .unwrap();
        age(&case, &digest.blob_ref_path(&namespace, &tag));

        test_executor(case.blob_store(), graced(&metadata_store))
            .apply(Action::DeleteOrphanManifest {
                namespace: namespace.clone(),
                digest: digest.clone(),
            })
            .await
            .unwrap();

        let revision = LinkKind::Digest(digest.clone());
        assert!(
            metadata_store
                .read_link(&namespace, &revision)
                .await
                .is_err()
        );
        assert_eq!(
            metadata_store
                .read_link(&namespace, &tag)
                .await
                .unwrap()
                .target,
            digest
        );
    }

    /// A push tagging `digest`, landed through `store` just before the
    /// revision record's delete: a re-tag racing an orphan-manifest delete.
    struct TagBeforeRevisionDelete {
        store: Arc<MetadataStore>,
        namespace: Namespace,
        digest: Digest,
        fired: AtomicBool,
    }

    #[async_trait]
    impl StoreHook for TagBeforeRevisionDelete {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            let StoreOp::Delete { key } = op else {
                return Ok(());
            };
            if key != self.namespace.revision_record_path(&self.digest)
                || self.fired.swap(true, Ordering::SeqCst)
            {
                return Ok(());
            }
            let tag = Tag::try_new("prod").unwrap();
            // A refused pin fails the push, which the client retries.
            if self
                .store
                .pin_references(
                    &self.namespace,
                    &[(self.digest.clone(), LinkKind::Tag(tag.clone()))],
                )
                .await
                .is_ok()
            {
                self.store
                    .put_tag_entry(&self.namespace, &tag, &self.digest, None)
                    .await
                    .map_err(|e| StorageError::Backend(e.to_string()))?;
            }
            Ok(())
        }
    }

    /// A tag landing on an old orphan after the delete's liveness check must
    /// not end up naming a revision the delete then removes.
    #[tokio::test]
    async fn executor_orphan_manifest_delete_fences_a_tag_landing_mid_delete() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/fenced").unwrap();
            let digest =
                put_blob_direct(&test_case.blob_store(), b"an orphan being retagged").await;
            let revision = LinkKind::Digest(digest.clone());
            seed_links(
                &metadata_store,
                &namespace,
                &[(revision.clone(), digest.clone())],
            )
            .await
            .unwrap();
            let hook = Arc::new(HookedStore::new(
                metadata_store.object_store().clone(),
                TagBeforeRevisionDelete {
                    store: metadata_store.clone(),
                    namespace: namespace.clone(),
                    digest: digest.clone(),
                    fired: AtomicBool::new(false),
                },
            ));

            test_executor(test_case.blob_store(), metadata_store_over(hook))
                .apply(Action::DeleteOrphanManifest {
                    namespace: namespace.clone(),
                    digest,
                })
                .await
                .unwrap();

            let tag = LinkKind::Tag(Tag::try_new("prod").unwrap());
            assert!(
                metadata_store.read_link(&namespace, &tag).await.is_err()
                    || metadata_store
                        .read_link(&namespace, &revision)
                        .await
                        .is_ok(),
                "the tag must not name a deleted revision"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn executor_delete_orphan_manifest_missing_blob_still_removes_links() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let digest = put_blob_direct(&blob_store, b"orphan manifest, missing blob").await;
            let revision = LinkKind::Digest(digest.clone());
            let tag = LinkKind::Tag(Tag::try_new("dangling").unwrap());
            seed_links(
                &metadata_store,
                &namespace,
                &[
                    (revision.clone(), digest.clone()),
                    (tag.clone(), digest.clone()),
                ],
            )
            .await
            .unwrap();
            blob_store.delete_blob(&digest).await.unwrap();

            test_executor(blob_store, metadata_store.clone())
                .apply(Action::DeleteOrphanManifest {
                    namespace: namespace.clone(),
                    digest,
                })
                .await
                .unwrap();

            for link in [revision, tag] {
                assert!(
                    metadata_store.read_link(&namespace, &link).await.is_err(),
                    "{link} must be removed even when the blob is missing"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn executor_delete_orphan_blob_skips_when_reference_appears_between_classification_and_apply()
     {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let content = b"blob that got ownership just in time";
            let digest = put_blob_direct(&blob_store, content).await;

            metadata_store
                .insert_reference(
                    &Namespace::try_new("test-repo/app").unwrap(),
                    &digest,
                    &LinkKind::Blob(digest.clone()),
                )
                .await
                .unwrap();

            let executor = test_executor(blob_store.clone(), metadata_store);

            executor
                .apply(Action::DeleteOrphanBlob(digest.clone()))
                .await
                .unwrap();

            assert!(
                blob_store.read(&digest).await.is_ok(),
                "blob with a reference must not be deleted"
            );
        })
        .await;
    }

    /// Switches the store right before a deletion publishes its marker.
    struct SwitchBeforeClaim {
        store: Arc<MetadataStore>,
        fired: AtomicBool,
    }

    #[async_trait]
    impl StoreHook for SwitchBeforeClaim {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            let claim = matches!(op, StoreOp::Put { key } if key.starts_with(GC_ROOT));
            if claim && !self.fired.swap(true, Ordering::SeqCst) {
                switch_to_in_place_blobs(&self.store).await;
            }
            Ok(())
        }
    }

    /// The listing of references says nothing of the grants another process may
    /// have written since the store switched.
    #[tokio::test]
    async fn executor_delete_orphan_blob_skips_once_the_store_keeps_blobs_in_place() {
        for_each_backend_in(&[BlobLayout::Former], async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let digest = put_blob_direct(&blob_store, b"held by a new grant alone").await;
            let hooked = metadata_store_over(Arc::new(HookedStore::new(
                metadata_store.object_store().clone(),
                SwitchBeforeClaim {
                    store: metadata_store.clone(),
                    fired: AtomicBool::new(false),
                },
            )));

            test_executor(blob_store.clone(), hooked)
                .apply(Action::DeleteOrphanBlob(digest.clone()))
                .await
                .unwrap();

            assert!(metadata_store.switched_now().await.unwrap());
            assert!(blob_store.read(&digest).await.is_ok());
        })
        .await;
    }

    /// A push records that an index uses a manifest before the index is stored.
    #[tokio::test]
    async fn executor_keeps_an_orphan_manifest_a_push_just_used() {
        for_each_backend_in(&[BlobLayout::InPlace], async |test_case| {
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let digest = put_blob_direct(&test_case.blob_store(), b"platform manifest").await;
            let revision = LinkKind::Digest(digest.clone());
            seed_links(
                &metadata_store,
                &namespace,
                &[(revision.clone(), digest.clone())],
            )
            .await
            .unwrap();
            let entry = UseEntry {
                manifest: Digest::sha256_of_bytes(b"index"),
                nonce: UniqueId::at(Utc::now()),
            };
            metadata_store
                .put_use(&namespace, &digest, &entry)
                .await
                .unwrap();

            test_executor(test_case.blob_store(), metadata_store.clone())
                .apply(Action::DeleteOrphanManifest {
                    namespace: namespace.clone(),
                    digest,
                })
                .await
                .unwrap();

            let kept = metadata_store.read_link(&namespace, &revision).await;
            assert!(kept.is_ok());
        })
        .await;
    }

    #[tokio::test]
    async fn executor_restores_no_body_the_digest_does_not_name() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let digest = Digest::sha256_of_bytes(b"a manifest");
            let other = Some("another manifest".to_string());
            metadata_store
                .put_revision(&namespace, &digest, None, None, other)
                .await
                .unwrap();

            let restored = test_executor(blob_store.clone(), metadata_store)
                .apply(Action::RestoreManifestBody {
                    namespace,
                    digest: digest.clone(),
                })
                .await;

            assert!(restored.is_err());
            assert!(blob_store.read(&digest).await.is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn executor_grant_blob_index_link_inserts_when_bytes_exist() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let digest = put_blob_direct(&blob_store, b"granted layer").await;

            let executor = test_executor(blob_store.clone(), metadata_store.clone());
            executor
                .apply(Action::GrantBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::ReferencedBy(digest.clone()),
                })
                .await
                .unwrap();

            let links = metadata_store
                .read_blob_index_namespace(&namespace, &digest)
                .await
                .unwrap();
            assert!(
                links.contains(&LinkKind::ReferencedBy(digest.clone())),
                "the grant must insert the reference entry into the blob index"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn executor_grant_blob_index_link_skips_when_bytes_were_reclaimed() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            // A digest the reconcile classified for a grant whose bytes a
            // concurrent reclaim deleted before this apply: the under-lock
            // re-check must refuse to resurrect a reference to the absent blob.
            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let digest = Digest::from_str(
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            )
            .unwrap();

            let executor = test_executor(blob_store.clone(), metadata_store.clone());
            executor
                .apply(Action::GrantBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::ReferencedBy(digest.clone()),
                })
                .await
                .unwrap();

            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &digest)
                    .await
                    .is_err(),
                "no index entry must be created for a blob with no bytes"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn executor_delete_orphan_referrer_removes_referrer_link() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/referrer-exec").unwrap();
            let subject = put_blob_direct(&blob_store, b"subject for referrer exec").await;
            let referrer = put_blob_direct(&blob_store, b"referrer for referrer exec").await;
            let link = LinkKind::Referrer {
                subject: subject.clone(),
                referrer: referrer.clone(),
            };
            seed_links(
                &metadata_store,
                &namespace,
                &[
                    (LinkKind::Digest(subject.clone()), subject.clone()),
                    (link.clone(), referrer.clone()),
                ],
            )
            .await
            .unwrap();

            test_executor(blob_store, metadata_store.clone())
                .apply(Action::DeleteOrphanReferrer {
                    namespace: namespace.clone(),
                    subject,
                    referrer,
                })
                .await
                .unwrap();

            assert!(metadata_store.read_link(&namespace, &link).await.is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn enqueue_replication_delete_stamps_source_ts_for_receiver_lww() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let (job_store, _job_dir) = standalone_job_store("scrub-source-ts");

            let executor = Executor::new(blob_store, metadata_store, job_store.clone(), None);

            executor
                .apply(Action::Job(JobAction::EnqueueReplicationDelete {
                    downstream: "mirror".to_string(),
                    namespace: Namespace::try_new("ns/app").unwrap(),
                    tag: Tag::try_new("stray").unwrap(),
                }))
                .await
                .unwrap();

            let claimed = job_store
                .claim_one(Queue::Replication)
                .await
                .unwrap()
                .claimed
                .expect("a delete job must be enqueued");

            assert_eq!(claimed.envelope.kind, REPLICATION_DELETE_MANIFEST_KIND);
            let source_ts = claimed.envelope.payload.get("source_ts").cloned();
            let source_ts = source_ts
                .as_ref()
                .and_then(Value::as_str)
                .expect("prune delete payload must carry a source_ts (not None)");
            assert!(
                DateTime::parse_from_rfc3339(source_ts).is_ok(),
                "source_ts must be a valid RFC 3339 timestamp; got {source_ts}"
            );
        })
        .await;
    }

    /// Each apply stamps a fresh decision-time `source_ts`, so this pins that
    /// the prune `lock_key` excludes it: a second run against a still-failing
    /// downstream must coalesce, not stack a second job per tag.
    #[tokio::test]
    async fn prune_delete_enqueues_coalesce_while_one_is_pending() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let (job_store, _job_dir) = standalone_job_store("scrub-prune-coalesce");

            let executor = Executor::new(blob_store, metadata_store, job_store.clone(), None);

            for _ in 0..2 {
                executor
                    .apply(Action::Job(JobAction::EnqueueReplicationDelete {
                        downstream: "mirror".to_string(),
                        namespace: Namespace::try_new("ns/app").unwrap(),
                        tag: Tag::try_new("stray").unwrap(),
                    }))
                    .await
                    .unwrap();
            }

            assert_eq!(
                job_store
                    .count_pending(Queue::Replication, 0)
                    .await
                    .unwrap(),
                1,
                "two prune-delete enqueues for the same (downstream, namespace, tag) \
                 must coalesce into a single pending job"
            );
        })
        .await;
    }

    /// Builds an orphan-shaped replication push envelope.
    fn orphan_push_envelope() -> JobEnvelope {
        let job = ReplicationJob::Push {
            target: ReplicationTarget {
                downstream: "removed".to_string(),
                namespace: Namespace::try_new("ns/app").unwrap(),
                tag: Some(Tag::try_new("v1").unwrap()),
                digest: None,
                source_ts: None,
            },
        };
        build_envelope(&job).unwrap()
    }

    /// Builds an orphan-shaped pull-through cache-fill envelope.
    fn orphan_cache_envelope() -> JobEnvelope {
        let payload = CacheFetchBlobPayload {
            namespace: Namespace::try_new("ns/app").unwrap(),
            digest: "sha256:1111111111111111111111111111111111111111111111111111111111111111"
                .parse()
                .unwrap(),
        };
        JobEnvelope::try_new(
            Queue::Cache,
            CACHE_FETCH_BLOB_KIND,
            "cache.ns/app",
            &payload,
        )
        .unwrap()
    }

    fn delete_orphan_action(queue: Queue, state: JobState, storage_key: String) -> Action {
        Action::Job(JobAction::DeleteOrphanJob {
            queue,
            state,
            storage_key,
            reason: "configuration no longer resolves this job".to_string(),
        })
    }

    #[tokio::test]
    async fn executor_delete_orphan_job_removes_pending_jobs_on_both_queues() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let (job_store, _job_dir) = standalone_job_store("scrub-orphan");

            let executor = Executor::new(blob_store, metadata_store, job_store.clone(), None);

            for (queue, envelope) in [
                (Queue::Replication, orphan_push_envelope()),
                (Queue::Cache, orphan_cache_envelope()),
            ] {
                job_store.enqueue(envelope).await.unwrap();
                let keys = job_store.list_pending(queue, 10).await.unwrap();
                assert_eq!(keys.len(), 1);

                executor
                    .apply(delete_orphan_action(
                        queue,
                        JobState::Pending,
                        keys[0].clone(),
                    ))
                    .await
                    .unwrap();

                assert_eq!(
                    job_store.count_pending(queue, 0).await.unwrap(),
                    0,
                    "the pending orphan job on '{queue}' must be deleted"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn executor_delete_orphan_job_removes_failed_jobs_on_both_queues() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let (job_store, _job_dir) = standalone_job_store("scrub-orphan");

            let executor = Executor::new(blob_store, metadata_store, job_store.clone(), None);

            for (queue, mut envelope) in [
                (Queue::Replication, orphan_push_envelope()),
                (Queue::Cache, orphan_cache_envelope()),
            ] {
                // A single-attempt job failed once dead-letters under its
                // original key.
                envelope.max_attempts = Some(1);
                job_store.enqueue(envelope).await.unwrap();
                let claimed = job_store
                    .claim_one(queue)
                    .await
                    .unwrap()
                    .claimed
                    .expect("the job must be claimable");
                let outcome = job_store.fail(claimed, "simulated failure").await.unwrap();
                assert!(matches!(outcome, FailOutcome::MovedToDeadLetter));

                let failed_keys = job_store
                    .list_failed_page(queue, 10, None)
                    .await
                    .unwrap()
                    .items;
                assert_eq!(failed_keys.len(), 1);

                executor
                    .apply(delete_orphan_action(
                        queue,
                        JobState::Failed,
                        failed_keys[0].clone(),
                    ))
                    .await
                    .unwrap();

                let failed_keys = job_store
                    .list_failed_page(queue, 10, None)
                    .await
                    .unwrap()
                    .items;
                assert!(
                    failed_keys.is_empty(),
                    "the dead-lettered orphan job on '{queue}' must be deleted"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn executor_delete_orphan_job_tolerates_stale_key() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let (job_store, _job_dir) = standalone_job_store("scrub-orphan");

            let executor = Executor::new(blob_store, metadata_store, job_store, None);

            for queue in [Queue::Replication, Queue::Cache] {
                for state in [JobState::Pending, JobState::Failed] {
                    executor
                        .apply(delete_orphan_action(
                            queue,
                            state,
                            "0000000000000000-already-gone".to_string(),
                        ))
                        .await
                        .expect("a stale storage_key must be tolerated, not an error");
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn quarantine_key_moves_object_under_lost_and_found() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let executor = test_executor(blob_store.clone(), metadata_store.clone());

            let key = "junk/unexpected-object";
            metadata_store
                .object_store()
                .put(key, Bytes::from_static(b"alien"))
                .await
                .unwrap();

            executor
                .apply(Action::QuarantineKey {
                    store: WalkedStore::Metadata,
                    key: key.to_string(),
                })
                .await
                .unwrap();

            let objects = metadata_store.object_store();
            assert!(objects.get(key).await.is_err(), "original key must be gone");
            assert_eq!(
                objects
                    .get(&format!("{LOST_AND_FOUND_PREFIX}/{key}"))
                    .await
                    .unwrap(),
                b"alien",
                "bytes must be preserved under the lost-and-found prefix"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn delete_corrupt_object_removes_key_in_named_store() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let executor = test_executor(blob_store.clone(), metadata_store.clone());

            let key = "v2/repositories/junk-ns/_manifests/tags/x/current/link";
            blob_store
                .object_store()
                .put(key, Bytes::from_static(b"not json"))
                .await
                .unwrap();

            executor
                .apply(Action::DeleteCorruptObject {
                    store: WalkedStore::Blob,
                    key: key.to_string(),
                })
                .await
                .unwrap();

            assert!(blob_store.object_store().get(key).await.is_err());
        })
        .await;
    }
}
