//! Reclaims the blobs no manifest uses, while the registry serves.
//!
//! Deleting a manifest has its blobs evaluated. A grant no use keeps is
//! condemned, so that the next client told that the blob is there takes that
//! back; one collector window later it closes, so that no new manifest relies
//! on it, and goes if it still has no use; then the bytes go if no grant names
//! them. Each step is a job of its own, safe to run again at any time and by
//! any number of processes at once, and none relies on an earlier one having
//! ended: [`grants`](crate::registry::metadata_store::grants) says why no order
//! of steps deletes bytes in use.

use std::collections::BTreeSet;
use std::fmt::{self, Display, Formatter};
use std::pin::pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::future::try_join_all;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio::try_join;
use tracing::{debug, error, info, warn};

use angos_oci::{Digest, Manifest, Namespace, Tag};
use angos_storage::ObjectStore;

use crate::command::maintenance::categorize::{KeyCategory, categorize};
use crate::jobs::Queue;
use crate::jobs::store::{Error as JobError, JOBS_ROOT, JobEnvelope, JobHandler, JobStore};
use crate::metrics_provider::metrics_provider;
use crate::registry::Error;
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{
    DATA_ROOT, DigestExt, GrantId, LAYOUT_KEY, LOST_AND_FOUND_PREFIX, OWN_ROOT, OwnEntry,
    Placement, ReclaimEntry, UP_ROOT, USE_ROOT, UniqueId, UseEntry, parse_holder_key,
};
use crate::registry::manifest::{parse_stored, referenced_digests};
use crate::registry::metadata_store::grants::{Grant, GrantKey, GrantState, OwnListing};
use crate::registry::metadata_store::uses::Uses;
use crate::registry::metadata_store::{LinkKind, MetadataStore};

/// Blobs of one deleted manifest evaluated at once, and manifests read at once
/// to learn what they use.
const CONCURRENCY: usize = 16;

/// A step of the collector, as the queue carries it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum GcJob {
    /// `manifest` was deleted from `namespace`, so `blobs` lost a use.
    ManifestGone {
        namespace: Namespace,
        manifest: Digest,
        blobs: Vec<Digest>,
    },
    /// The namespace may have no use left for the blob.
    Evaluate {
        namespace: Namespace,
        digest: Digest,
    },
    /// The grant may have no use left.
    Close {
        namespace: Namespace,
        digest: Digest,
        grant: GrantId,
    },
    /// The bytes may have no grant left.
    Bytes {
        digest: Digest,
        placement: Placement,
    },
    /// Manifests stored in the namespace under the former layout may lack the
    /// key of a blob they use. Writes the missing ones.
    Learn { namespace: Namespace },
}

impl Display for GcJob {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            GcJob::ManifestGone {
                namespace,
                manifest,
                ..
            } => write!(f, "release what '{namespace}' held for '{manifest}' alone"),
            GcJob::Evaluate { namespace, digest } => write!(
                f,
                "release '{digest}' from '{namespace}', where no manifest uses it"
            ),
            GcJob::Close {
                namespace, digest, ..
            } => write!(f, "finish releasing '{digest}' from '{namespace}'"),
            GcJob::Bytes { digest, placement } => write!(
                f,
                "delete the bytes of '{digest}' at '{}', which nothing holds",
                placement.path(digest)
            ),
            GcJob::Learn { namespace } => {
                write!(f, "learn what the manifests of '{namespace}' use")
            }
        }
    }
}

impl GcJob {
    const MANIFEST_GONE: &str = "gc.manifest_gone";
    const EVALUATE: &str = "gc.evaluate";
    const CLOSE: &str = "gc.close";
    const BYTES: &str = "gc.bytes";
    const LEARN: &str = "gc.learn";
    const KINDS: [&str; 5] = [
        Self::MANIFEST_GONE,
        Self::EVALUATE,
        Self::CLOSE,
        Self::BYTES,
        Self::LEARN,
    ];

    fn kind(&self) -> &'static str {
        match self {
            GcJob::ManifestGone { .. } => Self::MANIFEST_GONE,
            GcJob::Evaluate { .. } => Self::EVALUATE,
            GcJob::Close { .. } => Self::CLOSE,
            GcJob::Bytes { .. } => Self::BYTES,
            GcJob::Learn { .. } => Self::LEARN,
        }
    }

    fn close(namespace: &Namespace, digest: &Digest, grant: GrantId) -> Self {
        GcJob::Close {
            namespace: namespace.clone(),
            digest: digest.clone(),
            grant,
        }
    }

    fn evaluate(namespace: &Namespace, digest: &Digest) -> Self {
        GcJob::Evaluate {
            namespace: namespace.clone(),
            digest: digest.clone(),
        }
    }

    fn bytes(digest: &Digest, placement: Placement) -> Self {
        GcJob::Bytes {
            digest: digest.clone(),
            placement,
        }
    }
}

/// How giving a namespace a grant on stored bytes ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mounted {
    Grant(GrantKey),
    /// Refused, because a step of the collector looks whether the bytes can go.
    /// They may stay, so asking again a moment later may succeed.
    Reclaiming,
    /// What held the bytes is gone, or they are.
    Gone,
}

/// How closing a grant ended.
enum Closed {
    Deleted(Leftovers),
    /// Another run had deleted it.
    Gone,
    /// It was wanted after all, so a new grant took its place, or will.
    Reissued,
    /// An older scrub took keys of this layout away, perhaps the very use that
    /// keeps the grant.
    Undecided,
}

/// Whether clients get their window to come back before a grant goes.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Notice {
    Required,
    /// A client asked for the deletion.
    Waived,
}

/// The keys that outlive the grant `id` they were about.
struct Leftovers {
    id: GrantId,
    condemned: Vec<UniqueId>,
    uses: Vec<UseEntry>,
}

/// What still holds some bytes, the strongest hold last.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Holders {
    None,
    /// Only a mount or a push that may still be running.
    InFlight,
    Some,
}

pub struct Collector {
    pub blob_store: Arc<BlobStore>,
    pub metadata_store: Arc<MetadataStore>,
    jobs: Arc<JobStore>,
}

impl Collector {
    pub fn new(
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        jobs: Arc<JobStore>,
    ) -> Self {
        Self {
            blob_store,
            metadata_store,
            jobs,
        }
    }

    /// Queue `job` for `at`.
    pub async fn run_at(&self, job: &GcJob, at: DateTime<Utc>) -> Result<(), JobError> {
        let kind = job.kind();
        let envelope = match job {
            // One walk of a namespace is enough, for the whole registry.
            GcJob::Learn { namespace } => {
                JobEnvelope::try_new(Queue::Gc, kind, &format!("{kind}.{namespace}"), job)?
            }
            // A job that coalesced into one already due would run before what
            // it is to see.
            _ => JobEnvelope::try_new_standalone(Queue::Gc, kind, job)?,
        };
        let envelope = JobEnvelope {
            // A dead-lettered step would leave what it reclaims for good.
            max_attempts: Some(u32::MAX),
            ..envelope
        };
        self.jobs.enqueue_at(envelope, at).await
    }

    /// Queue `job` for when every request that runs at `now` has ended.
    pub async fn run_after_requests(
        &self,
        job: &GcJob,
        now: DateTime<Utc>,
    ) -> Result<(), JobError> {
        let window = self.metadata_store.settings.request_window();
        self.run_at(job, now + window * 2).await
    }

    /// Queue `job` once more, which could not be settled at `now`.
    async fn run_again(&self, job: &GcJob, now: DateTime<Utc>) -> Result<(), JobError> {
        let window = self.metadata_store.settings.request_window();
        self.run_at(job, now + window).await
    }

    /// Run `job` as of `now`.
    pub async fn run(&self, job: &GcJob, now: DateTime<Utc>) -> Result<(), Error> {
        match job {
            GcJob::ManifestGone {
                namespace,
                manifest,
                blobs,
            } => {
                self.manifest_gone(job, namespace, manifest, blobs, now)
                    .await
            }
            GcJob::Evaluate { namespace, digest } => self.evaluate(namespace, digest, now).await,
            GcJob::Close {
                namespace,
                digest,
                grant,
            } => self.close(namespace, digest, *grant, now).await,
            GcJob::Bytes { digest, placement } => self.bytes(digest, *placement, now).await,
            GcJob::Learn { namespace } => self.learn(namespace, now).await,
        }
    }

    /// Follow up on a deleted manifest, unless a push brought it back. The job
    /// is queued before the record goes, so a record still there is also one
    /// whose deletion never happened.
    async fn manifest_gone(
        &self,
        job: &GcJob,
        namespace: &Namespace,
        manifest: &Digest,
        blobs: &[Digest],
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if self
            .metadata_store
            .revision_exists(namespace, manifest)
            .await?
        {
            return Ok(());
        }
        // Here, and not once for each blob.
        if !self.metadata_store.uses_known(namespace).await? {
            return self.after_learning(job, namespace, now).await;
        }
        let evaluations: Vec<_> = blobs
            .iter()
            .map(|blob| self.evaluate(namespace, blob, now))
            .collect();
        let () = stream::iter(evaluations)
            .buffer_unordered(CONCURRENCY)
            .try_collect()
            .await?;
        // The body 1.14 reads. Any record of the manifest still backs a
        // reference key, in this namespace or another, which keeps it.
        let body = GcJob::bytes(manifest, Placement::Digest);
        Ok(self.run_after_requests(&body, now).await?)
    }

    /// Start closing `namespace`'s grants of `digest` if nothing uses it.
    pub async fn evaluate(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let evaluate = GcJob::evaluate(namespace, digest);
        let Some(uses) = self.settled_uses(&evaluate, namespace, digest, now).await? else {
            return Ok(());
        };
        if uses == Uses::Recorded {
            return Ok(());
        }
        let grants = store.grants(namespace, digest).await?.grants();
        for grant in &grants {
            // Whatever the grant's state, since the run that set it may have
            // died with no job left to go on. For young uses too: if their push
            // died, nothing else looks at the grant again.
            self.close_later(namespace, digest, grant, now).await?;
            if grant.state == GrantState::Open && matches!(uses, Uses::Dead(_)) {
                // Second, so that a crash leaves no condemned grant without a
                // job.
                self.condemn(namespace, digest, grant.key.id(), now).await?;
            }
        }
        // Bytes that 1.14 references alone held go with no grant.
        if !store
            .listed_ref_entries(namespace, digest)
            .await?
            .is_empty()
        {
            let bytes = GcJob::bytes(digest, Placement::Digest);
            self.run_after_requests(&bytes, now).await?;
        }
        match uses {
            Uses::Dead(dead) if grants.is_empty() => {
                store.delete_uses(namespace, digest, &dead).await
            }
            Uses::Young if grants.is_empty() => Ok(self.run_again(&evaluate, now).await?),
            _ => Ok(()),
        }
    }

    /// Queue the close of a grant that nothing uses at `now` for when it was
    /// condemned long enough.
    async fn close_later(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: &Grant,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let condemned = match (grant.state, grant.condemned.iter().min()) {
            (GrantState::Condemned, Some(oldest)) => oldest.created_at(),
            _ => now,
        };
        let close = GcJob::close(namespace, digest, grant.key.id());
        if grant.state == GrantState::Closing {
            return Ok(self.run_again(&close, now).await?);
        }
        let due = condemned + self.metadata_store.settings.gc_window();
        Ok(self.run_at(&close, due.max(now)).await?)
    }

    async fn condemn(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: GrantId,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let nonce = UniqueId::at(now);
        self.metadata_store
            .put_own(namespace, digest, &OwnEntry::Condemned { id, nonce })
            .await
    }

    /// Whether clients had the whole window to come back after they were last
    /// told that the blob is there.
    fn condemned_long_enough(&self, grant: &Grant, now: DateTime<Utc>) -> bool {
        let window = self.metadata_store.settings.gc_window();
        grant
            .condemned
            .iter()
            .any(|condemned| now - condemned.created_at() >= window)
    }

    /// Delete the grant `id` if nothing uses the blob and it was condemned long
    /// enough ago. One still open is condemned now and looked at again later.
    async fn close(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: GrantId,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let listing = store.grants(namespace, digest).await?;
        let Some(grant) = grant_of(&listing, id) else {
            return self
                .finish_deletion(namespace, digest, id, &listing.condemned(id), now)
                .await;
        };
        let close = GcJob::close(namespace, digest, id);
        if grant.state != GrantState::Closing {
            let Some(uses) = self.settled_uses(&close, namespace, digest, now).await? else {
                return Ok(());
            };
            if !matches!(uses, Uses::Dead(_)) {
                if uses == Uses::Young {
                    let window = store.settings.gc_window();
                    self.run_at(&close, now + window).await?;
                }
                return store
                    .delete_condemned(namespace, digest, id, &grant.condemned)
                    .await;
            }
            if !self.condemned_long_enough(&grant, now) {
                self.close_later(namespace, digest, &grant, now).await?;
                if grant.state == GrantState::Open {
                    self.condemn(namespace, digest, id, now).await?;
                }
                return Ok(());
            }
        }
        let closed = self
            .shut(namespace, digest, &grant, Notice::Required, now)
            .await?;
        match closed {
            Closed::Deleted(leftovers) => {
                self.delete_leftovers(namespace, digest, &leftovers).await
            }
            Closed::Gone | Closed::Reissued => Ok(()),
            Closed::Undecided => {
                warn!("Not reclaiming the grant of '{namespace}' on {digest} yet: {QUARANTINED}");
                Ok(self.run_again(&close, now).await?)
            }
        }
    }

    /// Mark the grant closing, then decide: from the marker on, no push relies
    /// on the grant without its use showing here, and no client is told that
    /// the blob is there. [`Notice::Required`] also asks that no client was told
    /// so since the grant was condemned.
    async fn shut(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: &Grant,
        notice: Notice,
        now: DateTime<Utc>,
    ) -> Result<Closed, Error> {
        let store = &self.metadata_store;
        let id = grant.key.id();
        store
            .put_own(namespace, digest, &OwnEntry::Closing(id))
            .await?;
        let (uses, listing) = try_join!(
            store.uses(namespace, digest, now),
            store.grants(namespace, digest),
        )?;
        let Some(grant) = grant_of(&listing, id) else {
            self.finish_deletion(namespace, digest, id, &listing.condemned(id), now)
                .await?;
            return Ok(Closed::Gone);
        };
        let dead = match uses {
            Uses::Dead(dead)
                if notice == Notice::Waived || self.condemned_long_enough(&grant, now) =>
            {
                dead
            }
            _ => {
                self.reissue(namespace, digest, &grant, &uses, now).await?;
                return Ok(Closed::Reissued);
            }
        };
        let bytes = GcJob::bytes(digest, grant.key.placement());
        let (quarantined, ()) = try_join!(
            // After the listings: a quarantine copies a key before deleting it,
            // so one they missed is there by now.
            self.quarantined(),
            // Before the grant goes, for nothing else comes back to the bytes.
            async { Ok(self.run_after_requests(&bytes, now).await?) },
        )?;
        if quarantined {
            return Ok(Closed::Undecided);
        }
        store.delete_grant(namespace, digest, grant.key).await?;
        Ok(Closed::Deleted(Leftovers {
            id,
            condemned: grant.condemned,
            uses: dead,
        }))
    }

    /// Delete what a grant that [`Self::shut`] deleted leaves behind.
    async fn delete_leftovers(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        leftovers: &Leftovers,
    ) -> Result<(), Error> {
        let Leftovers {
            id,
            condemned,
            uses,
        } = leftovers;
        let store = &self.metadata_store;
        try_join!(
            store.delete_markers(namespace, digest, *id, condemned),
            store.delete_uses(namespace, digest, uses),
        )?;
        Ok(())
    }

    /// Replace a closing grant that is wanted. The marker cannot be taken back
    /// instead: another run may have seen no use yet and be about to delete
    /// the grant, which it can only do to this id.
    async fn reissue(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: &Grant,
        uses: &Uses,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let (key, id) = (grant.key, grant.key.id());
        // No new grant may name missing bytes.
        let stored = match self.blob_store.size_at(digest, key.placement()).await {
            Ok(size) => size,
            Err(Error::BlobUnknown) => {
                return self.settle_lost(namespace, digest, grant, uses, now).await;
            }
            Err(e) => return Err(e),
        };
        let size = key.size().unwrap_or(stored);
        let mounted = self
            .mount_grant((namespace, digest), namespace, key, size, now)
            .await?;
        if matches!(mounted, Mounted::Grant(_)) {
            store.delete_grant(namespace, digest, key).await?;
        } else if store.grant_exists(namespace, digest, key).await? {
            // Someone looks whether its bytes can go, and finds that they
            // cannot. The marker stays for as long as the grant does.
            let close = GcJob::close(namespace, digest, id);
            return Ok(self.run_again(&close, now).await?);
        }
        store
            .delete_markers(namespace, digest, id, &grant.condemned)
            .await
    }

    /// What becomes of a closing grant whose bytes are gone: it goes too, but
    /// for one a manifest uses, which tells an operator what was lost.
    async fn settle_lost(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: &Grant,
        uses: &Uses,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        match uses {
            Uses::Recorded => {
                error!(
                    "'{namespace}' holds {digest}, whose bytes are gone: only another upload of \
                     the blob brings it back"
                );
                Ok(())
            }
            Uses::Young => {
                let evaluate = GcJob::evaluate(namespace, digest);
                Ok(self.run_again(&evaluate, now).await?)
            }
            // An older scrub took the bytes, perhaps, or the use.
            Uses::Dead(_) if self.quarantined().await? => {
                let close = GcJob::close(namespace, digest, grant.key.id());
                Ok(self.run_again(&close, now).await?)
            }
            Uses::Dead(dead) => {
                store.delete_grant(namespace, digest, grant.key).await?;
                store
                    .delete_markers(namespace, digest, grant.key.id(), &grant.condemned)
                    .await?;
                store.delete_uses(namespace, digest, dead).await
            }
        }
    }

    /// Give `namespace` a grant on the bytes `source` holds for
    /// `source_namespace`. `size` is what the source records, or for a legacy
    /// one what the bytes say.
    pub async fn mount_grant(
        &self,
        blob: (&Namespace, &Digest),
        source_namespace: &Namespace,
        source: GrantKey,
        size: u64,
        now: DateTime<Utc>,
    ) -> Result<Mounted, Error> {
        let (_, digest) = blob;
        let store = &self.metadata_store;
        let held = store.grant_exists(source_namespace, digest, source);
        self.mount_bytes(blob, source.placement(), size, now, held)
            .await
    }

    /// Give `namespace` a grant on bytes that `there` says are still there.
    ///
    /// The three steps are one after the other. The pending key first: from
    /// then on no new reclaim ends in a deletion. Then the reclaims that may
    /// have started before it. `there` last: were it asked beside them, one
    /// could delete the bytes and be gone between its answer and the listing's.
    pub async fn mount_bytes(
        &self,
        (namespace, digest): (&Namespace, &Digest),
        placement: Placement,
        size: u64,
        now: DateTime<Utc>,
        there: impl Future<Output = Result<bool, Error>>,
    ) -> Result<Mounted, Error> {
        let store = &self.metadata_store;
        let pending = OwnEntry::Pending {
            id: UniqueId::generate(),
            placement,
            size,
        };
        // No manifest may follow, and then nothing else comes back to the grant.
        let evaluate = GcJob::evaluate(namespace, digest);
        let started = Instant::now();
        let (kept, ()) = try_join!(
            async {
                store.put_own(namespace, digest, &pending).await?;
                let reclaiming = store.reclaiming(digest, placement, now).await?;
                Ok(if reclaiming { None } else { Some(there.await?) })
            },
            async { Ok::<_, Error>(self.run_after_requests(&evaluate, now).await?) },
        )?;
        let mounted = match kept {
            None => Mounted::Reclaiming,
            Some(true) if !store.settings.outlasts_a_request(started) => {
                // Its id is drawn now, so it lists after the pending key and no
                // listing can miss both.
                let grant = store.put_grant(namespace, digest, placement, size).await?;
                Mounted::Grant(grant)
            }
            Some(_) => Mounted::Gone,
        };
        // A pending key left behind expires.
        if let Err(e) = store.delete_own(namespace, digest, &pending).await {
            warn!("Failed to delete a settled mount of {digest} in '{namespace}': {e}");
        }
        Ok(mounted)
    }

    /// Delete what a grant that is gone left behind: the run that deleted it
    /// may have stopped there.
    async fn finish_deletion(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: GrantId,
        condemned: &[UniqueId],
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        store
            .delete_markers(namespace, digest, id, condemned)
            .await?;
        let done = match store.uses(namespace, digest, now).await? {
            Uses::Recorded => true,
            Uses::Young => false,
            Uses::Dead(dead) => dead.is_empty(),
        };
        if !done {
            let evaluate = GcJob::evaluate(namespace, digest);
            self.run_again(&evaluate, now).await?;
        }
        Ok(())
    }

    /// [`MetadataStore::uses`], but [`Uses::Dead`] only once every manifest of
    /// the namespace has told what it uses. Until then this queues the walk that
    /// has them tell, `job` again behind it, and answers `None`.
    async fn settled_uses(
        &self,
        job: &GcJob,
        namespace: &Namespace,
        digest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<Option<Uses>, Error> {
        let store = &self.metadata_store;
        let uses = store.uses(namespace, digest, now).await?;
        if !matches!(uses, Uses::Dead(_)) || store.uses_known(namespace).await? {
            return Ok(Some(uses));
        }
        self.after_learning(job, namespace, now).await?;
        Ok(None)
    }

    /// Queue `job` again behind the walk that learns what the manifests of
    /// `namespace` use, which all jobs that need it share.
    async fn after_learning(
        &self,
        job: &GcJob,
        namespace: &Namespace,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let learn = GcJob::Learn {
            namespace: namespace.clone(),
        };
        self.run_at(&learn, now).await?;
        Ok(self.run_again(job, now).await?)
    }

    /// Have every manifest of `namespace` tell what it uses. One that is
    /// unreadable leaves that open, and has the namespace walked again a
    /// request later.
    async fn learn(&self, namespace: &Namespace, now: DateTime<Utc>) -> Result<(), Error> {
        let store = &self.metadata_store;
        if store.uses_known(namespace).await? {
            return Ok(());
        }
        // First, so that a job in need of the uses joins that walk instead of
        // queueing one right behind this.
        let learn = GcJob::Learn {
            namespace: namespace.clone(),
        };
        self.run_again(&learn, now).await?;
        // Until then a push of the former layout may store a manifest behind
        // the walk.
        if !store.collects().await? {
            return Ok(());
        }
        let mut walked = pin!(
            store
                .stream_revisions(namespace)
                .map_ok(|manifest| async move {
                    let recovered = self.recover_uses(namespace, &manifest, now).await;
                    Ok((manifest, recovered))
                })
                .try_buffer_unordered(CONCURRENCY)
        );
        let mut unreadable = Vec::new();
        while let Some((manifest, recovered)) = walked.try_next().await? {
            if let Err(e) = recovered {
                unreadable.push(format!("{manifest} ({e})"));
            }
        }
        if unreadable.is_empty() {
            return store.set_uses_known(namespace).await;
        }
        error!(
            "Nothing of '{namespace}' is reclaimed while manifests of it are unreadable: {}",
            unreadable.join(", ")
        );
        Ok(())
    }

    /// Write the uses of a manifest that a push of the former layout stored
    /// without telling of them all.
    async fn recover_uses(
        &self,
        namespace: &Namespace,
        manifest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let Some(record) = store.revision_record(namespace, manifest).await? else {
            return Ok(());
        };
        if record.nonce.is_some() {
            return Ok(());
        }
        let body = match self.blob_store.manifest_body(manifest, record.body).await {
            Ok(body) => body,
            // Nobody can pull that image, so it keeps nothing.
            Err(Error::BlobUnknown) => return Ok(()),
            Err(e) => return Err(e),
        };
        let parsed = Manifest::from_slice(&body).map_err(|e| Error::Corrupt(e.to_string()))?;
        for blob in referenced_digests(&parsed) {
            store.recover_use(namespace, &blob, manifest, now).await?;
        }
        Ok(())
    }

    /// Delete the bytes at `placement` if nothing holds them. The reclaim key
    /// comes first and goes last, so no mount grants them meanwhile: were the
    /// listing alone to tell, a hold could move behind it, from a namespace not
    /// listed yet to one that was.
    async fn bytes(
        &self,
        digest: &Digest,
        placement: Placement,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let reclaim = ReclaimEntry {
            nonce: UniqueId::at(now),
            placement,
        };
        let started = Instant::now();
        store.put_reclaim(digest, &reclaim).await?;
        let unheld = self.check_unheld(digest, placement, now).await;
        if let Ok(true) = unheld {
            if store.settings.outlasts_a_request(started) {
                // The key may expire before the deletion takes effect.
                self.run_again(&GcJob::bytes(digest, placement), now)
                    .await?;
            } else {
                self.delete_bytes(digest, placement, now).await?;
            }
        }
        // Not after an error of the deletion, which may still take effect.
        store.delete_reclaim(digest, &reclaim).await?;
        let unheld = unheld?;
        if placement == Placement::Digest && !self.restore_body(digest, now).await? && unheld {
            self.run_again(&GcJob::bytes(digest, placement), now)
                .await?;
        }
        Ok(())
    }

    /// Write the body of the manifest `digest` back to the digest path, where
    /// 1.14 reads it, if it is missing there: a push may have written it right
    /// before the deletion. `false` if its record may be still to come.
    async fn restore_body(&self, digest: &Digest, now: DateTime<Utc>) -> Result<bool, Error> {
        match self.blob_store.size_at(digest, Placement::Digest).await {
            Ok(_) => return Ok(true),
            Err(Error::BlobUnknown) => {}
            Err(e) => return Err(e),
        }
        let store = &self.metadata_store;
        let dir = digest.blob_ref_dir();
        let mut keys = store.object_store().list_all(&dir);
        let mut settled = true;
        while let Some(key) = keys.try_next().await? {
            let Some((namespace, LinkKind::Digest(_))) = digest.parse_blob_ref(&key) else {
                continue;
            };
            let Ok(namespace) = Namespace::try_new(&namespace) else {
                continue;
            };
            let Some(record) = store.revision_record(&namespace, digest).await? else {
                let key = format!("{dir}/{key}");
                settled &= !store.key_may_be_in_flight(&key, now).await?;
                continue;
            };
            if let Some(body) = record.body {
                self.blob_store.put_blob(digest, Bytes::from(body)).await?;
                return Ok(true);
            }
        }
        Ok(settled)
    }

    /// Whether nothing holds the bytes at `placement`. Queues the question
    /// again if what does may be gone later.
    async fn check_unheld(
        &self,
        digest: &Digest,
        placement: Placement,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let mut holders = match placement {
            Placement::Digest => self.former_holders(digest, now).await?,
            Placement::Id(_) => Holders::None,
        };
        if holders == Holders::None {
            holders = self.granted_holders(digest, Some(placement), now).await?;
        }
        let again = match holders {
            Holders::Some => return Ok(false),
            // If it died, nothing else comes back to these bytes.
            Holders::InFlight => true,
            // After the listings, as in `shut`.
            Holders::None => self.quarantined().await?,
        };
        if again {
            if holders == Holders::None {
                warn!("Not reclaiming the bytes of {digest} at '{placement}' yet: {QUARANTINED}");
            }
            self.run_again(&GcJob::bytes(digest, placement), now)
                .await?;
        }
        Ok(!again)
    }

    async fn delete_bytes(
        &self,
        digest: &Digest,
        placement: Placement,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let size = match self.blob_store.size_at(digest, placement).await {
            Ok(size) => Some(size),
            Err(Error::BlobUnknown) => None,
            Err(e) => return Err(e),
        };
        self.blob_store.delete_at(digest, placement).await?;
        if let Some(size) = size {
            info!("Deleted the {size} bytes of {digest} at '{placement}', which nothing held");
            metrics_provider().gc_reclaimed_blobs_total.inc();
            metrics_provider().gc_reclaimed_bytes_total.inc_by(size);
        }
        // The listing of a layer's files tells of the digest, wherever its
        // bytes are, and is made again when asked for.
        if self.granted_holders(digest, None, now).await? == Holders::None
            && self.former_holders(digest, now).await? == Holders::None
        {
            self.metadata_store.delete_listing(digest).await?;
        }
        Ok(())
    }

    /// What 1.14 keys hold the bytes at the digest path. Those that hold
    /// nothing are left to scrub: their names are used again, so deleting one
    /// here could delete that of a push that just wrote it.
    ///
    /// Many are asked at once: a base layer collects one per manifest that ever
    /// named it, and a run that outlasts a request has to start again.
    async fn former_holders(&self, digest: &Digest, now: DateTime<Utc>) -> Result<Holders, Error> {
        let dir = digest.blob_ref_dir();
        let mut found = self
            .metadata_store
            .object_store()
            .list_all(&dir)
            .map_err(Error::from)
            .map_ok(|key| async move { self.former_holder(digest, &key, now).await })
            .try_buffer_unordered(CONCURRENCY);
        let mut holders = Holders::None;
        while let Some(holder) = found.try_next().await? {
            holders = holders.max(holder);
            if holders == Holders::Some {
                break;
            }
        }
        Ok(holders)
    }

    /// How the 1.14 key `key`, relative to [`DigestExt::blob_ref_dir`], holds
    /// the bytes at the digest path.
    async fn former_holder(
        &self,
        digest: &Digest,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<Holders, Error> {
        let store = &self.metadata_store;
        let Some((namespace, link)) = digest.parse_blob_ref(key) else {
            return Ok(Holders::None);
        };
        let Ok(namespace) = Namespace::try_new(&namespace) else {
            // Left to quarantine, and a hold until then.
            return Ok(Holders::Some);
        };
        if matches!(link, LinkKind::Blob(_))
            || store.reference_backed(&namespace, &link, digest).await?
        {
            return Ok(Holders::Some);
        }
        let key = format!("{}/{key}", digest.blob_ref_dir());
        Ok(if store.key_may_be_in_flight(&key, now).await? {
            Holders::InFlight
        } else {
            Holders::None
        })
    }

    /// What grant, in any namespace, names the bytes at `placement`, or any at
    /// all for `None`. Pending mounts and reclaims too old to be running are
    /// deleted on the way.
    async fn granted_holders(
        &self,
        digest: &Digest,
        placement: Option<Placement>,
        now: DateTime<Utc>,
    ) -> Result<Holders, Error> {
        let store = &self.metadata_store;
        let named = |at| placement.is_none_or(|placement| placement == at);
        let expired = |id: UniqueId| !store.settings.may_be_in_flight(id.created_at(), now);
        let mut holders = Holders::None;
        let dir = digest.own_dir();
        let mut keys = store.object_store().list_in_order(&dir);
        while let Some(key) = keys.try_next().await? {
            if let Some(reclaim) = key.strip_prefix("!/") {
                if let Ok(reclaim) = reclaim.parse::<ReclaimEntry>()
                    && expired(reclaim.nonce)
                {
                    store.delete_reclaim(digest, &reclaim).await?;
                }
                continue;
            }
            match parse_holder_key::<OwnEntry>(&key) {
                Some((_, OwnEntry::Grant { placement: at, .. })) if named(at) => {
                    return Ok(Holders::Some);
                }
                Some((namespace, pending @ OwnEntry::Pending { id, .. })) if expired(id) => {
                    store.delete_own(&namespace, digest, &pending).await?;
                }
                Some((_, OwnEntry::Pending { placement: at, .. })) if named(at) => {
                    holders = Holders::InFlight;
                }
                _ => {}
            }
        }
        Ok(holders)
    }

    /// Whether an older scrub, which does not know this layout, moved some of
    /// its keys to the lost and found.
    async fn quarantined(&self) -> Result<bool, Error> {
        let (metadata, blobs) = try_join!(
            taken_keys(self.metadata_store.object_store().as_ref()),
            taken_keys(self.blob_store.object_store().as_ref()),
        )?;
        let taken = metadata.iter().chain(&blobs);
        for key in taken {
            if !self.names_missing_bytes(key).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `key` is a grant on bytes that are gone, which nothing brings
    /// back.
    async fn names_missing_bytes(&self, key: &str) -> Result<bool, Error> {
        let KeyCategory::Own {
            digest,
            entry: OwnEntry::Grant { placement, .. },
            ..
        } = categorize(key)
        else {
            return Ok(false);
        };
        let bytes = placement.path(&digest);
        Ok(!self.blob_store.object_store().exists(&bytes).await?)
    }
}

fn grant_of(listing: &OwnListing, id: GrantId) -> Option<Grant> {
    listing
        .grants()
        .into_iter()
        .find(|grant| grant.key.id() == id)
}

const QUARANTINED: &str = "an `angos scrub` older than 1.15, which must not run against a store \
                           with in-place blobs, moved some of its keys to '_lost_and_found/'";

/// The keys that [`Collector::restore`] cannot bring back, each reported once
/// although every round finds it again.
static BEYOND_RESTORE: Mutex<BTreeSet<String>> = Mutex::const_new(BTreeSet::new());

/// The keys of this layout that `store` has in the lost and found, by their
/// former names. Whatever else is there, such as a malformed key that this
/// version quarantined, never belonged to it.
async fn taken_keys(store: &dyn ObjectStore) -> Result<Vec<String>, Error> {
    // Normally there is none of these, nor a need to walk the rest.
    let found = store
        .list_all_children(&format!("{LOST_AND_FOUND_PREFIX}/v2"))
        .await?;
    let mut keys = Vec::new();
    for root in [DATA_ROOT, UP_ROOT, OWN_ROOT, USE_ROOT] {
        if !found
            .sub_prefixes
            .iter()
            .any(|name| root == format!("v2/{name}"))
        {
            continue;
        }
        let taken = format!("{LOST_AND_FOUND_PREFIX}/{root}");
        let mut names = store.list_all(&taken);
        while let Some(name) = names.try_next().await? {
            keys.push(format!("{root}/{name}"));
        }
    }
    if found
        .objects
        .iter()
        .any(|name| LAYOUT_KEY == format!("v2/{name}"))
    {
        keys.push(LAYOUT_KEY.to_string());
    }
    keys.retain(|key| categorize(key) != KeyCategory::Unknown);
    Ok(keys)
}

#[async_trait]
impl JobHandler for Collector {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), JobError> {
        let job: GcJob = envelope.payload(&GcJob::KINDS)?;
        debug!("Collector: {job}");
        let now = Utc::now();
        if !self.metadata_store.collects().await? {
            // The queue's own deferral comes back every second, for a wait of
            // hours.
            return self.run_again(&job, now).await;
        }
        Ok(self.run(&job, now).await?)
    }
}

impl Collector {
    /// Delete the manifest `digest` of `namespace` and `tags`, which point at
    /// it, and answer its subject. Its blobs are left to the collector, or to a
    /// scrub in the former layout: deleting a reference here could unpin a blob
    /// a concurrent push is committing.
    pub async fn delete_manifest(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        tags: &[Tag],
        source_ts: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Option<Digest>, Error> {
        let store = &self.metadata_store;
        // Once it is gone, nothing tells what it named. A faulted read aborts
        // the delete before anything is written.
        let (is_stored, nonce, inline) = match store.revision_record(namespace, digest).await {
            Ok(Some(record)) => (true, record.nonce, record.body),
            Ok(None) => (false, None, None),
            // It goes all the same, and what the digest path has of it may
            // still tell what it named.
            Err(Error::Corrupt(e)) => {
                warn!("Deleting the manifest {digest} of '{namespace}' unread: {e}");
                (true, None, None)
            }
            Err(e) => return Err(e),
        };
        let manifest = parse_stored(self.blob_store.manifest_body(digest, inline).await)?;
        let blobs = manifest.as_ref().map(referenced_digests);
        let blobs = blobs.unwrap_or_default();
        let subject = manifest.and_then(|manifest| manifest.subject);
        let subject = subject.map(|subject| subject.digest);
        let collects = is_stored && store.switched_or_fail().await?;
        // Before the record goes, for nothing else would come back to the blobs.
        let queued = async {
            if collects {
                let gone = GcJob::ManifestGone {
                    namespace: namespace.clone(),
                    manifest: digest.clone(),
                    blobs: blobs.clone(),
                };
                self.run_after_requests(&gone, now).await?;
            }
            Ok::<_, Error>(())
        };
        // Every tombstone first, then the referrer back-link, and the revision
        // record last: a tag must never resolve to a manifest that is already
        // gone.
        let unnamed = async {
            for tag in tags {
                store.put_tag_tombstone(namespace, tag, source_ts).await?;
            }
            if let Some(subject) = &subject {
                store.delete_referrer(namespace, subject, digest).await?;
            }
            Ok(())
        };
        try_join!(queued, unnamed)?;
        store.delete_revision(namespace, digest).await?;
        if let Some(nonce) = nonce {
            let entry = UseEntry {
                manifest: digest.clone(),
                nonce,
            };
            // So that its blobs can be deleted at once. The job settles any
            // other use.
            if let Err(e) = store.delete_uses_of(namespace, &blobs, &entry).await {
                warn!("Failed to delete the uses of {digest} in '{namespace}': {e}");
            }
        }
        Ok(subject)
    }

    /// Delete `digest` from `namespace` right away, its bytes later; refused
    /// while a manifest, or a push that may be running, uses it. Only its
    /// reference and use keys tell: as before 1.15, no request walks the
    /// namespace for a manifest without one.
    pub async fn delete_blob(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let (referenced, uses, listing) = try_join!(
            store.has_backed_reference(namespace, digest),
            store.uses(namespace, digest, now),
            store.grants(namespace, digest),
        )?;
        let grants = listing.grants();
        if grants.is_empty() && !referenced {
            return Err(Error::BlobUnknown);
        }
        if referenced || !matches!(uses, Uses::Dead(_)) {
            return Err(Error::BlobReferenced);
        }
        let mut deleted = Vec::new();
        for grant in grants {
            // Finishes what a crash of this request leaves closing.
            let close = GcJob::close(namespace, digest, grant.key.id());
            self.run_again(&close, now).await?;
            let mut closed = self
                .shut(namespace, digest, &grant, Notice::Waived, now)
                .await?;
            if matches!(closed, Closed::Undecided) {
                self.restore(now).await?;
                closed = self
                    .shut(namespace, digest, &grant, Notice::Waived, now)
                    .await?;
            }
            match closed {
                Closed::Deleted(leftovers) => deleted.push(leftovers),
                Closed::Gone => {}
                Closed::Reissued | Closed::Undecided => return Err(Error::BlobReferenced),
            }
        }
        // Another run may have replaced one of them, or be about to. Success
        // would claim that the blob can no longer be read.
        let tidied = deleted
            .iter()
            .map(|leftovers| self.delete_leftovers(namespace, digest, leftovers));
        let (left, _) = try_join!(store.grants(namespace, digest), try_join_all(tidied))?;
        let mounting = |id: &UniqueId| store.settings.may_be_in_flight(id.created_at(), now);
        if left.grants().is_empty() && !left.pending().iter().any(mounting) {
            Ok(())
        } else {
            Err(Error::BlobReferenced)
        }
    }

    /// Move back the keys of this layout that an older scrub took away, best
    /// effort: that scrub also deletes bytes, which nothing brings back.
    pub async fn restore(&self, now: DateTime<Utc>) -> Result<(), Error> {
        let mut restored = 0;
        // Bytes first, for a grant comes back only to bytes that are there.
        for store in [
            self.blob_store.object_store(),
            self.metadata_store.object_store(),
        ] {
            let mut keys = taken_keys(store.as_ref()).await?;
            keys.extend(taken_jobs(store.as_ref()).await?);
            for key in keys {
                let taken = format!("{LOST_AND_FOUND_PREFIX}/{key}");
                if self.names_missing_bytes(&key).await? {
                    if BEYOND_RESTORE.lock().await.insert(taken.clone()) {
                        error!("Not restoring '{taken}': the bytes it names are gone");
                    }
                } else if !store.exists(&key).await? {
                    store.move_object(&taken, &key).await?;
                    restored += 1;
                } else if !self.taken_lately(store.as_ref(), &taken, now).await? {
                    store.delete(&taken).await?;
                }
            }
        }
        if restored > 0 {
            error!("Moved back {restored} keys: {QUARANTINED}");
        }
        Ok(())
    }

    /// Whether the scrub that made the copy `taken` may still be about to
    /// delete the original, which would then be the only one left.
    async fn taken_lately(
        &self,
        store: &dyn ObjectStore,
        taken: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let settings = &self.metadata_store.settings;
        Ok(store
            .head(taken)
            .await?
            .last_modified
            .is_none_or(|copied| settings.may_be_in_flight(copied, now)))
    }
}

/// The collector's jobs that an older scrub, not knowing their queue, took.
async fn taken_jobs(store: &dyn ObjectStore) -> Result<Vec<String>, Error> {
    let mut jobs = Vec::new();
    let taken = format!("{LOST_AND_FOUND_PREFIX}/{JOBS_ROOT}");
    let mut names = store.list_all(&taken);
    while let Some(name) = names.try_next().await? {
        let key = format!("{JOBS_ROOT}/{name}");
        if name.split('/').nth(1) == Some(Queue::Gc.as_str())
            && categorize(&key) != KeyCategory::Unknown
        {
            jobs.push(key);
        }
    }
    Ok(jobs)
}

mod sweeper;
#[cfg(test)]
mod tests;
