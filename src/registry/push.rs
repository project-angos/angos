//! How a manifest is stored in the in-place layout, which keeps its blobs from
//! the [`Collector`](crate::registry::collector::Collector).

use std::str;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::future::try_join_all;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use tokio::time::{Instant, sleep};
use tokio::{join, try_join};
use tracing::warn;

use angos_oci::{Content, Descriptor, Digest, Manifest, MediaType, Namespace, Tag};

use crate::registry::Error;
use crate::registry::collector::{Collector, Mounted};
use crate::registry::holding::{Hold, hold};
use crate::registry::keys::{Placement, TagEntry, UniqueId, UseEntry};
use crate::registry::manifest::{
    ReferencePolicy, immutable_overwrite, push_pins, referenced_digests,
};
use crate::registry::metadata_store::grants::{Grant, GrantState};
use crate::registry::metadata_store::record::RevisionRecord;
use crate::registry::metadata_store::tag::points_at;
use crate::registry::metadata_store::{LinkKind, MetadataStore};

/// How long a push waits for a step of the collector that keeps one of its
/// blobs from being held, and how often it asks. The step is a few calls; one
/// that crashed is in the way for longer than any request.
pub const RECLAIM_PATIENCE: Duration = Duration::from_secs(5);
pub const RECLAIM_PAUSE: Duration = Duration::from_millis(500);

/// A manifest to store in a namespace, whatever the layout, and what goes with
/// it.
pub struct PushedManifest<'a> {
    pub namespace: &'a Namespace,
    pub digest: &'a Digest,
    pub manifest: &'a Manifest,
    pub body: &'a [u8],
    pub media_type: Option<MediaType>,
    /// The manifest it refers to, and what that one's referrers listing says of
    /// it.
    pub subject: Option<(Digest, Descriptor)>,
    pub tags: &'a [Tag],
    /// The immutable ones among `tags`, claimed before their entry is written.
    pub claimed: &'a [Tag],
    pub policy: ReferencePolicy,
    pub authored_at: Option<DateTime<Utc>>,
}

impl PushedManifest<'_> {
    /// The body as a revision record holds it: `None` when it is not UTF-8,
    /// which JSON has to be but no parser insists on.
    pub fn inline_body(&self) -> Option<String> {
        str::from_utf8(self.body).ok().map(str::to_owned)
    }
}

/// What storing a manifest changed.
pub struct Stored {
    /// Whether the namespace did not have it before.
    pub is_new: bool,
    pub tag_moved: bool,
    /// What it names that the namespace does not hold.
    pub missing: Vec<Digest>,
}

/// Store `pushed` in the in-place layout, as of `now`.
pub async fn store_manifest(
    collector: &Collector,
    pushed: &PushedManifest<'_>,
    now: DateTime<Utc>,
) -> Result<Stored, Error> {
    let started = Instant::now();
    let current_time = || now + TimeDelta::from_std(started.elapsed()).unwrap_or(TimeDelta::MAX);
    loop {
        let push = Push::announce(collector, pushed, current_time()).await?;
        let relied = push.rely(current_time()).await?;
        let missing: Vec<Digest> = relied
            .iter()
            .filter(|relied| !relied.is_held())
            .map(|relied| relied.blob.clone())
            .collect();
        if pushed.policy == ReferencePolicy::Strict
            && let Some(missing) = missing.first()
        {
            warn!("Strict manifest push references {missing}, which is not held; rejecting");
            push.withdraw().await?;
            return Err(Error::ManifestBlobUnknown);
        }
        if push.store(&relied, current_time()).await? {
            return Ok(Stored {
                is_new: push.previous.is_none(),
                tag_moved: push.publish().await?,
                missing,
            });
        }
        // It took so long that the collector may no longer take its uses for
        // those of a push.
        push.withdraw().await?;
    }
}

/// One push of a manifest, from the announcement of what it uses to its tags.
/// [`Self::announce`] ends before [`Self::rely`] begins, and that before
/// [`Self::store`]: each looks for what the collector writes against the former.
pub struct Push<'a> {
    collector: &'a Collector,
    pushed: &'a PushedManifest<'a>,
    /// What the manifest names, each once.
    blobs: Vec<Digest>,
    /// What the uses and the record of this push share.
    pub nonce: UniqueId,
    /// The record a former push left.
    previous: Option<RevisionRecord>,
    /// What each tag held.
    winners: Vec<Option<TagEntry>>,
}

/// What a manifest may rely on for something it names.
pub struct Relied<'a> {
    pub blob: &'a Digest,
    pub grants: Vec<Grant>,
    /// Whether the namespace stores it as a manifest, which its record keeps.
    pub is_manifest: bool,
}

impl Relied<'_> {
    /// Whether the namespace holds it at all.
    pub fn is_held(&self) -> bool {
        self.is_manifest || !self.grants.is_empty()
    }
}

impl<'a> Push<'a> {
    /// Write that the manifest, about to be stored, uses what it names, and the
    /// 1.14 references to the manifest itself, which keep its body. The
    /// descriptors of an index are no exception: those of a `BuildKit` registry
    /// cache are layers.
    pub async fn announce(
        collector: &'a Collector,
        pushed: &'a PushedManifest<'a>,
        now: DateTime<Utc>,
    ) -> Result<Self, Error> {
        let store = &collector.metadata_store;
        let (namespace, digest) = (pushed.namespace, pushed.digest);
        let mut blobs = referenced_digests(pushed.manifest);
        blobs.sort_unstable();
        blobs.dedup();
        let nonce = UniqueId::at(now);
        let entry = UseEntry {
            manifest: digest.clone(),
            nonce,
        };
        let subject = pushed.subject.as_ref().map(|(subject, _)| subject);
        let pins = push_pins(digest, pushed.tags, subject, &[]);
        let (_, _, winners, previous) = try_join!(
            for_each(store, &blobs, |blob| store.put_use(namespace, blob, &entry)),
            for_each(store, &pins, |(digest, link)| {
                store.insert_reference(namespace, digest, link)
            }),
            try_join_all(
                pushed
                    .tags
                    .iter()
                    .map(|tag| store.resolve_tag_winner(namespace, tag))
            ),
            store.revision_record(namespace, digest),
        )?;
        Ok(Self {
            collector,
            pushed,
            blobs,
            nonce,
            previous,
            winners,
        })
    }

    /// What the manifest may rely on for each blob. A push that must hold them
    /// all is refused, after [`Self::withdraw`], if one has nothing; any other
    /// goes on, and its uses will keep the blob once it is uploaded.
    pub async fn rely(&self, now: DateTime<Utc>) -> Result<Vec<Relied<'_>>, Error> {
        let store = &self.collector.metadata_store;
        let patience = Instant::now() + RECLAIM_PATIENCE;
        let is_index = matches!(self.pushed.manifest.content, Content::Index { .. });
        for_each(store, &self.blobs, async |blob| {
            let is_manifest =
                is_index && store.revision_exists(self.pushed.namespace, blob).await?;
            let grants = if is_manifest {
                Vec::new()
            } else {
                self.usable_grants(blob, patience, now).await?
            };
            Ok(Relied {
                blob,
                grants,
                is_manifest,
            })
        })
        .await
    }

    /// The grants of `blob` that will see the use announced. A blob that only a
    /// closing grant or 1.14 references hold gets a new one: clients may have
    /// been told that it is there. For the same reason a step of the collector
    /// that looks whether its bytes can go is waited for, until `patience`.
    ///
    /// The references of a cache fill's namespace give it nothing: an upstream
    /// may name any blob, that of a private namespace too.
    async fn usable_grants(
        &self,
        blob: &Digest,
        patience: Instant,
        now: DateTime<Utc>,
    ) -> Result<Vec<Grant>, Error> {
        let (store, namespace) = (&self.collector.metadata_store, self.pushed.namespace);
        let mut looked_again = false;
        loop {
            let mut listing = store.list_own(namespace, blob).await?;
            let mut grants = listing.grants();
            if grants
                .first()
                .is_none_or(|grant| grant.state == GrantState::Closing)
                // After the listing, as `MetadataStore::grants` says.
                && store.owns(namespace, blob).await?
            {
                listing.insert_legacy();
                grants = listing.grants();
            }
            let source = match grants.first() {
                Some(closing) if closing.state == GrantState::Closing => {
                    Some(Hold::Grant(closing.key))
                }
                Some(_) => {
                    grants.retain(|grant| grant.state != GrantState::Closing);
                    return Ok(grants);
                }
                None if self.pushed.policy != ReferencePolicy::Trusted
                    && store.has_backed_reference(namespace, blob).await? =>
                {
                    Some(Hold::References)
                }
                None => None,
            };
            let mounted = match source {
                Some(source) => {
                    let blob = (namespace, blob);
                    hold(self.collector, blob, namespace, source, now).await?
                }
                None => Mounted::Gone,
            };
            match mounted {
                Mounted::Grant(key) => {
                    return Ok(vec![Grant {
                        key,
                        state: GrantState::Open,
                        condemned: Vec::new(),
                    }]);
                }
                Mounted::Reclaiming if Instant::now() < patience => sleep(RECLAIM_PAUSE).await,
                // Whoever closes a grant that has a use replaces it, which may
                // happen between two answers here, but only once per use.
                Mounted::Gone if !looked_again => looked_again = true,
                Mounted::Reclaiming | Mounted::Gone => return Ok(Vec::new()),
            }
        }
    }

    /// Take the uses back, of a push that is refused or starts again. Never
    /// once [`Self::store`] was called and did not answer `false`: the record
    /// may be there, or still to land.
    pub async fn withdraw(&self) -> Result<(), Error> {
        self.delete_uses(self.nonce).await
    }

    /// Store the manifest's record, and beside it the body that 1.14 reads and
    /// what keeps the grants relied on. `false`, with nothing stored, when the
    /// uses are so old that the collector may no longer take them for those of a
    /// push: start again from [`Self::announce`].
    pub async fn store(&self, relied: &[Relied<'_>], now: DateTime<Utc>) -> Result<bool, Error> {
        let store = &self.collector.metadata_store;
        if now - self.nonce.created_at() > store.settings.request_window() {
            return Ok(false);
        }
        let pushed = self.pushed;
        let (media_type, created_at) = match &self.previous {
            Some(previous) => (previous.media_type.clone(), previous.created_at),
            None => (
                pushed.media_type.clone(),
                Some(pushed.authored_at.unwrap_or(now)),
            ),
        };
        let record = RevisionRecord {
            media_type,
            created_at,
            body: pushed.inline_body(),
            nonce: Some(self.nonce),
        };
        let recorded = store.overwrite_revision(pushed.namespace, pushed.digest, &record);
        let stored = async {
            // Whoever deletes a former body meanwhile puts it back from the
            // record.
            if record.body.is_some() {
                return try_join!(recorded, self.put_body()).map(|_| ());
            }
            self.await_reclaim(now).await?;
            self.put_body().await?;
            recorded.await
        };
        let settled = for_each(store, relied, |relied| self.settle(relied));
        try_join!(stored, settled)?;
        Ok(true)
    }

    /// Write the body to the digest path, where 1.14 reads it.
    async fn put_body(&self) -> Result<(), Error> {
        let body = Bytes::copy_from_slice(self.pushed.body);
        let blob_store = &self.collector.blob_store;
        blob_store.put_blob(self.pushed.digest, body).await
    }

    /// Wait until no step of the collector is about to delete the body a former
    /// push stored, for a body that no record holds could not be put back.
    /// Those that begin later see the reference announced.
    async fn await_reclaim(&self, now: DateTime<Utc>) -> Result<(), Error> {
        let store = &self.collector.metadata_store;
        let patience = Instant::now() + RECLAIM_PATIENCE;
        while store
            .reclaiming(self.pushed.digest, Placement::Digest, now)
            .await?
        {
            if Instant::now() >= patience {
                return Err(Error::ReclamationInProgress(
                    "the former body of the manifest is being reclaimed; retry".to_string(),
                ));
            }
            sleep(RECLAIM_PAUSE).await;
        }
        Ok(())
    }

    /// Keep the grants relied on, and write the reference by which 1.14 knows
    /// that the manifest uses bytes at the digest path.
    async fn settle(&self, relied: &Relied<'_>) -> Result<(), Error> {
        let (store, namespace) = (&self.collector.metadata_store, self.pushed.namespace);
        let grants = &relied.grants;
        if relied.is_manifest
            || grants
                .iter()
                .any(|grant| grant.key.placement() == Placement::Digest)
        {
            let link = LinkKind::ReferencedBy(self.pushed.digest.clone());
            store
                .insert_reference(namespace, relied.blob, &link)
                .await?;
        }
        for grant in grants {
            store
                .delete_condemned(namespace, relied.blob, grant.key.id(), &grant.condemned)
                .await?;
        }
        Ok(())
    }

    /// Have the stored manifest found by what it refers to and by its tags,
    /// which answers whether one moved: last, so that a tag that resolves
    /// implies a complete manifest.
    pub async fn publish(&self) -> Result<bool, Error> {
        let store = &self.collector.metadata_store;
        let pushed = self.pushed;
        let (namespace, digest) = (pushed.namespace, pushed.digest);
        let named = async {
            if let Some((subject, descriptor)) = &pushed.subject {
                store
                    .put_referrer(namespace, subject, digest, Some(descriptor))
                    .await?;
            }
            let mut moved = false;
            for (tag, winner) in pushed.tags.iter().zip(&self.winners) {
                if pushed.claimed.contains(tag) && !store.claim_tag(namespace, tag, digest).await? {
                    return Err(immutable_overwrite(tag));
                }
                moved |= store
                    .supersede_tag(namespace, tag, digest, pushed.authored_at, winner.as_ref())
                    .await?;
            }
            Ok(moved)
        };
        let indexed = async {
            let moves = |winner: &Option<TagEntry>| !points_at(winner.as_ref(), digest);
            if self.previous.is_none() || self.winners.iter().any(moves) {
                store.index_namespace(namespace).await;
            }
        };
        // The manifest is stored: its former uses only take room.
        let cleared = async {
            if let Some(nonce) = self.previous.as_ref().and_then(|previous| previous.nonce)
                && let Err(e) = self.delete_uses(nonce).await
            {
                warn!("Failed to delete the former uses of {digest}: {e}");
            }
        };
        let (named, (), ()) = join!(named, indexed, cleared);
        named
    }

    async fn delete_uses(&self, nonce: UniqueId) -> Result<(), Error> {
        let entry = UseEntry {
            manifest: self.pushed.digest.clone(),
            nonce,
        };
        let store = &self.collector.metadata_store;
        store
            .delete_uses_of(self.pushed.namespace, &self.blobs, &entry)
            .await
    }
}

/// Run `each` on `items`, as many at once as a push may write keys.
async fn for_each<'b, I, T, F: Future<Output = Result<T, Error>>>(
    metadata_store: &MetadataStore,
    items: &'b [I],
    each: impl Fn(&'b I) -> F,
) -> Result<Vec<T>, Error> {
    let runs: Vec<F> = items.iter().map(each).collect();
    stream::iter(runs)
        .buffer_unordered(metadata_store.settings.reference_write_concurrency.get())
        .try_collect()
        .await
}
