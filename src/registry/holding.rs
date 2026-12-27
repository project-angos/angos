//! What the request paths ask of the in-place layout's keys: where a
//! namespace's bytes are, and how it comes to hold bytes already stored.

use std::pin::pin;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::future::{Either, ready, select};
use futures_util::{StreamExt, TryStreamExt};
use tokio::{join, try_join};
use tracing::{error, warn};

use angos_oci::{Digest, Namespace, UploadSessionId};
use angos_storage::BoxedReader;

use crate::registry::Error;
use crate::registry::blob_store::BlobStore;
use crate::registry::blob_store::in_place_upload::InPlaceSession;
use crate::registry::collector::{Collector, Mounted};
use crate::registry::keys::{BlobId, DigestExt, OwnEntry, Placement, UniqueId, parse_holder_key};
use crate::registry::metadata_store::grants::{Grant, GrantKey, GrantState, OwnListing};
use crate::registry::metadata_store::{LIST_PAGE, MetadataStore};

/// How a namespace holds a blob.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Hold {
    Grant(GrantKey),
    /// Through 1.14 references alone: a stored manifest names the blob, whose
    /// bytes may be missing.
    References,
}

impl Hold {
    pub fn placement(self) -> Placement {
        match self {
            Hold::Grant(grant) => grant.placement(),
            Hold::References => Placement::Digest,
        }
    }

    /// `None` when only the bytes tell.
    pub fn size(self) -> Option<u64> {
        match self {
            Hold::Grant(grant) => grant.size(),
            Hold::References => None,
        }
    }
}

/// What gives a namespace a blob.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    /// A grant, or as 1.14 allows a stored manifest that names the blob.
    Referenced,
    /// A grant alone. A pull-through namespace stores manifests naming blobs
    /// that nobody fetched for it.
    Granted,
}

/// How `namespace` may read `digest`: through any grant, whose bytes outlive
/// the request, or as 1.14 and `access` allow.
pub async fn readable(
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    digest: &Digest,
    access: Access,
) -> Result<Option<Hold>, Error> {
    if !metadata_store.known_switched() {
        if let Some(hold) = former_hold(metadata_store, namespace, digest, access).await? {
            return Ok(Some(hold));
        }
        let listing = metadata_store.list_own(namespace, digest).await?;
        let grant = listing.grants().into_iter().next();
        if grant.is_some() {
            metadata_store.met_in_place_layout();
        }
        return Ok(grant.map(|grant| Hold::Grant(grant.key)));
    }
    let granted = async || {
        let (mut listing, legacy) = try_join!(
            metadata_store.list_own(namespace, digest),
            metadata_store.owns(namespace, digest),
        )?;
        if legacy {
            listing.insert_legacy();
        }
        let grant = listing.grants().into_iter().next();
        Ok::<_, Error>(grant.map(|grant| Hold::Grant(grant.key)))
    };
    if let Some(hold) = granted().await? {
        return Ok(Some(hold));
    }
    if access == Access::Referenced
        && metadata_store
            .has_backed_reference(namespace, digest)
            .await?
    {
        return Ok(Some(Hold::References));
    }
    // The collector may have replaced the legacy grant between the two answers.
    granted().await
}

/// How `namespace` holds `digest` well enough to tell a client that it need not
/// upload it. The collector then keeps the blob for one more of its windows.
pub async fn advertised(
    collector: &Collector,
    namespace: &Namespace,
    digest: &Digest,
    access: Access,
    now: DateTime<Utc>,
) -> Result<Option<Hold>, Error> {
    let store = &collector.metadata_store;
    // First, for a hit is a promise too, which the former layout cannot keep in
    // a store that has switched.
    if !store.switched_or_fail().await? {
        if let Some(hold) = former_hold(store, namespace, digest, access).await? {
            return Ok(Some(hold));
        }
        let listing = store.list_own(namespace, digest).await?;
        if listing.grants().is_empty() {
            return Ok(None);
        }
        store.met_in_place_layout();
    }
    let mut listing = store.list_own(namespace, digest).await?;
    if let Some(grant) = open_grant(&listing) {
        return Ok(Some(Hold::Grant(grant)));
    }
    // After the listing, as `MetadataStore::grants` says.
    let referenced = async {
        match access {
            Access::Granted => Ok(false),
            Access::Referenced => store.has_backed_reference(namespace, digest).await,
        }
    };
    // The first mostly settles it, and the second may ask for many manifests.
    let (owns, referenced) = (pin!(store.owns(namespace, digest)), pin!(referenced));
    let (legacy, referenced) = match select(owns, referenced).await {
        Either::Left((legacy, referenced)) => (legacy?, Either::Left(referenced)),
        Either::Right((referenced, owns)) => (owns.await?, Either::Right(ready(referenced))),
    };
    if legacy {
        listing.insert_legacy();
        if let Some(grant) = open_grant(&listing) {
            return Ok(Some(Hold::Grant(grant)));
        }
    }
    let mut grants = listing.grants();
    grants.retain(|grant| grant.state == GrantState::Condemned);
    for grant in &grants {
        store
            .delete_condemned(namespace, digest, grant.key.id(), &grant.condemned)
            .await?;
    }
    if !grants.is_empty() {
        // A close that began before may not have seen them go.
        let listing = store.grants(namespace, digest).await?;
        let kept = listing.grants().into_iter().next();
        if let Some(grant) = kept.filter(|grant| grant.state != GrantState::Closing) {
            return Ok(Some(Hold::Grant(grant.key)));
        }
    }
    if !referenced.await? {
        return Ok(None);
    }
    // A reference goes with its manifest, however lately a client was told of
    // the blob. Only a grant waits for the client.
    let blob = (namespace, digest);
    let mounted = hold(collector, blob, namespace, Hold::References, now).await?;
    Ok(granted(mounted).map(Hold::Grant))
}

/// The grant of a listing that a client may be told of as it is.
fn open_grant(listing: &OwnListing) -> Option<GrantKey> {
    let best = listing.grants().into_iter().next()?;
    (best.state == GrantState::Open).then_some(best.key)
}

fn granted(mounted: Mounted) -> Option<GrantKey> {
    match mounted {
        Mounted::Grant(grant) => Some(grant),
        Mounted::Reclaiming | Mounted::Gone => None,
    }
}

/// How 1.14 would find that `namespace` holds `digest`.
async fn former_hold(
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    digest: &Digest,
    access: Access,
) -> Result<Option<Hold>, Error> {
    if metadata_store.owns(namespace, digest).await? {
        return Ok(Some(Hold::Grant(GrantKey::Legacy)));
    }
    let referenced = access == Access::Referenced
        && metadata_store
            .has_backed_reference(namespace, digest)
            .await?;
    Ok(referenced.then_some(Hold::References))
}

/// Where a job that works on behalf of `namespace` finds the bytes of `digest`.
/// Those at the digest path when nothing gives them to the namespace, which
/// 1.14 lets a manifest name all the same.
pub async fn local_blob(
    blob_store: &BlobStore,
    metadata_store: &MetadataStore,
    namespace: &Namespace,
    digest: &Digest,
) -> Result<(BoxedReader, u64), Error> {
    let hold = readable(metadata_store, namespace, digest, Access::Referenced).await?;
    let hold = hold.unwrap_or(Hold::References);
    blob_store
        .reader_at(digest, hold.placement(), hold.size(), None)
        .await
}

/// A grant of `digest` in any namespace, for a client that proved to have the
/// bytes or a job that works for them all: `namespace`'s own if that is as good.
/// Of the others it takes the first open one, and one page is enough: missing a
/// grant costs a second copy.
pub async fn any_grant(
    metadata_store: &MetadataStore,
    namespace: Option<&Namespace>,
    digest: &Digest,
) -> Result<Option<(Namespace, Grant)>, Error> {
    let own = async {
        match namespace {
            Some(namespace) => metadata_store.list_own(namespace, digest).await,
            None => Ok(OwnListing::default()),
        }
    };
    let others = async {
        let mut listings: Vec<(Namespace, OwnListing)> = Vec::new();
        let dir = digest.own_dir();
        let keys = metadata_store.object_store().list_in_order(&dir);
        let mut keys = keys.take(usize::from(LIST_PAGE));
        while let Some(key) = keys.try_next().await? {
            let Some((holder, entry)) = parse_holder_key::<OwnEntry>(&key) else {
                continue;
            };
            // Keys list by namespace, and the markers of a grant before it.
            if listings.last().is_none_or(|(last, _)| *last != holder) {
                listings.push((holder, OwnListing::default()));
            }
            if let Some((_, listing)) = listings.last_mut() {
                listing.insert(&entry);
                if open_grant(listing).is_some() {
                    break;
                }
            }
        }
        Ok(listings)
    };
    let (own, mut listings) = try_join!(own, others)?;
    listings.extend(namespace.map(|namespace| (namespace.clone(), own)));
    Ok(listings
        .into_iter()
        .filter_map(|(holder, listing)| Some((holder, listing.grants().into_iter().next()?)))
        .min_by_key(|(holder, grant)| (grant.state, Some(holder) != namespace)))
}

/// Make what upload `id` wrote, which its caller found to be `blob`, a blob of
/// the namespace. `shared` is what [`any_grant`] said since the request began:
/// its bytes are held rather than those uploaded, which go at once.
///
/// Of the requests that close it only one goes on, or grants under two digests
/// could name bytes that the collector takes when either has no use any more. The
/// session names the digest before any grant on its bytes exists: it is what
/// tells the sweeper to have the grant evaluated, for no manifest may ever
/// follow.
pub async fn finish_upload(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    id: BlobId,
    mut session: InPlaceSession,
    shared: Option<(Namespace, Grant)>,
    now: DateTime<Utc>,
) -> Result<GrantKey, Error> {
    let (namespace, digest) = blob;
    let blob_store = &collector.blob_store;
    let size = session.progress.size;
    if let Some(shared) = &shared
        && let Mounted::Grant(grant) = hold_shared(collector, blob, size, shared, now).await?
    {
        // Not before: a request that finds the upload cancelled looks whether the
        // namespace holds the blob. The sweeper takes what this leaves.
        if let Err(e) = blob_store.cancel_in_place(id, &session).await {
            warn!("Failed to delete surplus upload '{}': {e}", id.upload_dir());
        }
        return Ok(grant);
    }

    session.last_activity = now;
    session.digest = Some(digest.clone());
    let closed = blob_store.close_in_place(id, &session).await?;
    let (named, finished) = join!(
        blob_store.put_in_place_session(id, &session),
        blob_store.finish_in_place(id, &session.progress, closed),
    );
    finished.and(named)?;
    let (key, object) = (id.closed_path(), blob_store.object_store());
    let store = &collector.metadata_store;
    let (granted, marked) = join!(
        store.put_grant(namespace, digest, Placement::Id(id), size),
        object.put_volatile(&key, Bytes::new()),
    );
    // It only spares the listings of open uploads a read.
    if let Err(e) = marked {
        warn!("Failed to mark upload '{key}': {e}");
    }
    granted
}

/// Have the namespace of `blob` hold the `size` bytes that a session of the
/// former layout staged, or those of a grant there already. The former are moved
/// to where the in-place layout keeps them, the last copy such an upload costs.
pub async fn finish_staged(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    session_id: &UploadSessionId,
    size: u64,
) -> Result<(), Error> {
    let (namespace, digest) = blob;
    let (blob_store, store) = (&collector.blob_store, &collector.metadata_store);
    let shared = any_grant(store, Some(namespace), digest).await?;
    if let Some(shared) = &shared
        && let Mounted::Grant(_) = hold_shared(collector, blob, size, shared, Utc::now()).await?
    {
        if let Err(e) = blob_store.delete_upload(namespace, session_id).await {
            warn!("Failed to delete a surplus upload session: {e}");
        }
        return Ok(());
    }

    let id = BlobId::from(UniqueId::generate());
    let mut session = InPlaceSession::try_new(namespace, Some(digest.algorithm()))?;
    session.progress.size = size;
    session.digest = Some(digest.clone());
    // First, for it is what the sweeper finds the bytes by.
    blob_store.put_in_place_session(id, &session).await?;
    let placement = Placement::Id(id);
    blob_store
        .complete_upload(namespace, session_id, digest, size, placement)
        .await?;
    store.put_grant(namespace, digest, placement, size).await?;
    Ok(())
}

/// Hold the `size` bytes of `blob` that `shared` names, for a client that proved
/// to have them.
///
/// Not before they are seen to be there: a grant without bytes is what a store
/// restored from an incomplete backup has, and only an upload repairs it.
pub async fn hold_shared(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    size: u64,
    (holder, shared): &(Namespace, Grant),
    now: DateTime<Utc>,
) -> Result<Mounted, Error> {
    let store = &collector.metadata_store;
    let ((namespace, digest), placement) = (blob, shared.key.placement());
    if holder == namespace {
        // Listed again, for the client is about to be told of it.
        let (own, there) = try_join!(
            store.list_own(namespace, digest),
            holds_bytes(&collector.blob_store, digest, placement, size),
        )?;
        if there && let Some(open) = open_grant(&own) {
            return Ok(Mounted::Grant(open));
        }
    }
    // Whoever proved to have the bytes needs no grant to go on, only the bytes.
    let mut missing = false;
    let there = async {
        let there = holds_bytes(&collector.blob_store, digest, placement, size).await?;
        missing = !there;
        Ok(there)
    };
    let mounted = collector
        .mount_bytes(blob, placement, size, now, there)
        .await?;
    // The collector deletes a grant before its bytes.
    if missing && store.grant_exists(holder, digest, shared.key).await? {
        error!("Deleting the grant of '{holder}' on {digest}: it names no such bytes");
        store.delete_grant(holder, digest, shared.key).await?;
        store
            .delete_markers(holder, digest, shared.key.id(), &shared.condemned)
            .await?;
    }
    Ok(mounted)
}

/// Give the namespace of `blob` a grant on the bytes by which `source` can read
/// it, given its `access`; `None` when it cannot, or when they are about to go.
pub async fn mount(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    source: &Namespace,
    access: Access,
    now: DateTime<Utc>,
) -> Result<Option<GrantKey>, Error> {
    let (namespace, digest) = blob;
    let store = &collector.metadata_store;
    // One grant is enough, or every image that shares a layer would add one.
    let (own, held) = try_join!(
        store.list_own(namespace, digest),
        readable(store, source, digest, access),
    )?;
    if let Some(open) = open_grant(&own) {
        return Ok(Some(open));
    }
    match held {
        Some(held) => Ok(granted(hold(collector, blob, source, held, now).await?)),
        None => Ok(None),
    }
}

/// Give the namespace of `blob` a grant on the bytes `source_namespace` holds
/// through `source`.
pub async fn hold(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    source_namespace: &Namespace,
    source: Hold,
    now: DateTime<Utc>,
) -> Result<Mounted, Error> {
    let (_, digest) = blob;
    let blob_store = &collector.blob_store;
    let placement = source.placement();
    let size = match source.size() {
        Some(size) => size,
        None => match blob_store.size_at(digest, placement).await {
            Ok(size) => size,
            Err(Error::BlobUnknown) => return Ok(Mounted::Gone),
            Err(e) => return Err(e),
        },
    };
    match source {
        Hold::Grant(grant) => {
            collector
                .mount_grant(blob, source_namespace, grant, size, now)
                .await
        }
        // The references alone say nothing of the bytes: their manifest may
        // have been pushed again after the collector took them.
        Hold::References => {
            let there = holds_bytes(blob_store, digest, placement, size);
            collector
                .mount_bytes(blob, placement, size, now, there)
                .await
        }
    }
}

/// Grant `namespace` what its own finished upload wrote at `placement`, for a
/// client that repeats the closing request: it may have deleted the blob since,
/// so `None` when the bytes are gone or about to go.
pub async fn grant_again(
    collector: &Collector,
    blob: (&Namespace, &Digest),
    placement: Placement,
    size: u64,
    now: DateTime<Utc>,
) -> Result<Option<GrantKey>, Error> {
    let (namespace, digest) = blob;
    let listing = collector.metadata_store.grants(namespace, digest).await?;
    if let Some(open) = open_grant(&listing) {
        return Ok(Some(open));
    }
    let there = holds_bytes(&collector.blob_store, digest, placement, size);
    let mounted = collector
        .mount_bytes(blob, placement, size, now, there)
        .await?;
    Ok(granted(mounted))
}

/// Whether the bytes of `digest` at `placement` are there, all `size` of them.
pub async fn holds_bytes(
    blob_store: &BlobStore,
    digest: &Digest,
    placement: Placement,
    size: u64,
) -> Result<bool, Error> {
    match blob_store.size_at(digest, placement).await {
        Ok(stored) => Ok(stored == size),
        Err(Error::BlobUnknown) => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use std::slice;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use chrono::TimeDelta;
    use serde_json::json;
    use tokio::time::{advance, pause, resume};

    use angos_oci::Manifest;

    use super::*;
    use crate::registry::keys::{GrantId, ReclaimEntry, UseEntry};
    use crate::registry::manifest::ReferencePolicy;
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::metadata_store::uses::Uses;
    use crate::registry::push::{Push, PushedManifest, store_manifest};
    use crate::registry::test_utils::{
        BlobLayout, RegistryTestCase, for_each_backend, for_each_backend_in,
        switch_to_in_place_blobs, test_job_store,
    };

    const LAYER: &[u8] = b"layer";
    const SIZE: u64 = LAYER.len() as u64;

    /// A manifest naming `digest` in one of its fields.
    fn naming(field: &str, digest: &Digest) -> Manifest {
        let named = json!({
            "mediaType": "application/octet-stream",
            "digest": digest,
            "size": SIZE,
        });
        let body = json!({"schemaVersion": 2, field: [named]});
        Manifest::from_slice(body.to_string().as_bytes()).unwrap()
    }

    struct Holder {
        collector: Collector,
        blobs: Arc<BlobStore>,
        store: Arc<MetadataStore>,
        namespace: Namespace,
        digest: Digest,
        manifest: Digest,
        now: DateTime<Utc>,
    }

    impl Holder {
        fn new(case: &dyn RegistryTestCase, namespace: &str) -> Self {
            Self::over(case, case.metadata_store(), namespace)
        }

        /// Of another process over the case's store, which knows nothing of it.
        fn elsewhere(case: &dyn RegistryTestCase, namespace: &str) -> Self {
            let store = case.metadata_store();
            let object = store.object_store().clone();
            let store = MetadataStore::new(object, store.settings);
            Self::over(case, Arc::new(store), namespace)
        }

        fn over(case: &dyn RegistryTestCase, store: Arc<MetadataStore>, namespace: &str) -> Self {
            let digest = Digest::sha256_of_bytes(LAYER);
            let (blobs, jobs) = (case.blob_store(), test_job_store(&store));
            Self {
                collector: Collector::new(blobs.clone(), store.clone(), jobs),
                blobs,
                store,
                namespace: Namespace::try_new(namespace).unwrap(),
                digest,
                manifest: Digest::sha256_of_bytes(b"manifest"),
                now: Utc::now(),
            }
        }

        fn blob(&self) -> (&Namespace, &Digest) {
            (&self.namespace, &self.digest)
        }

        async fn write(&self, placement: Placement) {
            let object = self.blobs.object_store();
            let path = placement.path(&self.digest);
            object.put(&path, Bytes::from_static(LAYER)).await.unwrap();
        }

        async fn put_own(&self, entry: OwnEntry) {
            self.store
                .put_own(&self.namespace, &self.digest, &entry)
                .await
                .unwrap();
        }

        async fn grant(&self, placement: Placement) -> GrantKey {
            self.write(placement).await;
            self.store
                .put_grant(&self.namespace, &self.digest, placement, SIZE)
                .await
                .unwrap()
        }

        /// Upload the layer: the grant it ends with, and where it wrote.
        async fn upload(&self) -> (GrantKey, Placement) {
            let (namespace, digest) = self.blob();
            let id = BlobId::from(UniqueId::generate());
            let session = InPlaceSession::try_new(namespace, None).unwrap();
            let appended = self
                .blobs
                .append_in_place(id, session, Box::new(LAYER), Some(SIZE), None)
                .await
                .unwrap();
            let shared = any_grant(&self.store, Some(namespace), digest)
                .await
                .unwrap();
            let (blob, session) = (self.blob(), appended.session);
            let grant = finish_upload(&self.collector, blob, id, session, shared, self.now);
            (grant.await.unwrap(), Placement::Id(id))
        }

        /// Hold the layer as 1.14 does when only a manifest names it.
        async fn refer(&self) {
            let (store, namespace) = (&self.store, &self.namespace);
            let old = Digest::sha256_of_bytes(b"old");
            store
                .put_revision(namespace, &old, None, None, None)
                .await
                .unwrap();
            let link = LinkKind::ReferencedBy(old);
            store
                .insert_reference(namespace, &self.digest, &link)
                .await
                .unwrap();
            self.write(Placement::Digest).await;
        }

        async fn advertised(&self) -> Option<Hold> {
            let (namespace, digest) = self.blob();
            advertised(
                &self.collector,
                namespace,
                digest,
                Access::Referenced,
                self.now,
            )
            .await
            .unwrap()
        }

        async fn readable(&self) -> Option<Hold> {
            let (namespace, digest) = self.blob();
            readable(&self.store, namespace, digest, Access::Referenced)
                .await
                .unwrap()
        }

        async fn states(&self) -> Vec<(GrantKey, GrantState)> {
            let grants = self.store.grants(&self.namespace, &self.digest).await;
            let grants = grants.unwrap().grants().into_iter();
            grants.map(|grant| (grant.key, grant.state)).collect()
        }

        /// A push of `manifest` under the holder's one digest, whatever it says.
        fn pushed<'a>(&'a self, manifest: &'a Manifest, body: &'a str) -> PushedManifest<'a> {
            PushedManifest {
                namespace: &self.namespace,
                digest: &self.manifest,
                manifest,
                body: body.as_bytes(),
                media_type: None,
                subject: None,
                tags: &[],
                claimed: &[],
                policy: ReferencePolicy::Strict,
                authored_at: None,
            }
        }

        async fn announce<'a>(&'a self, pushed: &'a PushedManifest<'a>) -> Push<'a> {
            Push::announce(&self.collector, pushed, self.now)
                .await
                .unwrap()
        }

        /// What a push of a manifest naming the layer gets to rely on.
        async fn usable(&self) -> Vec<GrantKey> {
            let image = naming("layers", &self.digest);
            let pushed = self.pushed(&image, "image");
            let push = self.announce(&pushed).await;
            let relied = push.rely(self.now).await.unwrap();
            push.withdraw().await.unwrap();
            let grants = relied.into_iter().flat_map(|relied| relied.grants);
            grants.map(|grant| grant.key).collect()
        }

        async fn uses(&self) -> Vec<UseEntry> {
            let later = self.now + self.store.settings.request_window() * 3;
            let (namespace, digest) = (&self.namespace, &self.digest);
            self.store
                .delete_revision(namespace, &self.manifest)
                .await
                .unwrap();
            match self.store.uses(namespace, digest, later).await.unwrap() {
                Uses::Dead(entries) => entries,
                uses => panic!("{uses:?} without a record"),
            }
        }
    }

    /// A blob a client is told of must be good for its next manifest, or that
    /// is refused although the client did all it was asked to.
    #[tokio::test]
    async fn a_blob_a_client_is_told_of_is_good_for_a_manifest_and_the_other_way_round() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            for (step, legacy) in [false, true].into_iter().enumerate() {
                let holder = Holder::new(case, &format!("owner/{step}"));
                let grant = if legacy {
                    holder.write(Placement::Digest).await;
                    let (namespace, digest) = holder.blob();
                    holder.store.grant(namespace, digest).await.unwrap();
                    GrantKey::Legacy
                } else {
                    let placement = Placement::Id(BlobId::from(UniqueId::generate()));
                    holder.grant(placement).await
                };
                let (id, hold) = (grant.id(), Some(Hold::Grant(grant)));
                assert_eq!(holder.readable().await, hold);
                assert_eq!(holder.advertised().await, hold);
                assert_eq!(holder.usable().await, [grant]);

                for _ in 0..2 {
                    let nonce = UniqueId::generate();
                    holder.put_own(OwnEntry::Condemned { id, nonce }).await;
                }
                assert_eq!(holder.readable().await, hold);
                assert_eq!(holder.usable().await, [grant]);
                assert_eq!(holder.states().await, [(grant, GrantState::Condemned)]);
                assert_eq!(holder.advertised().await, hold);
                assert_eq!(holder.states().await, [(grant, GrantState::Open)]);

                // Too late for it, but not for its bytes.
                holder.put_own(OwnEntry::Closing(id)).await;
                assert_eq!(holder.readable().await, hold);
                assert_eq!(holder.advertised().await, None);
                let usable = holder.usable().await;
                assert_ne!(usable, [grant]);
                let [new] = usable.as_slice() else {
                    panic!("{usable:?} for a blob that is still there");
                };
                assert_eq!(new.placement(), grant.placement());
                assert_eq!(holder.advertised().await, Some(Hold::Grant(*new)));
                assert_eq!(holder.readable().await, Some(Hold::Grant(*new)));
            }

            let holder = Holder::new(case, "referrer");
            assert_eq!(holder.readable().await, None);
            assert_eq!(holder.advertised().await, None);
            assert_eq!(holder.usable().await, []);
            holder.refer().await;
            assert_eq!(holder.readable().await, Some(Hold::References));
            // They go with their manifest, so a grant takes over.
            let told = holder.advertised().await;
            let Some(Hold::Grant(grant @ GrantKey::Unique { .. })) = told else {
                panic!("a client was told of {told:?}");
            };
            assert_eq!(grant.placement(), Placement::Digest);
            assert_eq!(holder.usable().await, [grant]);

            let holder = Holder::new(case, "pusher");
            holder.refer().await;
            assert_eq!(holder.usable().await.len(), 1);
            let told = holder.advertised().await;
            assert!(matches!(told, Some(Hold::Grant(_))), "{told:?}");

            // Told of bytes about to go, it would not upload them again.
            let holder = Holder::new(case, "late");
            holder.refer().await;
            let reclaim = ReclaimEntry {
                nonce: UniqueId::generate(),
                placement: Placement::Digest,
            };
            let (store, digest) = (&holder.store, &holder.digest);
            store.put_reclaim(digest, &reclaim).await.unwrap();
            assert_eq!(holder.advertised().await, None);
            store.delete_reclaim(digest, &reclaim).await.unwrap();
        })
        .await;
    }

    /// A process may miss the switch for a minute, during which another one
    /// tells the client where its blob is.
    #[tokio::test]
    async fn a_blob_held_by_either_layout_is_found_before_the_switch_is_known() {
        for_each_backend(async |case| {
            let former = Holder::new(case, "former");
            former.refer().await;
            let owner = Holder::new(case, "owner");
            owner.write(Placement::Digest).await;
            let (namespace, digest) = owner.blob();
            owner.store.grant(namespace, digest).await.unwrap();
            for (holder, hold) in [
                (&former, Hold::References),
                (&owner, Hold::Grant(GrantKey::Legacy)),
            ] {
                assert_eq!(holder.readable().await, Some(hold));
                let told = holder.advertised().await;
                match hold {
                    Hold::References if case.metadata_store().known_switched() => {
                        assert!(matches!(told, Some(Hold::Grant(_))), "{told:?}");
                    }
                    _ => assert_eq!(told, Some(hold)),
                }
            }

            let unaware = Holder::elsewhere(case, "guest");
            assert_eq!(unaware.readable().await, None);
            assert!(!unaware.store.known_switched());
            let grant = unaware.grant(Placement::Digest).await;
            assert_eq!(unaware.readable().await, Some(Hold::Grant(grant)));
            assert!(unaware.store.known_switched());
        })
        .await;
    }

    /// Its answer to a client would else rest on keys of the former layout,
    /// for which the collector does not wait.
    #[tokio::test]
    async fn a_process_that_missed_the_switch_keeps_what_it_tells_a_client_of() {
        for_each_backend_in(&[BlobLayout::Former], async |case| {
            let stale = Holder::elsewhere(case, "owner");
            stale.write(Placement::Digest).await;
            let (namespace, digest) = stale.blob();
            stale.store.grant(namespace, digest).await.unwrap();
            let legacy = Some(Hold::Grant(GrantKey::Legacy));
            assert_eq!(stale.advertised().await, legacy);
            let lagging = Holder::elsewhere(case, "guest");
            assert_eq!(lagging.advertised().await, None);

            switch_to_in_place_blobs(&case.metadata_store()).await;
            // It is told within the minute of a blob another one stored.
            let grant = lagging.grant(Placement::Digest).await;
            assert!(!lagging.store.known_switched());
            assert_eq!(lagging.advertised().await, Some(Hold::Grant(grant)));
            assert!(lagging.store.known_switched());

            let starting = Holder::elsewhere(case, "owner");
            // The S3 client times out by the same clock.
            pause();
            advance(Duration::from_mins(1)).await;
            resume();
            for unaware in [stale, starting] {
                let (id, nonce) = (GrantId::Legacy, UniqueId::generate());
                unaware.put_own(OwnEntry::Condemned { id, nonce }).await;
                assert_eq!(unaware.advertised().await, legacy);
                assert_eq!(
                    unaware.states().await,
                    [(GrantKey::Legacy, GrantState::Open)]
                );
            }
        })
        .await;
    }

    /// The manifests are held by their own records, as before 1.15.
    #[tokio::test]
    async fn an_index_holds_layers_but_not_the_manifests_it_names() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            let holder = Holder::new(case, "owner");
            let index = naming("manifests", &holder.digest);
            let relied = async || {
                let pushed = holder.pushed(&index, "index");
                let push = holder.announce(&pushed).await;
                let relied = push.rely(holder.now).await.unwrap();
                let [found] = relied.as_slice() else {
                    panic!("one descriptor, {} looked at", relied.len());
                };
                let found = (found.is_held(), found.is_manifest, found.grants.len());
                assert!(push.store(&relied, holder.now).await.unwrap());
                found
            };
            assert_eq!(relied().await, (false, false, 0));
            holder.grant(Placement::Digest).await;
            assert_eq!(relied().await, (true, false, 1));

            let holder = Holder::new(case, "parent");
            holder.write(Placement::Digest).await;
            let (store, (namespace, child)) = (&holder.store, holder.blob());
            store
                .put_revision(namespace, child, None, None, None)
                .await
                .unwrap();
            let own = LinkKind::Digest(child.clone());
            store
                .insert_reference(namespace, child, &own)
                .await
                .unwrap();
            let pushed = holder.pushed(&index, "index");
            let push = holder.announce(&pushed).await;
            let relied = push.rely(holder.now).await.unwrap();
            assert!(relied[0].is_held() && relied[0].is_manifest);
            assert_eq!(holder.states().await, []);
            assert!(push.store(&relied, holder.now).await.unwrap());
            let references = store.listed_ref_entries(namespace, child).await.unwrap();
            let by_index = LinkKind::ReferencedBy(holder.manifest.clone());
            assert!(references.contains(&by_index), "{references:?}");
            let uses = store.uses(namespace, child, holder.now).await.unwrap();
            assert_eq!(uses, Uses::Recorded);
        })
        .await;
    }

    #[tokio::test]
    async fn a_push_keeps_its_own_uses_and_takes_back_those_it_replaces() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            let holder = Holder::new(case, "owner");
            let (store, namespace) = (&holder.store, &holder.namespace);
            let image = naming("layers", &holder.digest);
            let push = async |policy, body| {
                let pushed = PushedManifest {
                    policy,
                    ..holder.pushed(&image, body)
                };
                store_manifest(&holder.collector, &pushed, holder.now).await
            };
            let refused = push(ReferencePolicy::Strict, "refused").await.err();
            assert!(
                matches!(refused, Some(Error::ManifestBlobUnknown)),
                "{refused:?}"
            );
            let read = async || {
                store
                    .revision_record(namespace, &holder.manifest)
                    .await
                    .unwrap()
            };
            assert!(read().await.is_none());
            assert_eq!(holder.uses().await, []);

            // The layer may still come, and only the use would keep it then.
            let first = push(ReferencePolicy::Permissive, "first").await.unwrap();
            assert!(first.is_new && !first.tag_moved);
            assert_eq!(first.missing, slice::from_ref(&holder.digest));
            let listed = store.list_namespaces(10, None, &|_| true).await.unwrap();
            assert_eq!(listed.items, slice::from_ref(namespace));
            let first = read().await.unwrap();
            assert_eq!(first.body.as_deref(), Some("first"));
            let body = holder.blobs.read(&holder.manifest).await.unwrap();
            assert_eq!(body, b"first", "for 1.14");
            let uses = store
                .uses(namespace, &holder.digest, holder.now)
                .await
                .unwrap();
            assert_eq!(uses, Uses::Recorded);

            let grant = holder.grant(Placement::Digest).await;
            let nonce = UniqueId::generate();
            let id = grant.id();
            holder.put_own(OwnEntry::Condemned { id, nonce }).await;
            let again = push(ReferencePolicy::Strict, "again").await.unwrap();
            assert!(!again.is_new && again.missing.is_empty());
            let again = read().await.unwrap();
            assert_ne!(again.nonce, first.nonce);
            assert_eq!(again.created_at, first.created_at);
            assert_eq!(holder.states().await, [(grant, GrantState::Open)]);
            let references = [LinkKind::ReferencedBy(holder.manifest.clone())];
            let refs = store
                .listed_ref_entries(namespace, &holder.digest)
                .await
                .unwrap();
            assert_eq!(refs, references);

            // One that took too long may have had its uses collected.
            let pushed = holder.pushed(&image, "late");
            let late = holder.announce(&pushed).await;
            let relied = late.rely(holder.now).await.unwrap();
            let window = store.settings.request_window();
            let then = holder.now + window + TimeDelta::seconds(1);
            assert!(!late.store(&relied, then).await.unwrap());
            assert_eq!(read().await.unwrap().nonce, again.nonce);
            late.withdraw().await.unwrap();
            let kept = UseEntry {
                manifest: holder.manifest.clone(),
                nonce: again.nonce.unwrap(),
            };
            assert_eq!(holder.uses().await, [kept]);

            // Another manifest needs nothing of the grant that goes.
            holder.put_own(OwnEntry::Closing(id)).await;
            let placement = Placement::Id(UniqueId::generate().into());
            holder.grant(placement).await;
            let other = &Digest::sha256_of_bytes(b"another manifest");
            let pushed = PushedManifest {
                digest: other,
                ..holder.pushed(&image, "another manifest")
            };
            store_manifest(&holder.collector, &pushed, holder.now)
                .await
                .unwrap();
            let refs = store
                .listed_ref_entries(namespace, &holder.digest)
                .await
                .unwrap();
            assert_eq!(refs, references);
        })
        .await;
    }

    /// What a store restored from an incomplete backup has: every later upload
    /// would else hold the same nothing.
    #[tokio::test]
    async fn an_upload_replaces_a_grant_whose_bytes_are_gone() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            let holder = Holder::new(case, "uploader");
            let new_placement = || Placement::Id(BlobId::from(UniqueId::generate()));
            let own_dir = holder.digest.own_dir();
            for (namespace, stored, elsewhere) in [
                ("uploader", None, false),
                ("uploader", None, true),
                ("other", None, false),
                ("other", Some("la"), false),
            ] {
                let broken = Holder::new(case, namespace);
                let placement = new_placement();
                if let Some(stored) = stored {
                    let path = placement.path(&broken.digest);
                    let object = broken.blobs.object_store();
                    object.put(&path, Bytes::from(stored)).await.unwrap();
                }
                let (store, (namespace, digest)) = (&holder.store, broken.blob());
                let gone = store
                    .put_grant(namespace, digest, placement, SIZE)
                    .await
                    .unwrap();
                if elsewhere {
                    let healthy = Holder::new(case, "healthy");
                    healthy.grant(new_placement()).await;
                } else {
                    let (id, nonce) = (gone.id(), UniqueId::generate());
                    broken.put_own(OwnEntry::Condemned { id, nonce }).await;
                }

                let (held, uploaded) = holder.upload().await;
                assert_eq!(held.placement(), uploaded, "{namespace} {stored:?}");
                assert_eq!(holder.states().await, [(held, GrantState::Open)]);
                let left = store.object_store().list(&own_dir, LIST_PAGE, None).await;
                let left = left.unwrap().items;
                let kept = if elsewhere { 2 } else { 1 };
                assert_eq!(left.len(), kept, "{left:?}");

                // Now that they are there, no other upload adds a grant, or keeps
                // its bytes.
                let sharer = Holder::new(case, "sharer");
                for (other, adds) in [(&holder, false), (&sharer, true)] {
                    let (grant, unused) = other.upload().await;
                    assert_ne!(grant.placement(), unused);
                    assert_eq!(grant != held, adds);
                    let there = other.blobs.size_at(digest, unused).await;
                    assert!(matches!(there, Err(Error::BlobUnknown)), "{there:?}");
                }
                store.object_store().delete_prefix(&own_dir).await.unwrap();
            }
        })
        .await;
    }

    #[tokio::test]
    async fn an_upload_shares_the_grant_that_stays_longest() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            let owner = Holder::new(case, "uploader");
            let found = async || {
                let (namespace, digest) = owner.blob();
                let found = any_grant(&owner.store, Some(namespace), digest)
                    .await
                    .unwrap();
                found.map(|(_, grant)| grant.key)
            };
            assert_eq!(found().await, None);
            let closing = owner.grant(Placement::Digest).await;
            owner.put_own(OwnEntry::Closing(closing.id())).await;
            assert_eq!(found().await, Some(closing));
            let other = Holder::new(case, "other");
            let condemned = other.grant(Placement::Digest).await;
            let (id, nonce) = (condemned.id(), UniqueId::generate());
            other.put_own(OwnEntry::Condemned { id, nonce }).await;
            assert_eq!(found().await, Some(condemned));
            let open = Holder::new(case, "third").grant(Placement::Digest).await;
            assert_eq!(found().await, Some(open));
            // One of its own spares the namespace a second one.
            let own = owner.grant(Placement::Digest).await;
            assert_eq!(found().await, Some(own));
            // However many others list before it.
            Holder::new(case, "first").grant(Placement::Digest).await;
            assert_eq!(found().await, Some(own));
        })
        .await;
    }

    /// The client may have deleted the blob before it repeats the request.
    #[tokio::test]
    async fn a_repeated_closing_request_only_grants_bytes_that_stay() {
        for_each_backend_in(&[BlobLayout::InPlace], async |case| {
            let holder = Holder::new(case, "owner");
            let placement = Placement::Id(BlobId::from(UniqueId::generate()));
            let again = async |size| {
                let (collector, blob) = (&holder.collector, holder.blob());
                grant_again(collector, blob, placement, size, holder.now)
                    .await
                    .unwrap()
            };
            assert_eq!(again(SIZE).await, None, "no bytes");
            holder.write(placement).await;
            assert_eq!(again(SIZE + 1).await, None, "other bytes");

            let reclaim = ReclaimEntry {
                nonce: UniqueId::generate(),
                placement,
            };
            let store = &holder.store;
            store.put_reclaim(&holder.digest, &reclaim).await.unwrap();
            assert_eq!(again(SIZE).await, None, "bytes about to go");
            store
                .delete_reclaim(&holder.digest, &reclaim)
                .await
                .unwrap();
            // One that expired, and one about the bytes at the digest path.
            for harmless in [
                ReclaimEntry {
                    nonce: UniqueId::at(holder.now - store.settings.request_window() * 2),
                    placement,
                },
                ReclaimEntry {
                    nonce: UniqueId::generate(),
                    placement: Placement::Digest,
                },
            ] {
                store.put_reclaim(&holder.digest, &harmless).await.unwrap();
            }

            let grant = again(SIZE).await.unwrap();
            assert_eq!(again(SIZE).await, Some(grant), "one grant is enough");
            let id = GrantId::Unique(UniqueId::generate());
            assert_ne!(grant.id(), id);
            holder.put_own(OwnEntry::Closing(grant.id())).await;
            assert_ne!(again(SIZE).await.unwrap(), grant);
        })
        .await;
    }
}
