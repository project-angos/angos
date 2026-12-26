//! Cross-namespace blob reference tracking.
//!
//! One write-once, empty reference key per (namespace, link) under
//! [`DigestExt::blob_ref_dir`] records that a namespace references a blob.
//!
//! The two `read_blob_index*` readers report an absent index as
//! [`Error::NotFound`], which a collector must tell apart from an index that
//! exists and is empty; [`MetadataStore::referencing_namespaces`] and
//! [`MetadataStore::can_read`] serve the callers that read absence as
//! "nothing references it".

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::ready;
use std::ops::ControlFlow;
use std::time::Instant;

use bytes::Bytes;
use chrono::Utc;
use futures_util::future::try_join;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use tracing::instrument;

use angos_oci::{Digest, Namespace, namespace_belongs_to};
use angos_storage::Error as StorageError;

use crate::registry::Error;
use crate::registry::keys::{DigestExt, OwnEntry, parse_holder_key};
use crate::registry::metadata_store::{LinkKind, MetadataStore};

/// The reference keys a bounded namespace lookup lists per page: a namespace
/// holds one per link referencing the blob, usually a handful.
const REF_PAGE: u16 = 128;

/// Every namespace referencing one blob, with the links each references it
/// through.
pub type BlobIndex = HashMap<Namespace, HashSet<LinkKind>>;

impl MetadataStore {
    /// `namespace`'s `!r/` reference entries for `digest`.
    pub async fn listed_ref_entries(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<Vec<LinkKind>, Error> {
        let mut links = Vec::new();
        let dir = digest.blob_ref_namespace_dir(namespace);
        let mut entries = self.object_store().list_all(&dir);
        while let Some(entry) = entries.try_next().await? {
            links.extend(digest.parse_blob_ref_entry(&entry));
        }
        Ok(links)
    }

    /// Write one reference key per `(digest, link)` and confirm no collector
    /// run covers those digests. The keys land before anything that makes them
    /// reachable, so a crash leaves only an over-approximated reference; the
    /// clearance vouches for one grace period counted from the first key, and
    /// a caller slower than that cannot be vouched for at all, so it fails
    /// closed and the client retries. A covering run may sweep the keys just
    /// written, so they are written again once it has expired.
    pub async fn pin_references(
        &self,
        namespace: &Namespace,
        pins: &[(Digest, LinkKind)],
    ) -> Result<(), Error> {
        if pins.is_empty() {
            return Ok(());
        }
        let digests: Vec<&Digest> = pins.iter().map(|(digest, _)| digest).collect();
        if self.try_pin_references(namespace, pins, &digests).await?
            || (self.gc_wait_out(&digests).await?
                && self.try_pin_references(namespace, pins, &digests).await?)
        {
            return Ok(());
        }
        Err(Error::ReclamationInProgress(
            "blob reclamation in progress for a referenced blob; retry".to_string(),
        ))
    }

    /// One wave of [`Self::pin_references`]. `false` means an unexpired
    /// collector run covers one of `digests`, so the keys cannot be relied on.
    async fn try_pin_references(
        &self,
        namespace: &Namespace,
        pins: &[(Digest, LinkKind)],
        digests: &[&Digest],
    ) -> Result<bool, Error> {
        let started_at = Instant::now();
        stream::iter(pins.iter().map(Ok))
            .try_for_each_concurrent(
                self.settings.reference_write_concurrency.get(),
                |(digest, link)| self.insert_reference(namespace, digest, link),
            )
            .await?;

        if self.gc_blocked(digests).await? {
            return Ok(false);
        }
        if started_at.elapsed().as_secs() > self.settings.gc_grace_secs {
            return Err(Error::ReclamationInProgress(
                "reference wave outlasted the reclamation grace period; retry".to_string(),
            ));
        }
        Ok(true)
    }

    /// Record that `namespace` references `digest` through `link`. Idempotent:
    /// the key's existence is the whole record.
    #[instrument(skip(self))]
    pub async fn insert_reference(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        link: &LinkKind,
    ) -> Result<(), Error> {
        self.object_store()
            .put(&digest.blob_ref_path(namespace, link), Bytes::new())
            .await
            .map_err(Error::from)
    }

    /// Drop one of `namespace`'s reference keys for `digest`; deleting a key
    /// that is already gone is a no-op.
    #[instrument(skip(self))]
    pub async fn remove_reference(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        link: &LinkKind,
    ) -> Result<(), Error> {
        self.object_store()
            .delete(&digest.blob_ref_path(namespace, link))
            .await
            .map_err(Error::from)
    }

    /// Revoke `namespace`'s ownership of `digest`, the only reference removal
    /// a writer ever performs. The bytes are the collector's to reclaim once
    /// every reference is stale.
    pub async fn revoke_blob_ownership(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<(), Error> {
        self.remove_reference(namespace, digest, &LinkKind::Blob(digest.clone()))
            .await
    }

    /// Insert `namespace`'s blob ownership reference with one idempotent put.
    /// Correct on its own only for freshly written bytes, which the grace
    /// period covers; pre-existing bytes need
    /// [`blob_ownership::grant_existing`](crate::registry::blob_ownership::grant_existing).
    pub async fn grant(&self, namespace: &Namespace, digest: &Digest) -> Result<(), Error> {
        self.insert_reference(namespace, digest, &LinkKind::Blob(digest.clone()))
            .await
    }

    /// Whether `namespace` holds the `own` key on `digest`, granted by an
    /// upload, a mount or a cache fill.
    pub async fn owns(&self, namespace: &Namespace, digest: &Digest) -> Result<bool, Error> {
        Ok(self
            .object_store()
            .exists(&digest.blob_ref_own_path(namespace))
            .await?)
    }

    /// Whether `namespace` holds a live reference to `digest`: read
    /// authorization for its bytes, and the ownership a push must already
    /// hold to reference them. Writers never remove reference keys, so a raw
    /// entry is not ownership: the `own` key grants directly, and one head
    /// answers that common case before the fuller listing; anything else
    /// counts only while [`Self::reference_backed`] vouches for it, or a stale
    /// manifest reference would resurrect a blob the namespace deleted.
    pub async fn can_read(&self, namespace: &Namespace, digest: &Digest) -> Result<bool, Error> {
        Ok(self.owns(namespace, digest).await?
            || self.has_backed_reference(namespace, digest).await?)
    }

    /// Whether [`Self::reference_backed`] vouches for one of `namespace`'s
    /// reference entries for `digest`, its `own` key aside.
    pub async fn has_backed_reference(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<bool, Error> {
        let entries = self.listed_ref_entries(namespace, digest).await?;
        let looks: Vec<_> = entries
            .iter()
            .map(|entry| self.reference_backed(namespace, entry, digest))
            .collect();
        stream::iter(looks)
            .buffer_unordered(self.settings.reference_write_concurrency.get())
            .try_any(ready)
            .await
    }

    /// The first `limit` local namespaces referencing `digest`, or holding it by
    /// a grant, in name order; empty when none do.
    pub async fn referencing_namespaces(
        &self,
        digest: &Digest,
        limit: usize,
    ) -> Result<Vec<Namespace>, Error> {
        let mut namespaces = BTreeSet::new();
        self.visit_referencing_namespaces(digest, None, |namespace| {
            namespaces.insert(namespace.clone());
            if namespaces.len() > limit {
                namespaces.pop_last();
            }
            // The rest of this walk sorts after every name kept so far.
            if namespaces.len() == limit && namespaces.last() <= Some(&namespace) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        Ok(namespaces.into_iter().collect())
    }

    /// Passes the namespace of each reference key on `digest` to `visit`, in
    /// name order from `after`, until it breaks. On a store that has switched,
    /// the holders by a grant follow in a second walk, in name order again,
    /// which a break in the first one does not prevent.
    async fn visit_referencing_namespaces(
        &self,
        digest: &Digest,
        after: Option<String>,
        mut visit: impl FnMut(Namespace) -> ControlFlow<()>,
    ) -> Result<(), Error> {
        let referencing = |key: &str| Namespace::try_new(&digest.parse_blob_ref(key)?.0).ok();
        self.visit_namespaces_below(
            &digest.blob_ref_dir(),
            referencing,
            after.clone(),
            &mut visit,
        )
        .await?;
        if self.switched().await {
            let granted = |key: &str| match parse_holder_key(key)? {
                (namespace, OwnEntry::Grant { .. }) => Some(namespace),
                _ => None,
            };
            self.visit_namespaces_below(&digest.own_dir(), granted, after, &mut visit)
                .await?;
        }
        Ok(())
    }

    /// Passes the namespaces `parse` reads in the keys of `dir` to `visit`.
    /// They list in namespace order, since the `!` ending a namespace sorts
    /// below every character one holds, so each page resumes past the last
    /// namespace it reached: one referencing the blob through thousands of
    /// manifests costs a page, not a read through.
    async fn visit_namespaces_below(
        &self,
        dir: &str,
        parse: impl Fn(&str) -> Option<Namespace>,
        mut after: Option<String>,
        visit: &mut impl FnMut(Namespace) -> ControlFlow<()>,
    ) -> Result<(), Error> {
        loop {
            let page = self
                .object_store()
                .list_after(dir, REF_PAGE, None, after.take())
                .await?;
            for key in &page.items {
                if let Some(namespace) = parse(key)
                    && visit(namespace).is_break()
                {
                    return Ok(());
                }
            }
            let (Some(_), Some(last)) = (page.next_token, page.items.last()) else {
                return Ok(());
            };
            // `"` follows `!` and sorts below every namespace character, so
            // listing after `<namespace>"` resumes at the next namespace.
            after = Some(match last.split_once('!') {
                Some((namespace, _)) => format!("{namespace}\""),
                None => last.clone(),
            });
        }
    }

    /// The first namespace `accepts` keeps, in name order, among `repository`
    /// and those under it referencing `digest`, or holding it by a grant.
    pub async fn referencing_namespace_in(
        &self,
        digest: &Digest,
        repository: &Namespace,
        accepts: impl Fn(&Namespace) -> bool,
    ) -> Result<Option<Namespace>, Error> {
        // `0` follows `/`, so every name from this one on is past the repository.
        let end = format!("{repository}0");
        let mut found = None;
        self.visit_referencing_namespaces(digest, Some(repository.to_string()), |namespace| {
            if found.is_some() || namespace.as_ref() >= end.as_str() {
                return ControlFlow::Break(());
            }
            if namespace_belongs_to(&namespace, repository) && accepts(&namespace) {
                found = Some(namespace);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        })
        .await?;
        Ok(found)
    }

    /// Every namespace referencing `digest` with the links it references
    /// through. [`Error::NotFound`] when no key does, which a collector must
    /// tell apart from an index that exists and is empty.
    #[instrument(skip(self))]
    pub async fn read_blob_index(&self, digest: &Digest) -> Result<BlobIndex, Error> {
        let mut index = BlobIndex::default();
        let dir = digest.blob_ref_dir();
        let mut keys = self.object_store().list_all(&dir);
        while let Some(key) = keys.try_next().await? {
            let Some((raw, link)) = digest.parse_blob_ref(&key) else {
                continue;
            };
            let Ok(namespace) = Namespace::try_new(&raw) else {
                continue;
            };
            index.entry(namespace).or_default().insert(link);
        }

        if index.is_empty() {
            return Err(Error::NotFound);
        }
        Ok(index)
    }

    /// The links `namespace` references `digest` through, and
    /// [`Error::NotFound`] when it references it through none.
    #[instrument(skip(self))]
    pub async fn read_blob_index_namespace(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<HashSet<LinkKind>, Error> {
        let own = async {
            Ok::<_, Error>(
                self.object_store()
                    .exists(&digest.blob_ref_own_path(namespace))
                    .await?,
            )
        };
        let (owned, links) = try_join(own, self.listed_ref_entries(namespace, digest)).await?;
        let mut links = HashSet::from_iter(links);
        if owned {
            links.insert(LinkKind::Blob(digest.clone()));
        }
        if links.is_empty() {
            return Err(Error::NotFound);
        }
        Ok(links)
    }

    /// Whether the link behind a reference entry still backs it: a tag,
    /// revision, or referrer while it resolves to `blob`, a per-referrer entry
    /// while the referring manifest's revision resolves.
    pub async fn reference_backed(
        &self,
        namespace: &Namespace,
        link: &LinkKind,
        blob: &Digest,
    ) -> Result<bool, Error> {
        match link {
            // Ownership is answered before this, so an `own` key never
            // reaches here.
            LinkKind::Blob(_) => return Ok(false),
            // Asked of every manifest that ever named the blob, whose record
            // holds its body.
            LinkKind::ReferencedBy(referrer) => {
                return self.revision_exists(namespace, referrer).await;
            }
            LinkKind::Tag(_) | LinkKind::Digest(_) | LinkKind::Referrer { .. } => {}
        }
        match self.read_link(namespace, link).await {
            Ok(metadata) => Ok(&metadata.target == blob),
            Err(Error::NotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Whether one of `links`, `namespace`'s reference entries for `digest`,
    /// is a manifest reference still in force: younger than the grace period
    /// or backed by a resolving revision, since writers never remove one.
    pub async fn manifest_references_live(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        links: &HashSet<LinkKind>,
    ) -> Result<bool, Error> {
        for link in links {
            if matches!(link, LinkKind::ReferencedBy(_))
                && (self.reference_backed(namespace, link, digest).await?
                    || self
                        .key_within_grace(&digest.blob_ref_path(namespace, link))
                        .await?
                        == Some(true))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Collector-side liveness over the reference index: `own` pins
    /// unconditionally, and any other key pins while it is younger than the
    /// grace period or its backing link resolves. The blob-data age gate is
    /// the caller's, since the bytes live in the blob store.
    pub async fn blob_references_live(&self, digest: &Digest) -> Result<bool, Error> {
        let dir = digest.blob_ref_dir();
        let mut keys = self.object_store().list_all(&dir);
        while let Some(key) = keys.try_next().await? {
            let Some((raw, link)) = digest.parse_blob_ref(&key) else {
                continue;
            };
            if matches!(link, LinkKind::Blob(_)) {
                return Ok(true);
            }
            match self.key_within_grace(&format!("{dir}/{key}")).await? {
                Some(true) => return Ok(true),
                Some(false) => {}
                None => continue,
            }
            let Ok(namespace) = Namespace::try_new(&raw) else {
                // A key angos cannot address is left to quarantine, and
                // pins until then.
                return Ok(true);
            };
            if self.reference_backed(&namespace, &link, digest).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether one of `namespace`'s reference keys for `digest` is younger than
    /// the grace period. A push naming the digest, by tag or from an index,
    /// rewrites its key before anything else, so a young one marks a push that
    /// an earlier judgement of the digest may not have seen.
    pub async fn referenced_within_grace(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<bool, Error> {
        let dir = digest.blob_ref_namespace_dir(namespace);
        let mut entries = self.object_store().list_all(&dir);
        while let Some(entry) = entries.try_next().await? {
            if self.key_within_grace(&format!("{dir}/{entry}")).await? == Some(true) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the key at `key` is younger than the grace period, or carries no
    /// timestamp, which never counts in favour of deletion; `None` once gone.
    async fn key_within_grace(&self, key: &str) -> Result<Option<bool>, Error> {
        match self.object_store().head(key).await {
            Ok(meta) => Ok(Some(meta.last_modified.is_none_or(|modified| {
                Utc::now().signed_duration_since(modified).num_seconds()
                    < i64::try_from(self.settings.gc_grace_secs).unwrap_or(i64::MAX)
            }))),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete every reference key of a reclaimed blob. Only the collector
    /// calls this, and only after the marker protocol has fenced the
    /// blob-data delete.
    pub async fn delete_blob_references(&self, digest: &Digest) -> Result<(), Error> {
        self.object_store()
            .delete_prefix(&digest.blob_ref_dir())
            .await
            .map_err(Error::from)
    }
}

#[cfg(test)]
mod tests {
    use std::slice;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use futures_util::future::try_join_all;
    use tokio::task::yield_now;

    use angos_oci::{Digest, Namespace, Tag};
    use angos_storage::Error as StorageError;
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

    use crate::registry::Error;
    use crate::registry::keys::{OwnEntry, Placement, ReclaimEntry, UniqueId};
    use crate::registry::metadata_store::{DEFAULT_REFERENCE_WRITE_CONCURRENCY, LinkKind};
    use crate::registry::test_utils::{
        BlobLayout, counting_metadata_store, create_link, drop_links, for_each_backend,
        for_each_backend_in, fs_test_stack, metadata_store_over, put_blob_direct,
    };

    /// Records the most PUTs ever in flight at once.
    struct PeakPuts {
        in_flight: AtomicUsize,
        peak: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StoreHook for PeakPuts {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if matches!(op, StoreOp::Put { .. }) {
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                yield_now().await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    /// A manifest listing many digests pins them in a bounded wave, not one
    /// PUT per digest at once.
    #[tokio::test]
    async fn pin_references_bounds_the_put_wave() {
        let stack = fs_test_stack();
        let peak = Arc::new(AtomicUsize::new(0));
        let m = metadata_store_over(Arc::new(HookedStore::new(
            stack.metadata_store.object_store().clone(),
            PeakPuts {
                in_flight: AtomicUsize::new(0),
                peak: peak.clone(),
            },
        )));
        let manifest = Digest::sha256_of_bytes(b"a manifest listing many layers");
        let pins: Vec<(Digest, LinkKind)> = (0..4 * DEFAULT_REFERENCE_WRITE_CONCURRENCY.get())
            .map(|i| {
                let layer = Digest::sha256_of_bytes(format!("layer {i}").as_bytes());
                (layer, LinkKind::ReferencedBy(manifest.clone()))
            })
            .collect();

        m.pin_references(&Namespace::try_new("pin-wave").unwrap(), &pins)
            .await
            .unwrap();

        assert_eq!(
            peak.load(Ordering::SeqCst),
            DEFAULT_REFERENCE_WRITE_CONCURRENCY.get()
        );
    }

    /// A namespace referencing the blob through more keys than a page holds is
    /// listed past, not read through, and the namespaces after it still come
    /// back in name order.
    #[tokio::test]
    async fn referencing_namespaces_list_past_a_namespace_with_many_references() {
        for_each_backend(async |test_case| {
            let (m, lists) =
                counting_metadata_store(test_case.metadata_store().object_store().clone(), |op| {
                    matches!(op, StoreOp::List { .. })
                });
            let digest = Digest::sha256_of_bytes(b"a popular base layer");
            let heavy = Namespace::try_new("ref-heavy").unwrap();
            try_join_all((0..300).map(|i| {
                let manifest = Digest::sha256_of_bytes(format!("manifest {i}").as_bytes());
                let (m, heavy, digest) = (&m, &heavy, &digest);
                async move {
                    m.insert_reference(heavy, digest, &LinkKind::ReferencedBy(manifest))
                        .await
                }
            }))
            .await
            .unwrap();
            let names = ["ref-heavy", "ref-heavy-b", "ref-heavy/b", "ref-light"];
            for name in &names[1..] {
                m.grant(&Namespace::try_new(name).unwrap(), &digest)
                    .await
                    .unwrap();
            }
            let listed = |namespaces: Vec<Namespace>| -> Vec<String> {
                namespaces.iter().map(ToString::to_string).collect()
            };

            // Learning the layout lists too, once per process. A switched store
            // has the grants to list as well.
            let grants = usize::from(m.switched().await);
            lists.store(0, Ordering::SeqCst);
            let all = m.referencing_namespaces(&digest, 10).await.unwrap();
            assert_eq!(listed(all), names);
            assert_eq!(
                lists.load(Ordering::SeqCst),
                2 + grants,
                "the heavy namespace costs one page"
            );
            let first = m.referencing_namespaces(&digest, 2).await.unwrap();
            assert_eq!(listed(first), names[..2]);
            let (heavy, heavy_b) = (&heavy, &Namespace::try_new("ref-heavy-b").unwrap());
            assert_eq!(
                m.referencing_namespace_in(&digest, heavy, |namespace| namespace != heavy)
                    .await
                    .unwrap(),
                Some(Namespace::try_new("ref-heavy/b").unwrap()),
                "a name sharing only the prefix is no part of the repository"
            );
            assert_eq!(
                m.referencing_namespace_in(&digest, heavy_b, |namespace| namespace != heavy_b)
                    .await
                    .unwrap(),
                None
            );
        })
        .await;
    }

    /// The holders by a grant are found among those by a reference, in name
    /// order. A mount still being checked holds nothing.
    #[tokio::test]
    async fn referencing_namespaces_count_those_holding_a_grant() {
        for_each_backend_in(&[BlobLayout::InPlace], async |test_case| {
            let m = test_case.metadata_store();
            let digest = &Digest::sha256_of_bytes(b"a layer of either layout");
            let repo = |name: &str| Namespace::try_new(name).unwrap();
            let (placement, size) = (Placement::Id(UniqueId::generate().into()), 4);
            for name in ["app/b", "app/d"] {
                m.grant(&repo(name), digest).await.unwrap();
            }
            for name in ["app/a", "app/b", "app/c"] {
                m.put_grant(&repo(name), digest, placement, size)
                    .await
                    .unwrap();
            }
            let id = UniqueId::generate();
            let pending = OwnEntry::Pending {
                id,
                placement,
                size,
            };
            m.put_own(&repo("app/0"), digest, &pending).await.unwrap();
            let nonce = UniqueId::generate();
            m.put_reclaim(digest, &ReclaimEntry { nonce, placement })
                .await
                .unwrap();

            let holders = ["app/a", "app/b", "app/c", "app/d"].map(repo);
            for limit in 1..6 {
                assert_eq!(
                    m.referencing_namespaces(digest, limit).await.unwrap(),
                    holders[..limit.min(4)],
                    "the first {limit}"
                );
            }
            let app = &repo("app");
            assert_eq!(
                m.referencing_namespace_in(digest, app, |namespace| *namespace == holders[0])
                    .await
                    .unwrap(),
                Some(holders[0].clone())
            );
        })
        .await;
    }

    /// A dropped tag stops resolving while its reference key stays for the
    /// collector, and the tags around it are untouched.
    #[tokio::test]
    async fn a_dropped_tag_goes_but_its_reference_key_stays() {
        for_each_backend(async |test_case| {
            let m = test_case.metadata_store();
            let namespace = &Namespace::try_new("parallel-mixed-ns").unwrap();
            let digest_a = put_blob_direct(&test_case.blob_store(), b"content-a").await;
            let digest_b = put_blob_direct(&test_case.blob_store(), b"content-b").await;
            let (v1, v2) = (
                LinkKind::Tag(Tag::try_new("v1").unwrap()),
                LinkKind::Tag(Tag::try_new("v2").unwrap()),
            );
            create_link(&m, namespace, &v1, &digest_a).await;
            create_link(&m, namespace, &v2, &digest_b).await;

            drop_links(&m, namespace, slice::from_ref(&v1))
                .await
                .unwrap();

            assert!(matches!(
                m.read_link(namespace, &v1).await,
                Err(Error::NotFound)
            ));
            assert_eq!(m.read_link(namespace, &v2).await.unwrap().target, digest_b);
            let index_a = m.read_blob_index(&digest_a).await.unwrap();
            assert!(
                index_a
                    .get(namespace)
                    .is_some_and(|links| links.contains(&v1)),
                "the stale entry is the collector's to prune, not the writer's"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_duplicated_layer_keeps_other_referrers() {
        for_each_backend(async |test_case| {
            let m = test_case.metadata_store();
            let namespace = &Namespace::try_new("tracked-duplicate-layer-ns").unwrap();

            let layer_digest =
                put_blob_direct(&test_case.blob_store(), b"layer listed twice").await;
            let first_manifest_digest =
                put_blob_direct(&test_case.blob_store(), b"manifest c content").await;
            let second_manifest_digest =
                put_blob_direct(&test_case.blob_store(), b"manifest d content").await;

            m.pin_references(
                namespace,
                &[(
                    layer_digest.clone(),
                    LinkKind::ReferencedBy(first_manifest_digest.clone()),
                )],
            )
            .await
            .unwrap();

            // A manifest listing the same layer twice pins the same key twice.
            let duplicated = vec![
                (
                    layer_digest.clone(),
                    LinkKind::ReferencedBy(second_manifest_digest.clone()),
                );
                2
            ];
            m.pin_references(namespace, &duplicated).await.unwrap();

            let blob_index = m.read_blob_index(&layer_digest).await.unwrap();
            let links = blob_index
                .get(namespace)
                .expect("Blob index should have an entry for the namespace");
            assert!(
                links.contains(&LinkKind::ReferencedBy(first_manifest_digest.clone()))
                    && links.contains(&LinkKind::ReferencedBy(second_manifest_digest.clone())),
                "the duplicated push must leave one per-referrer entry per manifest"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn test_shared_blob_pin_survives_other_manifest_delete() {
        for_each_backend(async |test_case| {
            let m = test_case.metadata_store();
            let namespace = &Namespace::try_new("shared-config-delete-ns").unwrap();

            let config_digest =
                put_blob_direct(&test_case.blob_store(), b"shared config bytes").await;
            let first_manifest =
                put_blob_direct(&test_case.blob_store(), b"first sharing manifest").await;
            let second_manifest =
                put_blob_direct(&test_case.blob_store(), b"second sharing manifest").await;

            for manifest in [&first_manifest, &second_manifest] {
                m.pin_references(
                    namespace,
                    &[(
                        config_digest.clone(),
                        LinkKind::ReferencedBy(manifest.clone()),
                    )],
                )
                .await
                .unwrap();
                m.put_revision(namespace, manifest, None, None, None)
                    .await
                    .unwrap();
            }

            // The first manifest's delete drops its record; its per-referrer key on
            // the shared config is the collector's, so the pin survives.
            drop_links(&m, namespace, &[LinkKind::Digest(first_manifest.clone())])
                .await
                .unwrap();

            let links = m
                .read_blob_index_namespace(namespace, &config_digest)
                .await
                .unwrap();
            let surviving = LinkKind::ReferencedBy(second_manifest.clone());
            let deleted = LinkKind::ReferencedBy(first_manifest.clone());
            assert!(
                links.contains(&surviving),
                "the surviving manifest's entry must remain"
            );
            assert!(
                m.reference_backed(namespace, &surviving, &config_digest)
                    .await
                    .unwrap(),
                "the surviving manifest's entry must still be backed"
            );
            assert!(
                !m.reference_backed(namespace, &deleted, &config_digest)
                    .await
                    .unwrap(),
                "the deleted manifest's entry must read as unbacked"
            );
        })
        .await;
    }

    /// A read authorization check heads the `own` key once, whether it hits or
    /// falls through to the listing.
    #[tokio::test]
    async fn can_read_heads_the_own_key_once() {
        for_each_backend(async |test_case| {
            let (m, heads) =
                counting_metadata_store(test_case.metadata_store().object_store().clone(), |op| {
                    matches!(op, StoreOp::Head { .. })
                });
            let digest = Digest::sha256_of_bytes(b"a blob only one namespace owns");
            let (owner, other) = (
                Namespace::try_new("can-read-owner").unwrap(),
                Namespace::try_new("can-read-other").unwrap(),
            );
            m.grant(&owner, &digest).await.unwrap();

            heads.store(0, Ordering::SeqCst);
            assert!(m.can_read(&owner, &digest).await.unwrap());
            assert_eq!(heads.load(Ordering::SeqCst), 1, "a hit costs one head");

            heads.store(0, Ordering::SeqCst);
            assert!(!m.can_read(&other, &digest).await.unwrap());
            assert_eq!(
                heads.load(Ordering::SeqCst),
                1,
                "a miss must not head the own key again before listing"
            );
        })
        .await;
    }

    /// Two namespaces pin one blob independently: neither write clobbers the
    /// other's entry.
    #[tokio::test]
    async fn two_namespaces_pin_one_blob_independently() {
        for_each_backend(async |test_case| {
            let m = test_case.metadata_store();
            let other_ns = &Namespace::try_new("other-ns").unwrap();
            let my_ns = &Namespace::try_new("my-ns").unwrap();
            let digest = put_blob_direct(&test_case.blob_store(), b"shared content").await;

            let other_tag = LinkKind::Tag(Tag::try_new("stable").unwrap());
            create_link(&m, other_ns, &other_tag, &digest).await;
            let my_tag = LinkKind::Tag(Tag::try_new("latest").unwrap());
            create_link(&m, my_ns, &my_tag, &digest).await;

            let blob_index = m.read_blob_index(&digest).await.unwrap();
            let other_links = blob_index
                .get(other_ns)
                .expect("Blob index should have entry for other-ns");
            assert!(
                other_links.contains(&other_tag),
                "other-ns links: {other_links:?}"
            );

            let my_links = blob_index
                .get(my_ns)
                .expect("Blob index should have entry for my-ns");
            assert!(my_links.contains(&my_tag), "my-ns links: {my_links:?}");
        })
        .await;
    }
}
