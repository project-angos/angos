//! Tag state as ordered write-once entries.
//!
//! A tag is the set of entries under its [`NamespaceExt::tag_entry_dir`], each
//! named `<ord>.<kind>.<algo>.<hash>` with an inverted-timestamp `<ord>` so a
//! listing yields newest first. Writers only append, so last-writer-wins is a
//! property of the key names and concurrent writers never contend; a tag with
//! no entries does not exist.

use std::pin::pin;

use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::TryStreamExt;

use angos_oci::{Digest, Namespace, Tag};
use angos_storage::{Error as StorageError, paginated};

use crate::registry::Error;
use crate::registry::keys::{NamespaceExt, TagEntry, TagEntryKind};
use crate::registry::metadata_store::{LinkMetadata, MetadataStore};

/// Entry names a tag resolution lists per round trip: the newest group is
/// almost always one entry, and a page stops the I/O where the walk stops.
const WINNER_PAGE: u16 = 8;

/// The timestamp a locally authored entry carries: this replica's clock,
/// truncated to the millisecond its key encodes and floored one millisecond
/// above the entry it supersedes.
///
/// Replicas sharing a backend can have skewed clocks; without the floor a
/// write stamped below the current winner lands as the loser, and the client
/// is told the tag moved when it did not.
fn local_entry_ts(now: DateTime<Utc>, superseded: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let now = DateTime::from_timestamp_millis(now.timestamp_millis()).unwrap_or(now);
    match superseded {
        // Equal counts: a same-ordinal tie resolves on the digest, not on who
        // wrote last.
        Some(superseded) if superseded >= now => superseded + TimeDelta::milliseconds(1),
        _ => now,
    }
}

/// Whether `entry` beats `winner` within a group: same millisecond, then the
/// highest digest, then a `set` over the `del` of that digest.
pub fn beats(entry: &TagEntry, winner: &TagEntry) -> bool {
    entry.ord() == winner.ord()
        && (entry.digest() > winner.digest()
            || (entry.digest() == winner.digest() && matches!(winner, TagEntry::Deletion { .. })))
}

/// Whether a tag whose winning entry is `winner` points at `target`.
pub fn points_at(winner: Option<&TagEntry>, target: &Digest) -> bool {
    matches!(winner, Some(TagEntry::Set { digest, .. }) if digest == target)
}

/// The metadata a winning entry resolves to; `None` for a tombstone.
/// `media_type` is always `None` because the winner comes from key names alone.
pub fn live_metadata(entry: TagEntry) -> Option<LinkMetadata> {
    match entry {
        TagEntry::Set {
            authored_at,
            digest,
            ..
        } => Some(LinkMetadata {
            target: digest,
            created_at: authored_at,
            media_type: None,
            descriptor: None,
        }),
        TagEntry::Deletion { .. } => None,
    }
}

impl MetadataStore {
    /// Point `tag` at `target` with one entry put, returning whether the tag
    /// changed. A re-push of the digest it holds writes a fresh entry, so
    /// retention sees the push; only a replicated write no newer than that
    /// entry is a replay, which writes nothing and returns `false`.
    ///
    /// A replicated write carries its author's time; anything else stamps this
    /// replica's clock floored above the newest entry, tombstone included, so
    /// the entry wins resolution whatever the skew between replicas.
    pub async fn put_tag_entry(
        &self,
        namespace: &Namespace,
        tag: &Tag,
        target: &Digest,
        authored_at: Option<DateTime<Utc>>,
    ) -> Result<bool, Error> {
        let winner = self.resolve_tag_winner(namespace, tag).await?;
        let moves = !points_at(winner.as_ref(), target);
        let written = self
            .supersede_tag(namespace, tag, target, authored_at, winner.as_ref())
            .await?;
        if moves {
            self.index_namespace(namespace).await;
        }
        Ok(written)
    }

    /// [`Self::put_tag_entry`] over the `winner` its caller read, which leaves
    /// the catalog to that caller.
    pub async fn supersede_tag(
        &self,
        namespace: &Namespace,
        tag: &Tag,
        target: &Digest,
        authored_at: Option<DateTime<Utc>>,
        winner: Option<&TagEntry>,
    ) -> Result<bool, Error> {
        let newest = winner.and_then(TagEntry::authored_at);
        // Compared at the millisecond the entry key encodes.
        let replay = points_at(winner, target)
            && authored_at
                .zip(newest)
                .is_some_and(|(authored_at, newest)| {
                    authored_at.timestamp_millis() <= newest.timestamp_millis()
                });
        if replay {
            return Ok(false);
        }
        let created_at = authored_at.unwrap_or_else(|| local_entry_ts(Utc::now(), newest));

        // The key name is the whole record, so the body is empty.
        let key = namespace.tag_entry_path(tag, created_at, TagEntryKind::Set, target);
        self.object_store().put(&key, Bytes::new()).await?;
        Ok(true)
    }

    /// Claim immutable `tag` for `target` with one create-if-absent, so that
    /// of first pushes racing on any replica exactly one holds it; `false`
    /// when another digest does. Deleting the tag releases the claim.
    pub async fn claim_tag(
        &self,
        namespace: &Namespace,
        tag: &Tag,
        target: &Digest,
    ) -> Result<bool, Error> {
        let key = namespace.tag_claim_path(tag);
        let claim = Bytes::from(target.to_string());
        if self
            .object_store()
            .create_if_absent(&key, claim.clone())
            .await?
        {
            return Ok(true);
        }
        match self.object_store().get(&key).await {
            Ok(held) => Ok(held == claim),
            // Released meanwhile by a delete: refused, and the client retries.
            Err(StorageError::NotFound) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// End `tag` with one tombstone entry naming the digest it held, which
    /// tag history requires, and release its immutability claim. A tag with
    /// no live entry has nothing to end, but its claim still goes, so deleting
    /// it frees a claim a failed push left behind.
    pub async fn put_tag_tombstone(
        &self,
        namespace: &Namespace,
        tag: &Tag,
        authored_at: Option<DateTime<Utc>>,
    ) -> Result<(), Error> {
        match self.resolve_tag(namespace, tag).await {
            Ok(current) => {
                let created_at =
                    authored_at.unwrap_or_else(|| local_entry_ts(Utc::now(), current.created_at));
                let key = namespace.tag_entry_path(
                    tag,
                    created_at,
                    TagEntryKind::Deletion,
                    &current.target,
                );
                self.object_store().put(&key, Bytes::new()).await?;
            }
            Err(Error::NotFound) => {}
            Err(e) => return Err(e),
        }
        self.object_store()
            .delete(&namespace.tag_claim_path(tag))
            .await?;
        Ok(())
    }

    /// Resolve `tag` to link-shaped metadata from its newest entry group's
    /// winner; a tombstone winner reads as `NotFound`.
    pub async fn resolve_tag(
        &self,
        namespace: &Namespace,
        tag: &Tag,
    ) -> Result<LinkMetadata, Error> {
        self.resolve_tag_winner(namespace, tag)
            .await?
            .and_then(live_metadata)
            .ok_or(Error::NotFound)
    }

    /// The winner of the tag's newest complete entry group, tombstones
    /// included; `None` when the tag has no entries. Reads until the ordinal
    /// changes, so a same-millisecond pair straddling a page is never split.
    pub async fn resolve_tag_winner(
        &self,
        namespace: &Namespace,
        tag: &Tag,
    ) -> Result<Option<TagEntry>, Error> {
        let dir = namespace.tag_entry_dir(tag);
        let mut names = pin!(paginated(|token| {
            self.object_store().list(&dir, WINNER_PAGE, token)
        }));
        let mut winner: Option<TagEntry> = None;
        while let Some(name) = names.try_next().await? {
            let Ok(entry) = name.parse::<TagEntry>() else {
                continue;
            };
            match &winner {
                Some(current) if entry.ord() != current.ord() => break,
                Some(current) if !beats(&entry, current) => {}
                _ => winner = Some(entry),
            }
        }
        Ok(winner)
    }

    /// Move one superseded tag entry under the `!hist/` prefix, re-reading the
    /// body so a racing writer's entry is copied as it stands. The hist key
    /// lands before the delete, so an interruption duplicates the entry rather
    /// than losing it, and a source entry already gone means an earlier run
    /// finished the move.
    pub async fn demote_tag_entry(
        &self,
        namespace: &Namespace,
        tag: &Tag,
        entry_name: &str,
    ) -> Result<(), Error> {
        let entry_key = format!("{}/{entry_name}", namespace.tag_entry_dir(tag));
        let body = match self.object_store().get(&entry_key).await {
            Ok(body) => body,
            Err(StorageError::NotFound) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        // An interrupted earlier demotion may already have written the copy;
        // the delete below finishes the move either way.
        self.object_store()
            .create_if_absent(&namespace.tag_hist_path(tag, entry_name), Bytes::from(body))
            .await?;
        match self.object_store().delete(&entry_key).await {
            Ok(()) | Err(StorageError::NotFound) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::max;
    use std::sync::Arc;

    use chrono::SubsecRound;
    use tempfile::TempDir;
    use tokio::join;

    use angos_storage::ObjectStore;
    use angos_storage::fs::{Backend as StorageFsBackend, Durability};

    use super::*;
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::test_utils::{
        FSRegistryTestCase, RegistryTestCase, drop_links, metadata_store_over,
    };

    #[test]
    fn a_same_millisecond_tie_goes_to_the_highest_digest_then_the_push() {
        let (low, high) = {
            let a = Digest::sha256_of_bytes(b"a");
            let b = Digest::sha256_of_bytes(b"b");
            if a < b { (a, b) } else { (b, a) }
        };
        let set = |ord, digest: &Digest| TagEntry::Set {
            ord,
            authored_at: None,
            digest: digest.clone(),
        };
        let del = |ord, digest: &Digest| TagEntry::Deletion {
            ord,
            authored_at: None,
            held: digest.clone(),
        };

        assert!(beats(&set(1, &high), &set(1, &low)));
        assert!(!beats(&set(1, &low), &set(1, &high)));
        assert!(beats(&del(1, &high), &set(1, &low)));
        assert!(beats(&set(1, &low), &del(1, &low)));
        assert!(!beats(&del(1, &low), &set(1, &low)));
        assert!(
            !beats(&set(2, &high), &set(1, &low)),
            "an older millisecond never beats the newest group"
        );
    }

    #[test]
    fn a_local_entry_is_floored_above_the_one_it_supersedes() {
        let now = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
        let ms = TimeDelta::milliseconds(1);

        // The key encodes only the millisecond, so a stamp later inside the
        // superseded one must still land a whole millisecond above it.
        assert_eq!(
            local_entry_ts(now + TimeDelta::microseconds(700), Some(now)),
            now + ms
        );

        assert_eq!(local_entry_ts(now, None), now, "nothing to supersede");
        assert_eq!(
            local_entry_ts(now, Some(now - ms)),
            now,
            "an older entry leaves the clock alone"
        );
        assert_eq!(
            local_entry_ts(now, Some(now)),
            now + ms,
            "a same-ordinal tie resolves on the digest, so equal must be bumped"
        );
        assert_eq!(
            local_entry_ts(now, Some(now + TimeDelta::seconds(30))),
            now + TimeDelta::seconds(30) + ms,
            "a peer's clock 30s ahead must not pin the tag"
        );
    }

    /// A same-millisecond group spanning several listing pages resolves to its
    /// highest digest, whose entry sorts last.
    #[tokio::test]
    async fn a_group_wider_than_a_page_resolves_to_its_highest_digest() {
        let test_case = FSRegistryTestCase::new();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("wide-group").unwrap();
        let tag = Tag::try_new("latest").unwrap();
        let ts = Utc::now().trunc_subsecs(3);
        let digests: Vec<Digest> = (0..=2 * WINNER_PAGE)
            .map(|i| Digest::sha256_of_bytes(i.to_be_bytes()))
            .collect();
        for digest in &digests {
            let key = namespace.tag_entry_path(&tag, ts, TagEntryKind::Set, digest);
            store.object_store().put(&key, Bytes::new()).await.unwrap();
        }

        let resolved = store
            .read_link(&namespace, &LinkKind::Tag(tag))
            .await
            .unwrap();
        assert_eq!(Some(resolved.target), digests.into_iter().max());
    }

    /// Two processes pushing the same tag write disjoint entry keys, so neither
    /// write is lost and both resolve the same winner (equal timestamps
    /// tie-break on the higher digest).
    #[tokio::test]
    async fn concurrent_same_tag_pushes_from_two_processes_lose_nothing() {
        let dir = TempDir::new().unwrap();
        let store_for = || {
            let backend: Arc<dyn ObjectStore> =
                Arc::new(StorageFsBackend::new(dir.path(), Durability::Buffered));
            metadata_store_over(backend)
        };
        let a = store_for();
        let b = store_for();
        let namespace = Namespace::try_new("two-writers").unwrap();
        let tag = Tag::try_new("latest").unwrap();
        let link = LinkKind::Tag(tag.clone());
        let ts = Utc::now().trunc_subsecs(3);
        let digest_a = Digest::sha256_of_bytes(b"writer-a");
        let digest_b = Digest::sha256_of_bytes(b"writer-b");

        let (ra, rb) = join!(
            a.put_tag_entry(&namespace, &tag, &digest_a, Some(ts)),
            b.put_tag_entry(&namespace, &tag, &digest_b, Some(ts)),
        );
        ra.unwrap();
        rb.unwrap();

        let entries = a
            .object_store()
            .list(&namespace.tag_entry_dir(&tag), 10, None)
            .await
            .unwrap();
        assert_eq!(entries.items.len(), 2, "neither concurrent write is lost");

        let winner = max(digest_a.clone(), digest_b.clone());
        for store in [&a, &b] {
            let resolved = store.read_link(&namespace, &link).await.unwrap();
            assert_eq!(
                resolved.target, winner,
                "both processes must resolve the same deterministic winner"
            );
        }
    }

    /// Tag history needs a delete to name the digest the tag held, so the
    /// tombstone repeats the winner's target rather than standing alone.
    #[tokio::test]
    async fn a_tombstone_names_the_digest_the_tag_held() {
        let test_case = FSRegistryTestCase::new();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("tombstone-target").unwrap();
        let tag = Tag::try_new("v1").unwrap();
        let target = Digest::sha256_of_bytes(b"tombstoned-manifest");

        store
            .put_tag_entry(&namespace, &tag, &target, None)
            .await
            .unwrap();
        store
            .put_tag_tombstone(&namespace, &tag, None)
            .await
            .unwrap();

        let entries = store
            .object_store()
            .list(&namespace.tag_entry_dir(&tag), 10, None)
            .await
            .unwrap();
        let tombstone = entries
            .items
            .iter()
            .find(|name| name.contains(".del."))
            .expect("the delete must append a tombstone entry");
        let entry = tombstone
            .parse::<TagEntry>()
            .expect("the tombstone must parse as an entry");
        assert!(
            matches!(entry, TagEntry::Deletion { held, .. } if held == target),
            "the tombstone must name the digest the tag held"
        );
        assert!(
            matches!(
                store.read_link(&namespace, &LinkKind::Tag(tag)).await,
                Err(Error::NotFound)
            ),
            "the tombstone must win resolution over the entry it supersedes"
        );
    }

    /// An older angos wrote descriptor fields into the entry body. Resolution
    /// reads key names alone, so such an entry still resolves and its body is
    /// simply ignored.
    #[tokio::test]
    async fn an_entry_written_by_an_older_angos_still_resolves() {
        let test_case = FSRegistryTestCase::new();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("old-shape-entry").unwrap();
        let tag = Tag::try_new("v1").unwrap();
        let target = Digest::sha256_of_bytes(b"old-shape-manifest");
        let ts = Utc::now().trunc_subsecs(3);

        let key = namespace.tag_entry_path(&tag, ts, TagEntryKind::Set, &target);
        store
            .object_store()
            .put(
                &key,
                Bytes::from_static(
                    br#"{"media_type":"application/vnd.oci.image.manifest.v1+json","size":42}"#,
                ),
            )
            .await
            .unwrap();

        let resolved = store
            .read_link(&namespace, &LinkKind::Tag(tag))
            .await
            .unwrap();
        assert_eq!(resolved.target, target);
        assert_eq!(resolved.created_at, Some(ts));
    }

    /// A peer replica sharing the backend can stamp an entry ahead of this
    /// replica's clock. A local push must still move the tag: answering 201 for a
    /// write that lands as the loser tells the client something untrue.
    #[tokio::test]
    async fn a_local_push_outranks_an_entry_from_a_faster_peer() {
        let test_case = FSRegistryTestCase::new();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("skewed-peer").unwrap();
        let tag = Tag::try_new("latest").unwrap();
        let peer = Digest::sha256_of_bytes(b"what the faster peer pushed");
        let local = Digest::sha256_of_bytes(b"what this replica pushed");

        // The peer's clock runs a minute ahead, and its write replicates here
        // carrying its own author time.
        store
            .put_tag_entry(
                &namespace,
                &tag,
                &peer,
                Some(Utc::now().trunc_subsecs(3) + TimeDelta::seconds(60)),
            )
            .await
            .unwrap();

        // A local push, stamped by this replica's own clock.
        store
            .put_tag_entry(&namespace, &tag, &local, None)
            .await
            .unwrap();

        assert_eq!(
            store
                .read_link(&namespace, &LinkKind::Tag(tag.clone()))
                .await
                .unwrap()
                .target,
            local,
            "a local push must move the tag it reported as pushed"
        );

        // The same holds for the tombstone a local delete writes.
        drop_links(&store, &namespace, &[LinkKind::Tag(tag.clone())])
            .await
            .unwrap();

        let tags: Vec<String> = store
            .list_tags(&namespace, 10, None)
            .await
            .unwrap()
            .items
            .iter()
            .map(ToString::to_string)
            .collect();
        assert!(
            tags.is_empty(),
            "a local delete must remove the tag it reported as deleted, got {tags:?}"
        );
    }

    /// A tag page starts strictly after its cursor. The `!` suffix on a tag's
    /// entry directory is what keeps a name that is a prefix of another sorting
    /// first, so the page can be served off the entry listing itself, and the
    /// superseded entries beside a winner must not shift it.
    #[tokio::test]
    async fn tag_pages_start_after_their_cursor() {
        let test_case = FSRegistryTestCase::new();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("paged-tags").unwrap();

        // Seeded out of lexical order, each tag pushed twice so a superseded entry
        // sits beside its winner in the listing.
        let base = Utc::now().trunc_subsecs(3);
        for name in ["v2", "v10", "v1", "v1.1"] {
            let tag = Tag::try_new(name).unwrap();
            for revision in 0..2i64 {
                let digest = Digest::sha256_of_bytes(format!("{name}-{revision}").as_bytes());
                store
                    .put_tag_entry(
                        &namespace,
                        &tag,
                        &digest,
                        Some(base + TimeDelta::milliseconds(revision)),
                    )
                    .await
                    .unwrap();
            }
        }

        let page = store.list_tags(&namespace, 2, None).await.unwrap();
        let names: Vec<&str> = page.items.iter().map(AsRef::as_ref).collect();
        assert_eq!(
            names,
            ["v1", "v1.1"],
            "`v1!` sorts below `v1.1!`, so a prefix name pages first"
        );
        assert_eq!(page.next_token.as_deref(), Some("v1.1"));

        let page = store
            .list_tags(&namespace, 2, Some("v1.1".to_string()))
            .await
            .unwrap();
        let names: Vec<&str> = page.items.iter().map(AsRef::as_ref).collect();
        assert_eq!(names, ["v10", "v2"]);
        assert!(page.next_token.is_none(), "the last page ends the chain");

        // The cursor names a whole tag, not a prefix: `v1` must not swallow `v1.1`.
        let page = store
            .list_tags(&namespace, 10, Some("v1".to_string()))
            .await
            .unwrap();
        let names: Vec<&str> = page.items.iter().map(AsRef::as_ref).collect();
        assert_eq!(names, ["v1.1", "v10", "v2"]);
    }
}
