//! Pure key categorization for the maintenance walks (scrub, prune's sweeps).
//!
//! [`categorize`] maps a raw key onto the union of both stores' layouts, since
//! they may share one physical root, and performs no I/O. A key matching no
//! known shape is [`KeyCategory::Unknown`] and gets quarantined, so a shape a
//! newer angos version writes is recoverable rather than destroyed.

use std::str::FromStr;

use angos_oci::{Digest, Namespace, Tag, UploadSessionId};

use crate::jobs::store::JOBS_ROOT;
use crate::jobs::{JobState, Queue};
use crate::registry::keys::{
    ATIME_COMPACTED, BLOBS_ROOT, BlobId, CAT_ROOT, DATA_ROOT, DigestExt, GC_ROOT, LAYERS_ROOT,
    LAYOUT_KEY, LOST_AND_FOUND_PREFIX, NS_ROOT, OWN_ROOT, OwnEntry, REF_ROOT, REPOS_ROOT,
    ReclaimEntry, TAG_CLAIM, TagEntry, UP_ROOT, USE_ROOT, USES_KNOWN, UniqueId, UseEntry,
    parse_atime_entry, parse_data_key, parse_digest, parse_holder_key, parse_referrer_record,
    parse_revision_record, parse_sharded,
};
use crate::registry::metadata_store::LinkKind;

/// Everything a key in either store can be.
#[derive(Debug, PartialEq, Eq)]
pub enum KeyCategory {
    /// `v2/blobs/{alg}/{prefix}/{hash}/data` (blob store).
    BlobData { digest: Digest },
    /// `v2/layers/{alg}/{prefix}/{hash}/entries` or `/checkpoints` (metadata
    /// store): a layer's filesystem listing, derived from its blob.
    LayerListing,
    /// `v2/ref/{alg}/{prefix}/{hash}/{ns}!own` or `.../{ns}!r/{entry}`
    /// (metadata store); the namespace is raw, its validity being a validation
    /// concern.
    BlobRef {
        digest: Digest,
        namespace: String,
        link: LinkKind,
    },
    /// `v2/ns/{ns}!tag/{tag}!/{ord}.{kind}.{alg}.{hash}` (metadata store): one
    /// write-once tag event, or the `claim` an immutable tag's first push took.
    TagEntry { namespace: Namespace, tag: Tag },
    /// `v2/ns/{ns}!hist/{tag}!/{ord}.{kind}.{alg}.{hash}` (metadata store):
    /// one demoted tag-history entry, write-once and never validated.
    TagHistory,
    /// `v2/ns/{ns}!atime/tag/{tag}!/{ord}.{suffix}` (metadata store): one
    /// append-only tag access entry.
    TagAtimeEntry { namespace: Namespace, tag: Tag },
    /// `v2/ns/{ns}!atime/rev/{alg}/{hash}!/{ord}.{suffix}` (metadata store):
    /// one append-only revision access entry.
    RevisionAtimeEntry {
        namespace: Namespace,
        digest: Digest,
    },
    /// `v2/ns/{ns}!atime/tag/{tag}!compacted/{ord}.{suffix}` or
    /// `v2/ns/{ns}!atime/rev/{alg}/{hash}!compacted/{ord}.{suffix}` (metadata
    /// store): one chunk of compacted access entries, trimmed by its target's
    /// entry collection.
    AtimeChunk,
    /// `v2/ns/{ns}!rev/{alg}/{prefix}/{hash}` (metadata store): the immutable
    /// record of a stored manifest revision.
    RevisionRecord {
        namespace: Namespace,
        digest: Digest,
    },
    /// `v2/ns/{ns}!sub/{alg}/{prefix}/{hash}/{r-alg}.{r-hash}` (metadata
    /// store): one referrer record under its subject.
    ReferrerRecord {
        namespace: Namespace,
        subject: Digest,
        referrer: Digest,
    },
    /// `v2/cat/{ns}!` (metadata store): a namespace's catalog index key.
    CatalogIndex { namespace: Namespace },
    /// An upload-session artifact under `v2/repositories/{ns}/_uploads/{uuid}/`
    /// (blob store).
    UploadArtifact {
        namespace: String,
        artifact: UploadArtifact,
    },
    /// `v2/data/{xx}/{id}` (blob store): the bytes an upload wrote in place.
    PlacedData { id: BlobId },
    /// `v2/up/{id}/session` (blob store): the session writing them.
    UploadSession { id: BlobId },
    /// `v2/up/{id}/closed` (blob store): the upload is finished, as its session
    /// tells too.
    UploadClosed { id: BlobId },
    /// `v2/up/{id}/scratch/...` (blob store): what the storage backend stages
    /// for that session, under names of its own.
    UploadScratch { id: BlobId },
    /// `v2/own/{alg}/{prefix}/{hash}/{ns}!/{entry}` (metadata store): a grant,
    /// a mount being checked, or a collector marker.
    Own {
        digest: Digest,
        namespace: Namespace,
        entry: OwnEntry,
    },
    /// `v2/own/{alg}/{prefix}/{hash}/!/{nonce}.reclaim.{placement}` (metadata
    /// store): the collector is about to delete the bytes there.
    Reclaim { digest: Digest, entry: ReclaimEntry },
    /// `v2/use/{alg}/{prefix}/{hash}/{ns}!/{m-alg}.{m-hash}.{nonce}` (metadata
    /// store): a manifest of the namespace uses the blob.
    Use {
        digest: Digest,
        namespace: Namespace,
        entry: UseEntry,
    },
    /// `v2/ns/{ns}!uses` (metadata store): every manifest of the namespace has
    /// its reference or use keys.
    UsesKnown { namespace: Namespace },
    /// `v2/layout` (metadata store): the store keeps blobs in place, in the
    /// shapes from [`Self::PlacedData`] on.
    Layout,
    /// A pending or dead-lettered job envelope (metadata store).
    JobRecord { state: JobState },
    /// A `lock_key` dedup index entry (metadata store).
    JobIndex { queue: Queue },
    /// A worker's leased claim key under `_jobs/claims/` (metadata store).
    JobClaim,
    /// A collector run marker under `v2/gc/` (metadata store), the one key a
    /// writer and the collector must both observe. The walk never touches it;
    /// a crashed run's marker expires by its own TTL.
    GcMarker,
    /// Already quarantined; never re-processed.
    LostAndFound,
    /// A leaked startup CAS-probe object at the store root.
    Probe,
    /// Matches no known angos layout.
    Unknown,
}

/// The per-file artifacts of one upload session.
#[derive(Debug, PartialEq, Eq)]
pub enum UploadArtifact {
    /// `data`: the assembled upload bytes.
    Data,
    /// `session.json`: the session's single durable record.
    SessionJson,
    /// `staged/{offset}`: an S3 multipart sub-part remainder.
    Staged,
    /// `chunk/{offset}`: the claim of the chunk written at that offset, or
    /// `takeover/{offset}.{n}`: that of the `n`th one to take the place of one
    /// that failed or died.
    ChunkClaim,
}

/// Prefix of the startup CAS-probe objects at the store root.
const PROBE_KEY_PREFIX: &str = "_angos_probe_";

/// The only reserved segment left after the namespace in a repository key.
/// Valid namespace components never start with `_`, so it unambiguously ends
/// the namespace. The retired link-file subtrees (`_manifests`, `_layers`,
/// `_config`, `_blobs`) are no layout this version knows, so they quarantine
/// like any other unrecognized key.
const UPLOADS_MARKER: &str = "_uploads";

/// Categorize a raw store key against the union of both stores' layouts.
pub fn categorize(key: &str) -> KeyCategory {
    // A degenerate segment can never come from an angos writer and could
    // escape a directory boundary if echoed into a path; refuse the shape.
    if key.is_empty()
        || key
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return KeyCategory::Unknown;
    }

    if strip_prefix_dir(key, LOST_AND_FOUND_PREFIX).is_some() {
        return KeyCategory::LostAndFound;
    }
    if !key.contains('/') && key.starts_with(PROBE_KEY_PREFIX) {
        return KeyCategory::Probe;
    }
    if key == LAYOUT_KEY {
        return KeyCategory::Layout;
    }
    if let Some(rest) = strip_prefix_dir(key, GC_ROOT) {
        return if rest.contains('/') {
            KeyCategory::Unknown
        } else {
            KeyCategory::GcMarker
        };
    }
    if let Some(rest) = strip_prefix_dir(key, JOBS_ROOT) {
        return categorize_job(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, BLOBS_ROOT) {
        return categorize_blob(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, LAYERS_ROOT) {
        return categorize_layer(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, REF_ROOT) {
        return categorize_ref(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, NS_ROOT) {
        return categorize_ns(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, CAT_ROOT) {
        return match rest.strip_suffix('!') {
            Some(name) => Namespace::try_new(name).map_or(KeyCategory::Unknown, |namespace| {
                KeyCategory::CatalogIndex { namespace }
            }),
            None => KeyCategory::Unknown,
        };
    }
    if let Some(rest) = strip_prefix_dir(key, REPOS_ROOT) {
        return categorize_repository(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, DATA_ROOT) {
        return parse_data_key(rest)
            .map_or(KeyCategory::Unknown, |id| KeyCategory::PlacedData { id });
    }
    if let Some(rest) = strip_prefix_dir(key, UP_ROOT) {
        return categorize_placed_upload(rest);
    }
    if let Some(rest) = strip_prefix_dir(key, OWN_ROOT) {
        if let Some((digest, entry)) = parse_reclaim(rest) {
            return KeyCategory::Reclaim { digest, entry };
        }
        return match parse_holder(rest) {
            Some((digest, namespace, entry)) => KeyCategory::Own {
                digest,
                namespace,
                entry,
            },
            None => KeyCategory::Unknown,
        };
    }
    if let Some(rest) = strip_prefix_dir(key, USE_ROOT) {
        return match parse_holder(rest) {
            Some((digest, namespace, entry)) => KeyCategory::Use {
                digest,
                namespace,
                entry,
            },
            None => KeyCategory::Unknown,
        };
    }

    KeyCategory::Unknown
}

/// `{alg}/{prefix}/{hash}/{ns}!/{entry}`, the shape of the grants and the uses.
fn parse_holder<T: FromStr>(rest: &str) -> Option<(Digest, Namespace, T)> {
    let mut segments = rest.splitn(4, '/');
    let digest = parse_sharded(segments.next()?, segments.next()?, segments.next()?)?;
    let (namespace, entry) = parse_holder_key(segments.next()?)?;
    Some((digest, namespace, entry))
}

/// `{alg}/{prefix}/{hash}/!/{entry}`.
fn parse_reclaim(rest: &str) -> Option<(Digest, ReclaimEntry)> {
    let (digest, entry) = rest.split_once("/!/")?;
    Some((parse_revision_record(digest)?, entry.parse().ok()?))
}

/// `{id}/session`, `{id}/closed` or `{id}/scratch/...`.
fn categorize_placed_upload(rest: &str) -> KeyCategory {
    let Some((id, name)) = rest.split_once('/') else {
        return KeyCategory::Unknown;
    };
    let Ok(id) = id.parse::<UniqueId>().map(BlobId::from) else {
        return KeyCategory::Unknown;
    };
    if name == "session" {
        KeyCategory::UploadSession { id }
    } else if name == "closed" {
        KeyCategory::UploadClosed { id }
    } else if strip_prefix_dir(name, "scratch").is_some() {
        KeyCategory::UploadScratch { id }
    } else {
        KeyCategory::Unknown
    }
}

/// The remainder of `key` below the directory `prefix`, matching on segment
/// boundaries only (`v2/blobsx` is not under `v2/blobs`).
fn strip_prefix_dir<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = key.strip_prefix(prefix)?;
    rest.strip_prefix('/')
}

/// `{alg}/{prefix}/{hash}/data`.
fn categorize_blob(rest: &str) -> KeyCategory {
    let segments: Vec<&str> = rest.split('/').collect();
    let [algorithm, prefix, hash, tail @ ..] = segments.as_slice() else {
        return KeyCategory::Unknown;
    };
    let Some(digest) = parse_sharded(algorithm, prefix, hash) else {
        return KeyCategory::Unknown;
    };

    match *tail {
        ["data"] => KeyCategory::BlobData { digest },
        _ => KeyCategory::Unknown,
    }
}

/// `{alg}/{prefix}/{hash}/entries` or `{alg}/{prefix}/{hash}/checkpoints`.
fn categorize_layer(rest: &str) -> KeyCategory {
    let segments: Vec<&str> = rest.split('/').collect();
    let [algorithm, prefix, hash, tail @ ..] = segments.as_slice() else {
        return KeyCategory::Unknown;
    };
    if parse_sharded(algorithm, prefix, hash).is_none() {
        return KeyCategory::Unknown;
    }

    // Chunks are `entries.<n>` and `checkpoints.<n>`; the whole `entries` and
    // `checkpoints` objects an older version wrote are retired layouts.
    let chunk = |name: &str| {
        name.split_once('.').is_some_and(|(kind, n)| {
            matches!(kind, "entries" | "checkpoints") && n.parse::<usize>().is_ok()
        })
    };
    match *tail {
        ["listing" | "listing.json.gz"] => KeyCategory::LayerListing,
        [name] if chunk(name) => KeyCategory::LayerListing,
        _ => KeyCategory::Unknown,
    }
}

/// `{alg}/{prefix}/{hash}/{ns}!own` or `{alg}/{prefix}/{hash}/{ns}!r/{entry}`.
fn categorize_ref(rest: &str) -> KeyCategory {
    let mut segments = rest.splitn(4, '/');
    let (Some(algorithm), Some(prefix), Some(hash), Some(tail)) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return KeyCategory::Unknown;
    };
    let Some(digest) = parse_sharded(algorithm, prefix, hash) else {
        return KeyCategory::Unknown;
    };
    match digest.parse_blob_ref(tail) {
        Some((namespace, link)) => KeyCategory::BlobRef {
            digest,
            namespace,
            link,
        },
        None => KeyCategory::Unknown,
    }
}

/// `{ns}!tag/{tag}!/{ord}.{kind}.{alg}.{hash}` or `{ns}!atime/tag/{tag}`.
/// Grammars are checked here, so a shape no angos writer can produce is
/// quarantined rather than trusted.
fn categorize_ns(rest: &str) -> KeyCategory {
    let Some((namespace, marker)) = rest.split_once('!') else {
        return KeyCategory::Unknown;
    };
    let Ok(namespace) = Namespace::try_new(namespace) else {
        return KeyCategory::Unknown;
    };
    if marker == USES_KNOWN {
        return KeyCategory::UsesKnown { namespace };
    }
    if let Some((kind @ ("tag" | "hist"), entries)) = marker.split_once('/') {
        let Some((tag, entry)) = entries.split_once("!/") else {
            return KeyCategory::Unknown;
        };
        let claim = kind == "tag" && entry == TAG_CLAIM;
        let Ok(tag) = Tag::try_new(tag) else {
            return KeyCategory::Unknown;
        };
        if !claim && entry.parse::<TagEntry>().is_err() {
            return KeyCategory::Unknown;
        }
        return if kind == "tag" {
            KeyCategory::TagEntry { namespace, tag }
        } else {
            KeyCategory::TagHistory
        };
    }
    if let Some(rest) = marker.strip_prefix("atime/") {
        return categorize_atime(namespace, rest);
    }
    if let Some(rest) = marker.strip_prefix("rev/") {
        let Some(digest) = parse_revision_record(rest) else {
            return KeyCategory::Unknown;
        };
        return KeyCategory::RevisionRecord { namespace, digest };
    }
    if let Some(rest) = marker.strip_prefix("sub/") {
        let Some((subject, referrer)) = parse_referrer_record(rest) else {
            return KeyCategory::Unknown;
        };
        return KeyCategory::ReferrerRecord {
            namespace,
            subject,
            referrer,
        };
    }
    KeyCategory::Unknown
}

/// `tag/{tag}!/{ord}.{suffix}` or `rev/{alg}/{hash}!/{ord}.{suffix}`: one
/// append-only access entry. `tag/{tag}!compacted/{ord}.{suffix}` or
/// `rev/{alg}/{hash}!compacted/{ord}.{suffix}`: one compacted chunk.
fn categorize_atime(namespace: Namespace, rest: &str) -> KeyCategory {
    if let Some((target, chunk)) = rest.split_once(&format!("!{ATIME_COMPACTED}/")) {
        let target_valid = match target.split_once('/') {
            Some(("tag", tag)) => Tag::try_new(tag).is_ok(),
            Some(("rev", digest)) => digest
                .split_once('/')
                .is_some_and(|(algorithm, hash)| parse_digest(algorithm, hash).is_some()),
            _ => false,
        };
        return if target_valid && parse_atime_entry(chunk).is_some() {
            KeyCategory::AtimeChunk
        } else {
            KeyCategory::Unknown
        };
    }
    if let Some(tag_rest) = rest.strip_prefix("tag/") {
        if let Some((tag, entry)) = tag_rest.split_once("!/")
            && let Ok(tag) = Tag::try_new(tag)
            && parse_atime_entry(entry).is_some()
        {
            return KeyCategory::TagAtimeEntry { namespace, tag };
        }
        return KeyCategory::Unknown;
    }
    if let Some(rev_rest) = rest.strip_prefix("rev/")
        && let Some((target, entry)) = rev_rest.split_once("!/")
    {
        let mut parts = target.splitn(2, '/');
        if let (Some(algorithm), Some(hash)) = (parts.next(), parts.next())
            && let Some(digest) = parse_digest(algorithm, hash)
            && parse_atime_entry(entry).is_some()
        {
            return KeyCategory::RevisionAtimeEntry { namespace, digest };
        }
    }
    KeyCategory::Unknown
}

/// `pending/{queue}/{stem}.json`, `failed/{queue}/{stem}.json`,
/// `index/{queue}/{hash}.json`, or `claims/{hash}.json`.
fn categorize_job(rest: &str) -> KeyCategory {
    // Claim keys are worker leases the walk never touches; a lapsed one is
    // taken over by the next claimant.
    if let Some(file) = rest.strip_prefix("claims/")
        && !file.contains('/')
    {
        return KeyCategory::JobClaim;
    }
    let segments: Vec<&str> = rest.split('/').collect();
    let [partition, queue, file] = segments.as_slice() else {
        return KeyCategory::Unknown;
    };
    // An unknown queue name may belong to a newer angos; quarantine, never
    // delete.
    let Ok(queue) = Queue::from_str(queue) else {
        return KeyCategory::Unknown;
    };
    if file.strip_suffix(".json").is_none() {
        return KeyCategory::Unknown;
    }

    match *partition {
        "pending" => KeyCategory::JobRecord {
            state: JobState::Pending,
        },
        "failed" => KeyCategory::JobRecord {
            state: JobState::Failed,
        },
        "index" => KeyCategory::JobIndex { queue },
        _ => KeyCategory::Unknown,
    }
}

/// `{ns...}/_uploads/{...}`, where `{ns...}` is one or more namespace
/// segments.
fn categorize_repository(rest: &str) -> KeyCategory {
    let segments: Vec<&str> = rest.split('/').collect();
    let Some(marker_at) = segments
        .iter()
        .position(|segment| *segment == UPLOADS_MARKER)
    else {
        return KeyCategory::Unknown;
    };
    if marker_at == 0 {
        // No namespace before the marker; not addressable by any angos API.
        return KeyCategory::Unknown;
    }
    categorize_upload(segments[..marker_at].join("/"), &segments[marker_at + 1..])
}

/// `{uuid}/data`, `{uuid}/session.json`, `{uuid}/staged/{offset}`,
/// `{uuid}/chunk/{offset}`, or `{uuid}/takeover/{offset}.{n}`.
fn categorize_upload(namespace: String, tail: &[&str]) -> KeyCategory {
    let (session_id, artifact) = match tail {
        [session_id, "data"] => (session_id, UploadArtifact::Data),
        [session_id, "session.json"] => (session_id, UploadArtifact::SessionJson),
        [session_id, "staged", offset] if offset.parse::<u64>().is_ok() => {
            (session_id, UploadArtifact::Staged)
        }
        [session_id, "chunk", offset] if offset.parse::<u64>().is_ok() => {
            (session_id, UploadArtifact::ChunkClaim)
        }
        [session_id, "takeover", claim]
            if claim.split_once('.').is_some_and(|(offset, number)| {
                offset.parse::<u64>().is_ok() && number.parse::<u64>().is_ok()
            }) =>
        {
            (session_id, UploadArtifact::ChunkClaim)
        }
        _ => return KeyCategory::Unknown,
    };
    // A directory angos never opened belongs in the unknown-key quarantine,
    // not in a session the upload passes can address.
    if UploadSessionId::from_str(session_id).is_err() {
        return KeyCategory::Unknown;
    }
    KeyCategory::UploadArtifact {
        namespace,
        artifact,
    }
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;

    use angos_oci::{Algorithm, Namespace, Tag};

    use super::*;
    use crate::jobs::store::{LockKey, job_failed_path, job_lock_key_index_path, job_pending_path};
    use crate::registry::keys::{GrantId, NamespaceExt, Placement, TagEntryKind};
    use crate::registry::metadata_store::LinkKind;

    const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn digest_a() -> Digest {
        Digest::sha256(HASH_A).unwrap()
    }

    fn digest_b() -> Digest {
        Digest::sha256(HASH_B).unwrap()
    }

    fn namespace() -> Namespace {
        Namespace::try_new("org/app").unwrap()
    }

    #[test]
    fn blob_data_path_round_trips() {
        assert_eq!(
            categorize(&digest_a().blob_path()),
            KeyCategory::BlobData { digest: digest_a() }
        );
    }

    /// Catalog reads these keys through the same parsers, so a shard that
    /// does not open the hash is no record there either.
    #[test]
    fn record_paths_round_trip_and_need_a_matching_shard() {
        assert_eq!(
            categorize(&namespace().revision_record_path(&digest_a())),
            KeyCategory::RevisionRecord {
                namespace: namespace(),
                digest: digest_a(),
            }
        );
        assert_eq!(
            categorize(&namespace().referrer_record_path(&digest_a(), &digest_b())),
            KeyCategory::ReferrerRecord {
                namespace: namespace(),
                subject: digest_a(),
                referrer: digest_b(),
            }
        );
        for key in [
            format!("v2/ns/org/app!rev/sha256/bb/{HASH_A}"),
            format!("v2/ns/org/app!sub/sha256/bb/{HASH_A}/sha256.{HASH_B}"),
            format!("v2/ns/org/app!sub/sha256/aa/{HASH_A}/sha256/{HASH_B}"),
        ] {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    /// Every key of the in-place layout reads back as what wrote it, or a
    /// scrub of this version would quarantine it.
    #[test]
    fn in_place_layout_paths_round_trip() {
        let id = UniqueId::generate();
        let blob = BlobId::from(id);
        let namespace = namespace();
        assert_eq!(
            categorize(&Placement::Id(blob).path(&digest_a())),
            KeyCategory::PlacedData { id: blob }
        );
        assert_eq!(
            categorize(&format!("v2/up/{id}/session")),
            KeyCategory::UploadSession { id: blob }
        );
        assert_eq!(
            categorize(&blob.closed_path()),
            KeyCategory::UploadClosed { id: blob }
        );
        for scratch in ["chunk.7", "tail.7", "deeper/still"] {
            assert_eq!(
                categorize(&format!("v2/up/{id}/scratch/{scratch}")),
                KeyCategory::UploadScratch { id: blob }
            );
        }
        assert_eq!(categorize("v2/layout"), KeyCategory::Layout);

        for entry in [
            OwnEntry::Grant {
                id,
                placement: Placement::Id(blob),
                size: 0,
            },
            OwnEntry::Pending {
                id,
                placement: Placement::Digest,
                size: u64::MAX,
            },
            OwnEntry::Condemned {
                id: GrantId::Unique(id),
                nonce: UniqueId::generate(),
            },
            OwnEntry::Condemned {
                id: GrantId::Legacy,
                nonce: id,
            },
            OwnEntry::Closing(GrantId::Legacy),
        ] {
            assert_eq!(
                categorize(&format!(
                    "{}/{entry}",
                    digest_a().own_namespace_dir(&namespace)
                )),
                KeyCategory::Own {
                    digest: digest_a(),
                    namespace: namespace.clone(),
                    entry,
                },
            );
        }

        for placement in [Placement::Digest, Placement::Id(blob)] {
            let entry = ReclaimEntry {
                nonce: id,
                placement,
            };
            assert_eq!(
                categorize(&format!("{}/{entry}", digest_a().reclaim_dir())),
                KeyCategory::Reclaim {
                    digest: digest_a(),
                    entry,
                },
            );
        }
        assert_eq!(
            categorize(&namespace.uses_known_path()),
            KeyCategory::UsesKnown {
                namespace: namespace.clone()
            }
        );

        for manifest in [
            digest_b(),
            Digest::from_bytes(Algorithm::Sha512, b"manifest"),
        ] {
            let entry = UseEntry {
                manifest,
                nonce: id,
            };
            assert_eq!(
                categorize(&format!(
                    "{}/{entry}",
                    digest_a().use_namespace_dir(&namespace)
                )),
                KeyCategory::Use {
                    digest: digest_a(),
                    namespace: namespace.clone(),
                    entry,
                },
            );
        }
    }

    #[test]
    fn adversarial_in_place_layout_keys_are_unknown() {
        let id = UniqueId::generate().to_string();
        let shard = &id[30..];
        let upper = id.to_uppercase();
        let own = format!("v2/own/sha256/aa/{HASH_A}/org/app!");
        let used = format!("v2/use/sha256/aa/{HASH_A}/org/app!");
        let v4 = "067e61623b6f4ae2a1712470b63dff00";
        let unknown = [
            // The shard is the id's last two digits, and nothing nests below.
            format!("v2/data/{}/{id}", &id[..2]),
            format!("v2/data/{}/{id}", &id[31..]),
            format!("v2/data/{id}"),
            format!("v2/data/{shard}/{id}/data"),
            format!("v2/data/00/{v4}"),
            format!("v2/up/{id}"),
            format!("v2/up/{v4}/session"),
            format!("v2/up/{id}/chunk.7"),
            format!("v2/up/{id}/scratch"),
            format!("v2/up/{id}/closed/7"),
            "v2/up/session".to_string(),
            "v2/layout/x".to_string(),
            "v2/layouts".to_string(),
            // Another spelling of an id or a size would be another key.
            format!("{own}/{upper}.closing"),
            format!("{own}/{id}.grant.{id}.07"),
            format!("{own}/{id}.grant.{id}.+7"),
            format!("{own}/{id}.grant.{id}"),
            format!("{own}/{id}.grant.elsewhere.7"),
            format!("{own}/{id}.grant.{id}.7.x"),
            format!("{own}/{id}.closing.x"),
            // The nonce tells since when.
            format!("{own}/{id}.condemned"),
            format!("{own}/{id}.condemned.{v4}"),
            format!("{own}/{id}.condemned.{upper}"),
            // Deleting bytes is no namespace's business.
            format!("{own}/{id}.reclaim.digest"),
            format!("v2/own/sha256/aa/{HASH_A}/!/{id}.closing"),
            format!("v2/own/sha256/aa/{HASH_A}/!/{id}.reclaim"),
            format!("v2/own/sha256/aa/{HASH_A}/!/{id}.reclaim.elsewhere"),
            format!("v2/own/sha256/aa/{HASH_A}/!/{v4}.reclaim.digest"),
            "v2/ns/org/app!uses/x".to_string(),
            // Only the markers of a pre-1.15 grant are written here.
            format!("{own}/legacy.grant.digest.7"),
            format!("{own}/legacy.pending.digest.7"),
            format!("{own}/{id}.open"),
            format!("{own}/{id}"),
            format!("v2/own/sha256/bb/{HASH_A}/org/app!/{id}.closing"),
            format!("v2/own/sha256/aa/{HASH_A}/BAD!/{id}.closing"),
            format!("v2/own/sha256/aa/{HASH_A}/{id}.closing"),
            format!("{used}/sha256.{HASH_B}"),
            format!("{used}/sha256.{HASH_B}.{v4}"),
            format!("{used}/{HASH_B}.{id}"),
        ];
        for key in unknown {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    #[test]
    fn blob_ref_paths_round_trip() {
        let links = [
            LinkKind::Blob(digest_a()),
            LinkKind::Digest(digest_a()),
            LinkKind::Tag(Tag::try_new("v1.0").unwrap()),
            LinkKind::Referrer {
                subject: digest_b(),
                referrer: digest_a(),
            },
            LinkKind::ReferencedBy(digest_b()),
        ];
        for link in links {
            assert_eq!(
                categorize(&digest_a().blob_ref_path(&namespace(), &link)),
                KeyCategory::BlobRef {
                    digest: digest_a(),
                    namespace: "org/app".to_string(),
                    link: link.clone(),
                },
                "reference key for {link:?} must round-trip"
            );
        }
        assert_eq!(
            categorize(&digest_a().blob_ref_own_path(&namespace())),
            KeyCategory::BlobRef {
                digest: digest_a(),
                namespace: "org/app".to_string(),
                link: LinkKind::Blob(digest_a()),
            }
        );
    }

    /// The per-role reference keys an older angos wrote no longer parse, so
    /// scrub sees them as unknown and quarantines them rather than judging
    /// them as references.
    #[test]
    fn a_per_role_reference_key_of_an_older_angos_is_unknown() {
        let dir = digest_a().blob_ref_namespace_dir(&namespace());
        for tail in [
            "layer".to_string(),
            "config".to_string(),
            format!("idx.{}.{}", digest_b().algorithm(), digest_b().hash()),
        ] {
            assert_eq!(
                categorize(&format!("{dir}/{tail}")),
                KeyCategory::Unknown,
                "the legacy '{tail}' key must be quarantined"
            );
        }
    }

    #[test]
    fn tag_entry_and_atime_paths_round_trip() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1.0").unwrap();
        // The epoch stamp, whose ordinal is the highest one a writer produces.
        let key = ns.tag_entry_path(&tag, DateTime::UNIX_EPOCH, TagEntryKind::Set, &digest_a());
        assert_eq!(
            categorize(&key),
            KeyCategory::TagEntry {
                namespace: namespace(),
                tag: Tag::try_new("v1.0").unwrap(),
            }
        );
        // An immutable tag's claim belongs to its tag, not to the quarantine.
        assert_eq!(
            categorize(&ns.tag_claim_path(&tag)),
            KeyCategory::TagEntry {
                namespace: namespace(),
                tag: Tag::try_new("v1.0").unwrap(),
            }
        );
    }

    #[test]
    fn atime_entry_paths_round_trip() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1.0").unwrap();
        let at = DateTime::UNIX_EPOCH;
        let key = ns
            .atime_entry_path(&LinkKind::Tag(tag.clone()), at, "alice")
            .unwrap();
        let name = key.rsplit_once('/').unwrap().1.to_string();
        assert_eq!(
            categorize(&key),
            KeyCategory::TagAtimeEntry {
                namespace: namespace(),
                tag: Tag::try_new("v1.0").unwrap(),
            }
        );
        assert_eq!(
            categorize(
                &ns.atime_entry_path(&LinkKind::Digest(digest_a()), at, "alice")
                    .unwrap()
            ),
            KeyCategory::RevisionAtimeEntry {
                namespace: namespace(),
                digest: digest_a(),
            }
        );
        for link in [LinkKind::Tag(tag.clone()), LinkKind::Digest(digest_a())] {
            let chunk = format!("{}/{name}", ns.atime_compacted_dir(&link).unwrap());
            assert_eq!(categorize(&chunk), KeyCategory::AtimeChunk, "key {chunk:?}");
        }
        // The retired single keys are no shape this version knows.
        let unknown = [
            format!("v2/ns/org/app!atime/rev/sha256/{HASH_A}"),
            "v2/ns/org/app!atime/tag/v1.0".to_string(),
            format!("v2/ns/org/app!atime/tag/-bad!/{name}"),
            "v2/ns/org/app!atime/tag/v1.0!/junk".to_string(),
            format!("v2/ns/org/app!atime/rev/sha3/{HASH_A}!/{name}"),
            format!("v2/ns/org/app!atime/rev/sha256/{HASH_A}!/junk.entry"),
            format!("v2/ns/org/app!atime/tag/-bad!compacted/{name}"),
            "v2/ns/org/app!atime/tag/v1!compacted/junk".to_string(),
            format!("v2/ns/org/app!atime/rev/sha3/{HASH_A}!compacted/{name}"),
        ];
        for key in unknown {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    #[test]
    fn tag_hist_paths_round_trip() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1.0").unwrap();
        let entry_key =
            ns.tag_entry_path(&tag, DateTime::UNIX_EPOCH, TagEntryKind::Set, &digest_a());
        let file = entry_key.rsplit_once('/').unwrap().1;
        assert_eq!(
            categorize(&ns.tag_hist_path(&tag, file)),
            KeyCategory::TagHistory
        );
        assert_eq!(categorize("v2/ns/org/app!hist/v1.0"), KeyCategory::Unknown);
    }

    #[test]
    fn adversarial_tag_keys_are_unknown() {
        let unknown = [
            "v2/ns/org/app".to_string(),
            "v2/ns/org/app!tag/v1.0".to_string(),
            format!("v2/ns/org/app!tag/-bad!/{:016x}.set.sha256.{HASH_A}", 1),
            format!("v2/ns/org/app!tag/v1!/{:016x}.mov.sha256.{HASH_A}", 1),
            format!("v2/ns/BAD!tag/v1!/{:016x}.set.sha256.{HASH_A}", 1),
            "v2/ns/org/app!atime/tag/-bad".to_string(),
            "v2/ns/org/app!other/x".to_string(),
        ];
        for key in unknown {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    #[test]
    fn adversarial_blob_ref_keys_are_unknown() {
        let unknown = [
            format!("v2/ref/sha256/aa/{HASH_A}/ns!r/unknown"),
            format!("v2/ref/sha256/bb/{HASH_A}/ns!own"),
            format!("v2/ref/sha256/aa/{HASH_A}/ns"),
            format!("v2/ref/sha3/aa/{HASH_A}/ns!own"),
            "v2/ref/sha256/aa".to_string(),
        ];
        for key in unknown {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    /// The retired link-file subtrees are no layout this version knows, so they
    /// quarantine like any other unrecognized key rather than being deleted.
    #[test]
    fn retired_link_subtrees_are_unknown_keys() {
        let ns = namespace();
        for key in [
            format!("v2/repositories/{ns}/_manifests/tags/v1.0/current/link"),
            format!("v2/repositories/{ns}/_manifests/revisions/sha256/{HASH_A}/link"),
            format!(
                "v2/repositories/{ns}/_manifests/referrers/sha256/{HASH_A}/sha256/{HASH_B}/link"
            ),
            format!("v2/repositories/{ns}/_manifests/index/sha256/{HASH_A}/sha256/{HASH_B}/link"),
            format!("v2/repositories/{ns}/_blobs/sha256/{HASH_A}/link"),
            format!("v2/repositories/{ns}/_layers/sha256/{HASH_A}/link"),
            format!("v2/repositories/{ns}/_config/sha256/{HASH_A}/link"),
        ] {
            assert_eq!(categorize(&key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    const SESSION: &str = "067e6162-3b6f-4ae2-a171-2470b63dff00";

    #[test]
    fn upload_artifacts_round_trip() {
        let ns = namespace();
        let cases = [
            (
                ns.upload_path(&UploadSessionId::from_str(SESSION).unwrap()),
                UploadArtifact::Data,
            ),
            (
                ns.upload_session_path(&UploadSessionId::from_str(SESSION).unwrap()),
                UploadArtifact::SessionJson,
            ),
            (
                format!("v2/repositories/org/app/_uploads/{SESSION}/staged/7"),
                UploadArtifact::Staged,
            ),
            (
                format!("v2/repositories/org/app/_uploads/{SESSION}/chunk/7"),
                UploadArtifact::ChunkClaim,
            ),
            (
                format!("v2/repositories/org/app/_uploads/{SESSION}/takeover/7.1"),
                UploadArtifact::ChunkClaim,
            ),
        ];
        for (key, expected) in cases {
            assert_eq!(
                categorize(&key),
                KeyCategory::UploadArtifact {
                    namespace: "org/app".to_string(),
                    artifact: expected,
                },
                "upload artifact {key} must round-trip"
            );
        }
    }

    /// A directory angos never opened is not an upload session: it must reach
    /// the unknown-key quarantine instead of being reported as one.
    #[test]
    fn an_upload_directory_that_is_not_a_session_is_unknown() {
        for name in ["uuid-1", "", "..", "not-a-uuid", "067e6162"] {
            let key = format!("v2/repositories/org/app/_uploads/{name}/data");
            assert_eq!(
                categorize(&key),
                KeyCategory::Unknown,
                "'{name}' must not categorize as an upload session"
            );
        }
    }

    #[test]
    fn job_paths_round_trip() {
        assert_eq!(
            categorize(&job_pending_path("replication", "0000-id")),
            KeyCategory::JobRecord {
                state: JobState::Pending,
            }
        );
        assert_eq!(
            categorize(&job_failed_path("cache", "0000-id")),
            KeyCategory::JobRecord {
                state: JobState::Failed,
            }
        );
        assert_eq!(
            categorize(&job_lock_key_index_path(
                "cache",
                &LockKey::try_new("a/b:c").expect("lock key")
            )),
            KeyCategory::JobIndex {
                queue: Queue::Cache,
            }
        );
    }

    #[test]
    fn retired_engine_keys_are_unknown_and_reserved_prefixes_are_recognized() {
        assert_eq!(categorize(".tx-log/0000-uuid.json"), KeyCategory::Unknown);
        assert_eq!(categorize(".tx-bodies/uuid/0"), KeyCategory::Unknown);
        assert_eq!(categorize(".tx-locks/aa/some-key"), KeyCategory::Unknown);
        assert_eq!(
            categorize("_lost_and_found/foo/bar"),
            KeyCategory::LostAndFound
        );
        assert_eq!(categorize("_angos_probe_1234"), KeyCategory::Probe);
    }

    #[test]
    fn adversarial_keys_are_unknown() {
        let unknown = [
            // Root garbage and near-miss string prefixes.
            "garbage",
            "v2/blobsx/sha256/aa/file",
            "v2/blobs",
            "v2/repositories",
            // Blob shard-prefix / hash mismatches and truncations.
            &format!("v2/blobs/sha256/bb/{HASH_A}/data"),
            "v2/blobs/sha256/aa/aaaa/data",
            &format!("v2/blobs/sha3/aa/{HASH_A}/data"),
            &format!("v2/blobs/sha256/aa/{HASH_A}/other"),
            &format!("v2/blobs/sha256/aa/{HASH_A}/refs/ns"),
            // Repository keys with no namespace, no marker, or a stray tail.
            "v2/repositories/_manifests/tags/x/current/link",
            "v2/repositories/ns/unmarked/file",
            &format!("v2/repositories/ns/_manifests/revisions/sha256/{HASH_A}/extra"),
            "v2/repositories/ns/_manifests/tags/a/b/current/link",
            "v2/repositories/ns/_uploads/uuid/hashstates/not-a-number",
            "v2/repositories/ns/_uploads/uuid/junkfile",
            // Jobs with an unknown queue or partition, or a non-JSON file.
            "_jobs/pending/futurequeue/0000-id.json",
            "_jobs/leases/replication/0000-id.json",
            "_jobs/pending/replication/0000-id",
            // Probe-like keys below the root.
            "sub/_angos_probe_1234",
            // Degenerate segments.
            "v2//blobs/x",
            "v2/repositories/../escape",
            "",
        ];
        for key in unknown {
            assert_eq!(categorize(key), KeyCategory::Unknown, "key {key:?}");
        }
    }

    #[test]
    fn layer_listings_are_recognized_and_other_layer_keys_are_not() {
        let digest = Digest::sha256_of_bytes(b"layer");
        for key in [
            digest.layer_listing_path(),
            digest.layer_listing_body_path(),
            digest.layer_entries_chunk_path(0),
            digest.layer_checkpoints_path(0),
            digest.layer_checkpoints_path(12),
        ] {
            assert_eq!(categorize(&key), KeyCategory::LayerListing);
        }
        // The whole entries and checkpoints objects are retired, left for quarantine.
        for name in [
            "other",
            "entries",
            "checkpoints",
            "checkpoints.x",
            "other.1",
        ] {
            assert_eq!(
                categorize(&format!("{}/{name}", digest.layer_dir())),
                KeyCategory::Unknown
            );
        }
        assert_eq!(
            categorize("v2/layers/sha256/ab/short/entries"),
            KeyCategory::Unknown
        );
    }

    #[test]
    fn gc_markers_are_recognized_and_nested_gc_keys_are_not() {
        assert!(matches!(
            categorize("v2/gc/0f7a2f2e-run"),
            KeyCategory::GcMarker
        ));
        assert!(matches!(
            categorize("v2/gc/nested/key"),
            KeyCategory::Unknown
        ));
    }
}
