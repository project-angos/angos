//! Current-shape storage keys: the store roots, and every other key hung off
//! the type that owns it.
//!
//! `Digest` and `Namespace` belong to `angos-oci` and cannot take inherent
//! impls here, so their keys arrive as extension traits.

use std::fmt::{self, Display, Formatter};
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::{NoContext, Timestamp, Uuid};

use angos_oci::{Algorithm, Digest, Namespace, Tag, UploadSessionId};

use crate::registry::metadata_store::LinkKind;

/// The reference-key tail after `<ns>!`. Digest-bearing kinds omit the blob's
/// own digest and spell out only the foreign one: a referrer entry names its
/// subject, a per-referrer entry the manifest that references the blob.
/// [`DigestExt::parse_blob_ref_entry`] inverts it.
fn ref_tail(link: &LinkKind) -> String {
    match link {
        LinkKind::Blob(_) => "own".to_string(),
        LinkKind::Digest(_) => "r/rev".to_string(),
        LinkKind::Tag(tag) => format!("r/tag.{tag}"),
        LinkKind::Referrer { subject, .. } => format!("r/sub.{}", ref_digest_name(subject)),
        LinkKind::ReferencedBy(referrer) => format!("r/{}", ref_digest_name(referrer)),
    }
}

/// `<root>/<algo>/<pfx>/<hash>`, the layout every digest-keyed tree shares.
fn sharded(root: &str, digest: &Digest) -> String {
    format!(
        "{root}/{}/{}/{}",
        digest.algorithm(),
        digest.hash_prefix(),
        digest.hash()
    )
}

/// The stamp an entry name's inverted-millis ordinal encodes; `None` outside
/// the band a writer produces.
fn ordinal_stamp(ord: u64) -> Option<DateTime<Utc>> {
    (u64::MAX - 1)
        .checked_sub(ord)
        .and_then(|millis| i64::try_from(millis).ok())
        .and_then(DateTime::from_timestamp_millis)
}

/// What a tag entry records: a push or a deletion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TagEntryKind {
    Set,
    Deletion,
}

/// One tag entry, decoded from its key name: what the entry records, plus the
/// ordinal that orders and groups entries straight off a listing and the stamp
/// that ordinal encodes.
#[derive(Debug, Eq, PartialEq)]
pub enum TagEntry {
    /// A push: the tag points at `digest`.
    Set {
        ord: u64,
        authored_at: Option<DateTime<Utc>>,
        digest: Digest,
    },
    /// A delete: the tag holds nothing, and `held` names the digest it pointed
    /// at, which tag history requires a tombstone to carry.
    Deletion {
        ord: u64,
        authored_at: Option<DateTime<Utc>>,
        held: Digest,
    },
}

impl TagEntry {
    /// The inverted-millis ordinal, which orders entries newest-first and
    /// groups the ones authored in the same millisecond.
    #[must_use]
    pub fn ord(&self) -> u64 {
        match self {
            TagEntry::Set { ord, .. } | TagEntry::Deletion { ord, .. } => *ord,
        }
    }

    /// The stamp the ordinal encodes; `None` for an ordinal outside the range
    /// a writer produces.
    #[must_use]
    pub fn authored_at(&self) -> Option<DateTime<Utc>> {
        match self {
            TagEntry::Set { authored_at, .. } | TagEntry::Deletion { authored_at, .. } => {
                *authored_at
            }
        }
    }

    /// The digest the entry names: the tag's target, or what a delete ended.
    #[must_use]
    pub fn digest(&self) -> &Digest {
        match self {
            TagEntry::Set { digest, .. } => digest,
            TagEntry::Deletion { held, .. } => held,
        }
    }
}

impl FromStr for TagEntry {
    /// Nothing to report: a caller skips or quarantines the key, and a
    /// listing parses every name it walks, so the rejection must not
    /// allocate.
    type Err = ();

    /// Decode one entry file of [`NamespaceExt::tag_entry_dir`].
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let mut parts = name.splitn(4, '.');
        let (Some(ord), Some(kind), Some(algorithm), Some(hash)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(());
        };
        if ord.len() != 16 {
            return Err(());
        }
        let ord = u64::from_str_radix(ord, 16).map_err(|_| ())?;
        // No stamp for an ordinal outside the band a writer produces, such as
        // the `u64::MAX` an angos before 1.9.0 wrote for an entry converted
        // from a stamp-less link: those sort last and never win resolution.
        let authored_at = ordinal_stamp(ord);
        let algorithm = Algorithm::from_str(algorithm).map_err(|_| ())?;
        let digest = Digest::with_algorithm(algorithm, hash).map_err(|_| ())?;
        match kind {
            "set" => Ok(TagEntry::Set {
                ord,
                authored_at,
                digest,
            }),
            "del" => Ok(TagEntry::Deletion {
                ord,
                authored_at,
                held: digest,
            }),
            _ => Err(()),
        }
    }
}

/// The stamp time one entry file of an atime directory records. `None` = not a
/// shape this version writes.
pub fn parse_atime_entry(name: &str) -> Option<DateTime<Utc>> {
    let (ord, suffix) = name.split_once('.')?;
    if ord.len() != 16 || suffix.len() != 8 || !suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    ordinal_stamp(u64::from_str_radix(ord, 16).ok()?)
}

/// The name of the access entry `client` records at `at`, `<ord>.<suffix>`:
/// `<ord>` is the same inverted-millis ordinal a tag entry carries, so entries
/// list newest first, and `<suffix>` is the first 8 hex of the client
/// identity's sha256, so two clients stamping in the same millisecond land on
/// distinct entries instead of one overwriting the other's audit record.
pub fn atime_entry_name(at: DateTime<Utc>, client: &str) -> String {
    let identity = Digest::sha256_of_bytes(client.as_bytes());
    let ord = u64::MAX - 1 - at.timestamp_millis().max(0).unsigned_abs();
    format!("{ord:016x}.{}", &identity.hash()[..8])
}

/// What follows an atime entry directory's `!` terminator on its compacted
/// sibling.
pub const ATIME_COMPACTED: &str = "compacted";

/// The store roots. They live together because the maintenance walk matches
/// them all in one dispatch.
pub const BLOBS_ROOT: &str = "v2/blobs";
pub const REPOS_ROOT: &str = "v2/repositories";
pub const REF_ROOT: &str = "v2/ref";
pub const NS_ROOT: &str = "v2/ns";
pub const CAT_ROOT: &str = "v2/cat";
pub const GC_ROOT: &str = "v2/gc";
/// Layer listings and inflater checkpoints, by layer digest, in the metadata store.
pub const LAYERS_ROOT: &str = "v2/layers";
/// Blob bytes written once, in place, by the id they were uploaded under.
pub const DATA_ROOT: &str = "v2/data";
/// Upload sessions writing under [`DATA_ROOT`], with their backend's scratch.
pub const UP_ROOT: &str = "v2/up";
/// Which namespace holds which blob, and the collector's state of each grant.
pub const OWN_ROOT: &str = "v2/own";
/// Which manifests of a namespace use a blob.
pub const USE_ROOT: &str = "v2/use";
/// The key whose presence says that the store uses the four roots above.
pub const LAYOUT_KEY: &str = "v2/layout";
/// Root prefix quarantined keys are moved under, preserving their original
/// path below it. The walk knows the prefix, so quarantined objects are never
/// re-processed; emptying it is the operator's job.
pub const LOST_AND_FOUND_PREFIX: &str = "_lost_and_found";

/// A fresh `UUIDv7` as 32 lowercase hex digits: what makes a key name nobody
/// else can take, so that deleting the key deletes exactly what its writer
/// meant. Its time is the key's age.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct UniqueId(Uuid);

impl UniqueId {
    /// Sorts after every id this process drew before.
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }

    /// One whose age counts from `now`, in no order among those of the same
    /// millisecond.
    pub fn at(now: DateTime<Utc>) -> Self {
        let seconds = u64::try_from(now.timestamp()).unwrap_or_default();
        let since = Timestamp::from_unix(NoContext, seconds, now.timestamp_subsec_nanos());
        Self(Uuid::new_v7(since))
    }

    pub fn created_at(self) -> DateTime<Utc> {
        // The top 48 bits are the unix time in milliseconds.
        i64::try_from(self.0.as_u128() >> 80)
            .ok()
            .and_then(DateTime::from_timestamp_millis)
            .unwrap_or(DateTime::<Utc>::MAX_UTC)
    }
}

impl Display for UniqueId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0.as_simple(), f)
    }
}

impl FromStr for UniqueId {
    /// Nothing to report, as for [`TagEntry`].
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let id = Uuid::try_parse(name).map(Self).map_err(|_| ())?;
        // Only the spelling a writer uses, or two names would be one id.
        if id.0.get_version_num() == 7 && id.to_string() == name {
            Ok(id)
        } else {
            Err(())
        }
    }
}

impl TryFrom<String> for UniqueId {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        name.parse().map_err(|()| format!("no unique id: {name}"))
    }
}

impl From<UniqueId> for String {
    fn from(id: UniqueId) -> Self {
        id.to_string()
    }
}

/// Names the bytes one upload wrote, and its session.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct BlobId(UniqueId);

impl BlobId {
    /// When the upload began.
    pub fn created_at(self) -> DateTime<Utc> {
        self.0.created_at()
    }

    /// Sharded by the id's last two digits, which are random where its first
    /// ones are the time.
    pub fn data_path(self) -> String {
        let id = self.0.to_string();
        format!("{DATA_ROOT}/{}/{id}", &id[id.len() - 2..])
    }

    /// Everything of the upload but the bytes.
    pub fn upload_dir(self) -> String {
        format!("{UP_ROOT}/{}", self.0)
    }

    /// The session of the upload that writes them.
    pub fn session_path(self) -> String {
        format!("{}/session", self.upload_dir())
    }

    /// The empty key that tells a listing that the upload is finished. Only the
    /// session does for sure.
    pub fn closed_path(self) -> String {
        format!("{}/closed", self.upload_dir())
    }

    /// The storage backend's own part of [`Self::upload_dir`].
    pub fn scratch_dir(self) -> String {
        format!("{}/scratch", self.upload_dir())
    }
}

/// The id under which a client knows the upload.
impl From<BlobId> for UploadSessionId {
    fn from(id: BlobId) -> Self {
        Self::from(id.0.0)
    }
}

impl TryFrom<&UploadSessionId> for BlobId {
    /// The session is one of 1.14's, whose ids have no time in them.
    type Error = ();

    fn try_from(session: &UploadSessionId) -> Result<Self, Self::Error> {
        let id = Uuid::try_parse(session.as_ref()).map_err(|_| ())?;
        match id.get_version_num() {
            7 => Ok(Self(UniqueId(id))),
            _ => Err(()),
        }
    }
}

impl From<UniqueId> for BlobId {
    fn from(id: UniqueId) -> Self {
        Self(id)
    }
}

/// The id a key below [`DATA_ROOT`] names, `<last two digits>/<id>`.
pub fn parse_data_key(key: &str) -> Option<BlobId> {
    let (shard, name) = key.split_once('/')?;
    let id: UniqueId = name.parse().ok()?;
    (shard.len() == 2 && name.ends_with(shard)).then_some(BlobId(id))
}

/// Where a blob's bytes are.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub enum Placement {
    /// [`DigestExt::blob_path`], where every version before 1.15 copied them.
    Digest,
    /// Where the upload of that id wrote them.
    Id(BlobId),
}

impl Placement {
    pub fn path(self, digest: &Digest) -> String {
        match self {
            Placement::Digest => digest.blob_path(),
            Placement::Id(id) => id.data_path(),
        }
    }
}

impl Display for Placement {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Placement::Digest => f.write_str("digest"),
            Placement::Id(id) => Display::fmt(&id.0, f),
        }
    }
}

impl FromStr for Placement {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "digest" => Ok(Placement::Digest),
            id => id.parse().map(|id| Placement::Id(BlobId(id))),
        }
    }
}

impl TryFrom<String> for Placement {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        name.parse().map_err(|()| format!("no placement: {name}"))
    }
}

impl From<Placement> for String {
    fn from(placement: Placement) -> Self {
        placement.to_string()
    }
}

/// Names one grant.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub enum GrantId {
    /// The one a version before 1.15 wrote, [`DigestExt::blob_ref_own_path`].
    /// Only the collector's markers carry this name.
    Legacy,
    Unique(UniqueId),
}

impl Display for GrantId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            GrantId::Legacy => f.write_str("legacy"),
            GrantId::Unique(id) => Display::fmt(id, f),
        }
    }
}

impl FromStr for GrantId {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "legacy" => Ok(GrantId::Legacy),
            id => id.parse().map(GrantId::Unique),
        }
    }
}

impl TryFrom<String> for GrantId {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        name.parse().map_err(|()| format!("no grant id: {name}"))
    }
}

impl From<GrantId> for String {
    fn from(id: GrantId) -> Self {
        id.to_string()
    }
}

/// One key of [`DigestExt::own_namespace_dir`]; the name is the whole record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnEntry {
    /// The namespace holds the blob, whose bytes are at `placement`.
    Grant {
        id: UniqueId,
        placement: Placement,
        size: u64,
    },
    /// A grant being made on bytes another one holds. It keeps the bytes from
    /// the collector and gives no access.
    Pending {
        id: UniqueId,
        placement: Placement,
        size: u64,
    },
    /// The grant has no use left, which `nonce` dates. A key of its own each
    /// time, so that whoever takes one back takes back only what it saw.
    Condemned { id: GrantId, nonce: UniqueId },
    /// The grant is being deleted: no manifest may rely on it any more.
    Closing(GrantId),
}

impl Display for OwnEntry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            OwnEntry::Grant {
                id,
                placement,
                size,
            } => write!(f, "{id}.grant.{placement}.{size}"),
            OwnEntry::Pending {
                id,
                placement,
                size,
            } => write!(f, "{id}.pending.{placement}.{size}"),
            OwnEntry::Condemned { id, nonce } => write!(f, "{id}.condemned.{nonce}"),
            OwnEntry::Closing(id) => write!(f, "{id}.closing"),
        }
    }
}

impl FromStr for OwnEntry {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let (id, kind) = name.split_once('.').ok_or(())?;
        let entry = match kind.split_once('.') {
            None if kind == "closing" => OwnEntry::Closing(id.parse()?),
            Some(("condemned", nonce)) => OwnEntry::Condemned {
                id: id.parse()?,
                nonce: nonce.parse()?,
            },
            Some((kind @ ("grant" | "pending"), held)) => {
                let (placement, size) = held.split_once('.').ok_or(())?;
                let id: UniqueId = id.parse()?;
                let placement: Placement = placement.parse()?;
                let size: u64 = size.parse().map_err(|_| ())?;
                if kind == "grant" {
                    OwnEntry::Grant {
                        id,
                        placement,
                        size,
                    }
                } else {
                    OwnEntry::Pending {
                        id,
                        placement,
                        size,
                    }
                }
            }
            _ => return Err(()),
        };
        // `+7` and `07` parse as 7: a name that does not spell back out would
        // be deleted under another one.
        (entry.to_string() == name).then_some(entry).ok_or(())
    }
}

/// One key of [`DigestExt::reclaim_dir`]: the blob's bytes at `placement` may
/// be about to go, so nothing new may refer to them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReclaimEntry {
    pub nonce: UniqueId,
    pub placement: Placement,
}

impl Display for ReclaimEntry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.reclaim.{}", self.nonce, self.placement)
    }
}

impl FromStr for ReclaimEntry {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let (nonce, placement) = name.split_once(".reclaim.").ok_or(())?;
        Ok(Self {
            nonce: nonce.parse()?,
            placement: placement.parse()?,
        })
    }
}

/// One key of [`DigestExt::use_namespace_dir`]: `manifest` uses the blob, as
/// the push that drew `nonce` says.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UseEntry {
    pub manifest: Digest,
    pub nonce: UniqueId,
}

impl Display for UseEntry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", ref_digest_name(&self.manifest), self.nonce)
    }
}

impl FromStr for UseEntry {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let (manifest, nonce) = name.rsplit_once('.').ok_or(())?;
        Ok(Self {
            manifest: parse_ref_digest(manifest).ok_or(())?,
            nonce: nonce.parse()?,
        })
    }
}

/// Every current-shape storage key addressed by a blob's digest.
pub trait DigestExt {
    fn blob_dir(&self) -> String;

    fn blob_path(&self) -> String;

    fn layer_dir(&self) -> String;

    /// The layer's listing, whose presence marks the layer indexed.
    fn layer_listing_path(&self) -> String;

    /// The entries endpoint's gzipped JSON, encoded once at index time.
    fn layer_listing_body_path(&self) -> String;

    /// One chunk of the layer's entries, sorted by path and numbered in order.
    fn layer_entries_chunk_path(&self, chunk: usize) -> String;

    /// One chunk of the inflater's checkpoints into the layer, numbered in
    /// stream order.
    fn layer_checkpoints_path(&self, chunk: usize) -> String;

    /// Directory holding every reference key for the digest, one key per
    /// (namespace, link), rooted outside the blob store's `v2/blobs/` tree.
    fn blob_ref_dir(&self) -> String;

    /// One namespace's reference key for the digest: ownership is the
    /// `<ns>!own` leaf, every other link kind a leaf under `<ns>!r/`. `!`
    /// terminates the namespace because it is outside the namespace grammar,
    /// so the name always parses back out and `a`'s leaves never collide with
    /// `a/b`'s directories.
    fn blob_ref_path(&self, namespace: &Namespace, link: &LinkKind) -> String;

    fn blob_ref_own_path(&self, namespace: &Namespace) -> String;

    /// Directory holding a namespace's non-ownership reference keys for the
    /// digest, a directory boundary on both backends so it lists without
    /// partial-name prefix support.
    fn blob_ref_namespace_dir(&self, namespace: &Namespace) -> String;

    /// Decode one key of [`DigestExt::blob_ref_dir`], relative to that
    /// directory, into its raw namespace (validity is the caller's concern)
    /// and the link it records.
    fn parse_blob_ref(&self, key: &str) -> Option<(String, LinkKind)>;

    /// Decode one key of [`DigestExt::blob_ref_namespace_dir`], relative to
    /// that directory.
    fn parse_blob_ref_entry(&self, entry: &str) -> Option<LinkKind>;

    /// Directory holding every namespace's [`OwnEntry`] keys for the blob.
    fn own_dir(&self) -> String;

    /// One namespace's, `!`-terminated like the reference keys.
    fn own_namespace_dir(&self, namespace: &Namespace) -> String;

    /// Directory holding the blob's [`ReclaimEntry`] keys, where a namespace's
    /// grants would be if one could be empty: it lists before all of them.
    fn reclaim_dir(&self) -> String;

    /// Directory holding the [`UseEntry`] keys of a namespace's manifests.
    fn use_namespace_dir(&self, namespace: &Namespace) -> String;
}

impl DigestExt for Digest {
    fn blob_dir(&self) -> String {
        sharded(BLOBS_ROOT, self)
    }

    fn blob_path(&self) -> String {
        format!("{}/data", self.blob_dir())
    }

    fn layer_dir(&self) -> String {
        sharded(LAYERS_ROOT, self)
    }

    fn layer_listing_path(&self) -> String {
        format!("{}/listing", self.layer_dir())
    }

    fn layer_listing_body_path(&self) -> String {
        format!("{}/listing.json.gz", self.layer_dir())
    }

    fn layer_entries_chunk_path(&self, chunk: usize) -> String {
        format!("{}/entries.{chunk}", self.layer_dir())
    }

    fn layer_checkpoints_path(&self, chunk: usize) -> String {
        format!("{}/checkpoints.{chunk}", self.layer_dir())
    }

    fn blob_ref_dir(&self) -> String {
        sharded(REF_ROOT, self)
    }

    fn blob_ref_path(&self, namespace: &Namespace, link: &LinkKind) -> String {
        format!("{}/{namespace}!{}", self.blob_ref_dir(), ref_tail(link))
    }

    fn blob_ref_own_path(&self, namespace: &Namespace) -> String {
        format!("{}/{namespace}!own", self.blob_ref_dir())
    }

    fn blob_ref_namespace_dir(&self, namespace: &Namespace) -> String {
        format!("{}/{namespace}!r", self.blob_ref_dir())
    }

    fn parse_blob_ref(&self, key: &str) -> Option<(String, LinkKind)> {
        let (namespace, entry) = key.split_once('!')?;
        let link = match entry.strip_prefix("r/") {
            None => (entry == "own").then(|| LinkKind::Blob(self.clone()))?,
            Some(entry) => self.parse_blob_ref_entry(entry)?,
        };
        Some((namespace.to_string(), link))
    }

    fn parse_blob_ref_entry(&self, entry: &str) -> Option<LinkKind> {
        if entry == "rev" {
            return Some(LinkKind::Digest(self.clone()));
        }
        if let Some(tag) = entry.strip_prefix("tag.") {
            return Some(LinkKind::Tag(Tag::try_new(tag).ok()?));
        }
        if let Some(subject) = entry.strip_prefix("sub.") {
            return Some(LinkKind::Referrer {
                subject: parse_ref_digest(subject)?,
                referrer: self.clone(),
            });
        }
        // A bare `<algo>.<hash>` names the referring manifest, unambiguous
        // against the prefixed shapes because no algorithm is named `rev`,
        // `tag` or `sub`.
        Some(LinkKind::ReferencedBy(parse_ref_digest(entry)?))
    }

    fn own_dir(&self) -> String {
        sharded(OWN_ROOT, self)
    }

    fn own_namespace_dir(&self, namespace: &Namespace) -> String {
        format!("{}/{namespace}!", self.own_dir())
    }

    fn reclaim_dir(&self) -> String {
        format!("{}/!", self.own_dir())
    }

    fn use_namespace_dir(&self, namespace: &Namespace) -> String {
        format!("{}/{namespace}!", sharded(USE_ROOT, self))
    }
}

/// A key below [`DigestExt::own_dir`] or its counterpart for uses,
/// `<ns>!/<entry>`.
pub fn parse_holder_key<T: FromStr>(key: &str) -> Option<(Namespace, T)> {
    let (namespace, entry) = key.split_once("!/")?;
    Some((Namespace::try_new(namespace).ok()?, entry.parse().ok()?))
}

/// A digest from its separate `<algo>` and `<hash>` key segments.
pub fn parse_digest(algorithm: &str, hash: &str) -> Option<Digest> {
    Digest::with_algorithm(Algorithm::from_str(algorithm).ok()?, hash).ok()
}

/// `<algo>.<hash>` inside a reference-key entry or a referrer record; `.`
/// separates unambiguously because algorithm names never contain it.
pub fn parse_ref_digest(s: &str) -> Option<Digest> {
    let (algorithm, hash) = s.split_once('.')?;
    parse_digest(algorithm, hash)
}

/// The `<algo>.<hash>` name [`parse_ref_digest`] reads back, which sorts as
/// the digest does.
pub fn ref_digest_name(digest: &Digest) -> String {
    format!("{}.{}", digest.algorithm(), digest.hash())
}

/// A digest from its sharded segments `<algo>/<pfx>/<hash>`; `None` when the
/// shard does not open the hash.
pub fn parse_sharded(algorithm: &str, prefix: &str, hash: &str) -> Option<Digest> {
    parse_digest(algorithm, hash).filter(|digest| digest.hash_prefix() == prefix)
}

/// A revision record key below [`NamespaceExt::revision_records_root`],
/// `<algo>/<pfx>/<hash>`, which is also how a referrer record names its subject.
pub fn parse_revision_record(key: &str) -> Option<Digest> {
    let (algorithm, rest) = key.split_once('/')?;
    let (prefix, hash) = rest.split_once('/')?;
    parse_sharded(algorithm, prefix, hash)
}

/// A referrer record key below [`NamespaceExt::referrer_records_root`],
/// `<algo>/<pfx>/<hash>/<algo>.<hash>`: its subject, then its referrer.
pub fn parse_referrer_record(key: &str) -> Option<(Digest, Digest)> {
    let (subject, referrer) = key.rsplit_once('/')?;
    Some((parse_revision_record(subject)?, parse_ref_digest(referrer)?))
}

/// The layer a listing key names, `v2/layers/<algorithm>/<prefix>/<hash>/...`.
pub fn parse_layer_key(key: &str) -> Option<Digest> {
    let mut parts = key.strip_prefix(LAYERS_ROOT)?.strip_prefix('/')?.split('/');
    parse_sharded(parts.next()?, parts.next()?, parts.next()?)
}

/// A run marker's name below [`GC_ROOT`], `<algo>.<hash>[_<algo>.<hash>]_<id>`:
/// the inclusive range it covers, then a unique id. A single-digest run omits
/// the end, which keeps a sha512 name within a file name's 255 bytes.
pub fn gc_run_name(start: &Digest, end: &Digest, id: Uuid) -> String {
    if start == end {
        format!("{}_{id}", ref_digest_name(start))
    } else {
        format!("{}_{}_{id}", ref_digest_name(start), ref_digest_name(end))
    }
}

/// The inclusive range a [`gc_run_name`] covers; `None` for the bare-UUID name
/// an older version wrote, whose range only its body records.
pub fn parse_gc_run_name(name: &str) -> Option<(Digest, Digest)> {
    let (range, _) = name.rsplit_once('_')?;
    let (start, end) = range.split_once('_').unwrap_or((range, range));
    Some((parse_ref_digest(start)?, parse_ref_digest(end)?))
}

/// What follows the namespace's `!` on [`NamespaceExt::uses_known_path`].
pub const USES_KNOWN: &str = "uses";

/// The file name of an immutable tag's claim in its entry directory.
pub const TAG_CLAIM: &str = "claim";

/// Every current-shape storage key addressed by a namespace.
pub trait NamespaceExt {
    /// Directory holding every tag-entry directory of the namespace,
    /// `!`-terminated for the same reasons as the reference keys.
    fn tag_entries_root(&self) -> String;

    /// Directory holding one tag's ordered entries. The `!` suffix keeps a
    /// name that is a prefix of another (`v1`, `v1.1`) sorting first in a flat
    /// listing, which is what lets the tag list serve lexical order straight
    /// off it.
    fn tag_entry_dir(&self, tag: &Tag) -> String;

    /// The claim an immutable tag's first push takes, holding the digest it
    /// was pushed with. It sits among the tag's entries, whose readers all skip
    /// a name that does not parse as one.
    fn tag_claim_path(&self, tag: &Tag) -> String;

    /// One tag event: `<ord>.<kind>.<algo>.<hash>`, where `<ord>` inverts the
    /// author's unix-millisecond timestamp so entries list newest first, and
    /// `<kind>` is `set` or `del` (a deletion still names the digest the tag
    /// held, which tag history requires).
    fn tag_entry_path(
        &self,
        tag: &Tag,
        authored_at: DateTime<Utc>,
        kind: TagEntryKind,
        digest: &Digest,
    ) -> String;

    /// One tag's demoted entry, under a `!`-terminated history directory. It
    /// keeps its [`NamespaceExt::tag_entry_path`] file name, so history stays
    /// in newest-first order.
    fn tag_hist_path(&self, tag: &Tag, entry_name: &str) -> String;

    /// Directory holding one tag's append-only access entries, `!`-terminated
    /// like [`NamespaceExt::tag_entry_dir`] so a tag named like another's
    /// prefix cannot collide with it.
    fn tag_atime_entry_dir(&self, tag: &Tag) -> String;

    fn revision_atime_entry_dir(&self, digest: &Digest) -> String;

    /// The directory holding `link`'s access entries. Only tags and revisions
    /// are pull-tracked, so every other kind has none.
    fn atime_dir(&self, link: &LinkKind) -> Option<String>;

    /// The access entry a pull of `link` at `at` by `client` records, named
    /// by [`atime_entry_name`]. `None` for a kind that is not pull-tracked.
    fn atime_entry_path(&self, link: &LinkKind, at: DateTime<Utc>, client: &str) -> Option<String>;

    /// Directory holding `link`'s compacted access entries, a sibling of its
    /// entry directory. Each chunk is named after its newest entry, so chunks
    /// list newest first too.
    fn atime_compacted_dir(&self, link: &LinkKind) -> Option<String>;

    /// The namespace's catalog index key: empty, write-once, one per
    /// namespace. The `!` terminator is what lets `a` and `a/b` coexist on FS
    /// (a file cannot also be a directory) while keeping the flat listing in
    /// lexical order.
    fn catalog_index_path(&self) -> String;

    /// The immutable record of a stored manifest revision. Its existence is
    /// what makes the digest resolvable; its body carries what a HEAD needs.
    fn revision_record_path(&self, digest: &Digest) -> String;

    fn revision_records_root(&self) -> String;

    /// The key saying that every manifest of the namespace has its reference
    /// or use keys, which a version before 1.15 did not see to.
    fn uses_known_path(&self) -> String;

    /// Root of every referrer record in the namespace, which one walk lists
    /// where reading per subject would list once each.
    fn referrer_records_root(&self) -> String;

    /// Directory holding `subject`'s referrer records: one key per referring
    /// manifest, whose body is that manifest's descriptor.
    fn referrer_record_dir(&self, subject: &Digest) -> String;

    fn referrer_record_path(&self, subject: &Digest, referrer: &Digest) -> String;

    fn uploads_root_dir(&self) -> String;

    fn upload_container_path(&self, session_id: &UploadSessionId) -> String;

    fn upload_path(&self, session_id: &UploadSessionId) -> String;

    /// The upload session's single durable record: last activity, committed
    /// offset, and the serialised hasher checkpoint, rewritten on every
    /// activity.
    fn upload_session_path(&self, session_id: &UploadSessionId) -> String;
}

impl NamespaceExt for Namespace {
    fn tag_entries_root(&self) -> String {
        format!("{NS_ROOT}/{self}!tag")
    }

    fn tag_entry_dir(&self, tag: &Tag) -> String {
        format!("{}/{tag}!", self.tag_entries_root())
    }

    fn tag_claim_path(&self, tag: &Tag) -> String {
        format!("{}/{TAG_CLAIM}", self.tag_entry_dir(tag))
    }

    fn tag_entry_path(
        &self,
        tag: &Tag,
        authored_at: DateTime<Utc>,
        kind: TagEntryKind,
        digest: &Digest,
    ) -> String {
        let kind = match kind {
            TagEntryKind::Set => "set",
            TagEntryKind::Deletion => "del",
        };
        // Inverted millis, so a listing yields the newest entry first.
        let ord = u64::MAX - 1 - authored_at.timestamp_millis().max(0).unsigned_abs();
        format!(
            "{}/{ord:016x}.{kind}.{}",
            self.tag_entry_dir(tag),
            ref_digest_name(digest)
        )
    }

    fn tag_hist_path(&self, tag: &Tag, entry_name: &str) -> String {
        format!("{NS_ROOT}/{self}!hist/{tag}!/{entry_name}")
    }

    fn tag_atime_entry_dir(&self, tag: &Tag) -> String {
        format!("{NS_ROOT}/{self}!atime/tag/{tag}!")
    }

    fn atime_dir(&self, link: &LinkKind) -> Option<String> {
        match link {
            LinkKind::Tag(tag) => Some(self.tag_atime_entry_dir(tag)),
            LinkKind::Digest(digest) => Some(self.revision_atime_entry_dir(digest)),
            _ => None,
        }
    }

    fn atime_entry_path(&self, link: &LinkKind, at: DateTime<Utc>, client: &str) -> Option<String> {
        Some(format!(
            "{}/{}",
            self.atime_dir(link)?,
            atime_entry_name(at, client)
        ))
    }

    fn atime_compacted_dir(&self, link: &LinkKind) -> Option<String> {
        Some(format!("{}{ATIME_COMPACTED}", self.atime_dir(link)?))
    }

    fn revision_atime_entry_dir(&self, digest: &Digest) -> String {
        format!(
            "{NS_ROOT}/{self}!atime/rev/{}/{}!",
            digest.algorithm(),
            digest.hash()
        )
    }

    fn catalog_index_path(&self) -> String {
        format!("{CAT_ROOT}/{self}!")
    }

    fn revision_record_path(&self, digest: &Digest) -> String {
        sharded(&self.revision_records_root(), digest)
    }

    fn revision_records_root(&self) -> String {
        format!("{NS_ROOT}/{self}!rev")
    }

    fn uses_known_path(&self) -> String {
        format!("{NS_ROOT}/{self}!{USES_KNOWN}")
    }

    fn referrer_records_root(&self) -> String {
        format!("{NS_ROOT}/{self}!sub")
    }

    fn referrer_record_dir(&self, subject: &Digest) -> String {
        sharded(&self.referrer_records_root(), subject)
    }

    fn referrer_record_path(&self, subject: &Digest, referrer: &Digest) -> String {
        format!(
            "{}/{}",
            self.referrer_record_dir(subject),
            ref_digest_name(referrer)
        )
    }

    fn uploads_root_dir(&self) -> String {
        format!("{REPOS_ROOT}/{self}/_uploads")
    }

    fn upload_container_path(&self, session_id: &UploadSessionId) -> String {
        format!("{}/{session_id}", self.uploads_root_dir())
    }

    fn upload_path(&self, session_id: &UploadSessionId) -> String {
        format!("{}/data", self.upload_container_path(session_id))
    }

    fn upload_session_path(&self, session_id: &UploadSessionId) -> String {
        format!("{}/session.json", self.upload_container_path(session_id))
    }
}

/// Storage prefix for a namespace subtree addressed by its raw on-disk name, so
/// scrub can reclaim a directory whose name fails `Namespace` validation. A
/// free function rather than a [`NamespaceExt`] method precisely because no
/// `Namespace` exists for such a name. `None` when a segment is empty, `.`, or
/// `..`, which could escape the root.
pub fn namespace_dir(name: &str) -> Option<String> {
    if name.is_empty()
        || name
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return None;
    }
    Some(format!("{REPOS_ROOT}/{name}"))
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeDelta};

    use super::*;

    const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    /// The name an entry key carries encodes its stamp at millisecond
    /// precision, and an ordinal outside the band a writer produces reads as
    /// no stamp while sorting after every real one.
    #[test]
    fn an_entry_name_encodes_its_stamp_and_a_foreign_ordinal_reads_as_none() {
        let namespace = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1.0").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        let at = DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();

        let entry_name = |at| {
            namespace
                .tag_entry_path(&tag, at, TagEntryKind::Set, &digest)
                .rsplit_once('/')
                .unwrap()
                .1
                .to_string()
        };
        let name = entry_name(at);
        assert_eq!(name.parse::<TagEntry>().unwrap().authored_at(), Some(at));

        // Sub-millisecond precision is not encoded, so a stamp truncates to
        // the same name.
        assert_eq!(entry_name(at + TimeDelta::microseconds(400)), name);

        let foreign = format!(
            "{:016x}.set.{}.{}",
            u64::MAX,
            digest.algorithm(),
            digest.hash()
        );
        assert_eq!(
            foreign.parse::<TagEntry>().unwrap().authored_at(),
            None,
            "the ordinal an angos before 1.9.0 wrote for a stamp-less entry"
        );
        assert!(
            foreign > entry_name(DateTime::from_timestamp_millis(0).unwrap()),
            "such an entry must sort after a real epoch one"
        );
    }

    #[test]
    fn entry_names_round_trip_through_the_parser() {
        let namespace = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1.0").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        let at = DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();

        for kind in [TagEntryKind::Set, TagEntryKind::Deletion] {
            let key = namespace.tag_entry_path(&tag, at, kind, &digest);
            let (_, name) = key.rsplit_once('/').unwrap();
            let parsed = name.parse::<TagEntry>().expect("entry must parse");
            let expected = if kind == TagEntryKind::Deletion {
                TagEntry::Deletion {
                    ord: parsed.ord(),
                    authored_at: Some(at),
                    held: digest.clone(),
                }
            } else {
                TagEntry::Set {
                    ord: parsed.ord(),
                    authored_at: Some(at),
                    digest: digest.clone(),
                }
            };
            assert_eq!(
                name.parse::<TagEntry>(),
                Ok(expected),
                "entry {name:?} must round-trip"
            );
        }
    }

    #[test]
    fn a_unique_id_tells_when_it_was_drawn() {
        // The example of RFC 9562, appendix A.6.
        let id: UniqueId = "017f22e279b07cc398c4dc0c0c07398f".parse().unwrap();
        let drawn = DateTime::from_timestamp_millis(1_645_557_742_000).unwrap();
        assert_eq!(id.created_at(), drawn);

        for foreign in [
            "919108f752d143209bacf847db4148a8",
            "017F22E279B07CC398C4DC0C0C07398F",
            "017f22e2-79b0-7cc3-98c4-dc0c0c07398f",
        ] {
            assert!(foreign.parse::<UniqueId>().is_err(), "{foreign}");
        }
    }

    #[test]
    fn foreign_entry_names_do_not_parse() {
        for name in [
            "",
            &format!("{:016x}.set.sha256", 1_u64),
            &format!("{:08x}.set.sha256.{HASH_A}", 1_u64),
            &format!("{:016x}.mov.sha256.{HASH_A}", 1_u64),
            &format!("{:016x}.set.sha3.{HASH_A}", 1_u64),
            &format!("{:016x}.set.sha256.{}", 1_u64, "z".repeat(64)),
            &format!("{:016x}.set.sha256.{HASH_A}.extra", 1_u64),
        ] {
            assert!(name.parse::<TagEntry>().is_err(), "name {name:?}");
        }
    }

    #[test]
    fn test_blob_paths() {
        let digest = Digest::sha256(HASH_A).unwrap();
        assert_eq!(
            digest.blob_path(),
            format!("v2/blobs/sha256/aa/{HASH_A}/data")
        );
        assert_eq!(digest.blob_dir(), format!("v2/blobs/sha256/aa/{HASH_A}"));
    }

    #[test]
    fn test_upload_paths() {
        let ns = Namespace::try_new("ns").unwrap();
        let id = UploadSessionId::try_new("067e6162-3b6f-4ae2-a171-2470b63dff00").unwrap();
        assert_eq!(
            ns.upload_container_path(&id),
            format!("v2/repositories/ns/_uploads/{id}")
        );
        assert_eq!(
            ns.upload_path(&id),
            format!("v2/repositories/ns/_uploads/{id}/data")
        );
        assert_eq!(ns.uploads_root_dir(), "v2/repositories/ns/_uploads");
        assert_eq!(
            ns.upload_session_path(&id),
            format!("v2/repositories/ns/_uploads/{id}/session.json")
        );
    }

    #[test]
    fn test_namespace_dir() {
        assert_eq!(namespace_dir("ns").unwrap(), "v2/repositories/ns");
        assert_eq!(namespace_dir("org/app").unwrap(), "v2/repositories/org/app");
        // Uppercase fails `Namespace` validation but is safe as a directory.
        assert_eq!(namespace_dir("BadNS").unwrap(), "v2/repositories/BadNS");
        for unsafe_name in ["", "..", ".", "a/../b", "a//b", "/a", "a/", "a/."] {
            assert!(
                namespace_dir(unsafe_name).is_none(),
                "'{unsafe_name}' must be rejected"
            );
        }
    }

    /// Flat listings stay in lexical order only while `!` sorts below every
    /// byte the namespace and tag grammars admit; probed against the real
    /// validators so a grammar relaxation fails here.
    #[test]
    fn the_separator_sorts_below_both_grammars() {
        for byte in 0u8..=127 {
            let c = byte as char;
            let admitted = Namespace::try_new(&format!("a{c}a")).is_ok()
                || Tag::try_new(&format!("a{c}a")).is_ok();
            if admitted {
                assert!(
                    b'!' < byte,
                    "'!' must sort below {c:?} or listings lose lexical order"
                );
            }
        }
    }

    #[test]
    fn tag_hist_paths_mirror_tag_entry_paths() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        let entry_key = ns.tag_entry_path(
            &tag,
            DateTime::from_timestamp_millis(7).unwrap(),
            TagEntryKind::Deletion,
            &digest,
        );
        let file = entry_key.rsplit_once('/').unwrap().1;
        let hist_key = ns.tag_hist_path(&tag, file);
        assert_eq!(hist_key, format!("v2/ns/org/app!hist/v1!/{file}"));
    }

    #[test]
    fn tag_entries_sort_newest_first() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        let older = DateTime::from_timestamp_millis(1_000_000).unwrap();
        let newer = DateTime::from_timestamp_millis(2_000_000).unwrap();

        let older_key = ns.tag_entry_path(&tag, older, TagEntryKind::Set, &digest);
        let newer_key = ns.tag_entry_path(&tag, newer, TagEntryKind::Deletion, &digest);
        assert!(
            newer_key < older_key,
            "a newer entry must sort before an older one"
        );
    }

    #[test]
    fn atime_entry_dirs_sit_under_the_namespace_tree() {
        let ns = Namespace::try_new("org/app").unwrap();
        let tag = Tag::try_new("v1").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        assert_eq!(ns.tag_atime_entry_dir(&tag), "v2/ns/org/app!atime/tag/v1!");
        assert_eq!(
            ns.revision_atime_entry_dir(&digest),
            format!("v2/ns/org/app!atime/rev/sha256/{HASH_A}!")
        );
        assert_eq!(
            ns.atime_compacted_dir(&LinkKind::Tag(tag)).unwrap(),
            "v2/ns/org/app!atime/tag/v1!compacted"
        );
    }

    #[test]
    fn blob_ref_paths_round_trip() {
        let ns = Namespace::try_new("org/app").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        let other = Digest::sha256(HASH_B).unwrap();
        let links = [
            LinkKind::Blob(digest.clone()),
            LinkKind::Digest(digest.clone()),
            LinkKind::Tag(Tag::try_new("v1.2-rc.1_x").unwrap()),
            LinkKind::Referrer {
                subject: other.clone(),
                referrer: digest.clone(),
            },
            LinkKind::ReferencedBy(other.clone()),
        ];
        let dir = digest.blob_ref_dir();
        for link in links {
            let key = digest.blob_ref_path(&ns, &link);
            let relative = key.strip_prefix(&format!("{dir}/")).unwrap();
            assert_eq!(
                digest.parse_blob_ref(relative),
                Some(("org/app".to_string(), link.clone())),
                "{link} must round-trip through its reference key"
            );
        }
    }

    #[test]
    fn blob_ref_own_and_namespace_dirs_agree_with_the_full_paths() {
        let ns = Namespace::try_new("org/app").unwrap();
        let digest = Digest::sha256(HASH_A).unwrap();
        assert_eq!(
            digest.blob_ref_own_path(&ns),
            digest.blob_ref_path(&ns, &LinkKind::Blob(digest.clone()))
        );
        assert_eq!(
            digest.blob_ref_path(&ns, &LinkKind::Digest(digest.clone())),
            format!("{}/rev", digest.blob_ref_namespace_dir(&ns))
        );
    }

    /// `org`'s leaf keys must not be mistaken for `org/app`'s, the whole point
    /// of terminating the namespace with a byte its grammar cannot hold.
    #[test]
    fn a_namespace_that_prefixes_another_keeps_its_own_keys() {
        let digest = Digest::sha256(HASH_A).unwrap();
        let parent = Namespace::try_new("org").unwrap();
        let child = Namespace::try_new("org/app").unwrap();
        let dir = format!("{}/", digest.blob_ref_dir());

        for (namespace, expected) in [(&parent, "org"), (&child, "org/app")] {
            let key = digest.blob_ref_own_path(namespace);
            let relative = key.strip_prefix(&dir).unwrap();
            assert_eq!(
                digest.parse_blob_ref(relative),
                Some((expected.to_string(), LinkKind::Blob(digest.clone())))
            );
        }
        assert_ne!(
            digest.blob_ref_own_path(&parent),
            digest.blob_ref_own_path(&child)
        );
    }

    #[test]
    fn foreign_ref_shapes_do_not_parse() {
        let digest = Digest::sha256(HASH_A).unwrap();
        for key in [
            "ns",
            "ns!x",
            "ns!r/unknown",
            "ns!r/tag.",
            "ns!r/sub.sha256",
            "ns!r/sub.sha3.abcd",
            &format!("ns!r/idx.sha256.{}", "z".repeat(64)),
            "ns!r/sha256",
            "ns!r/sha3.abcd",
            &format!("ns!r/sha256.{}", "z".repeat(64)),
        ] {
            assert_eq!(digest.parse_blob_ref(key), None, "key {key:?}");
        }
    }
}
