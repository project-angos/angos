//! Which namespaces hold a blob: the grant keys under [`DigestExt::own_dir`],
//! and the one grant per blob and namespace that 1.14 wrote.
//!
//! No key here is ever overwritten, and all but the legacy grant carry an id
//! of their own, so two processes that judged the same grant at different
//! times can only delete what they judged. The rule that makes a decision to
//! delete safe is that both sides write before they look, since no listing is
//! a snapshot:
//!
//! - a push writes its use, then looks for a closing marker; a close writes
//!   that marker, then looks for uses;
//! - a client told that a blob is there has its condemned markers deleted, then
//!   looked for a closing one; a close writes that one, then looks for theirs;
//! - a mount writes its pending key, then looks for a reclaim; whoever deletes
//!   bytes writes a reclaim, then looks for grants and pending keys.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;

use angos_oci::{Digest, Namespace};

use crate::registry::Error;
use crate::registry::keys::{DigestExt, GrantId, OwnEntry, Placement, ReclaimEntry, UniqueId};
use crate::registry::metadata_store::MetadataStore;

/// The key by which a namespace holds a blob.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrantKey {
    /// 1.14's `<ns>!own`: bytes at the digest path, of a size only they tell.
    Legacy,
    Unique {
        id: UniqueId,
        placement: Placement,
        size: u64,
    },
}

impl GrantKey {
    pub fn id(self) -> GrantId {
        match self {
            GrantKey::Legacy => GrantId::Legacy,
            GrantKey::Unique { id, .. } => GrantId::Unique(id),
        }
    }

    pub fn placement(self) -> Placement {
        match self {
            GrantKey::Legacy => Placement::Digest,
            GrantKey::Unique { placement, .. } => placement,
        }
    }

    pub fn size(self) -> Option<u64> {
        match self {
            GrantKey::Legacy => None,
            GrantKey::Unique { size, .. } => Some(size),
        }
    }

    pub fn path(self, namespace: &Namespace, digest: &Digest) -> String {
        match self {
            GrantKey::Legacy => digest.blob_ref_own_path(namespace),
            GrantKey::Unique {
                id,
                placement,
                size,
            } => {
                let entry = OwnEntry::Grant {
                    id,
                    placement,
                    size,
                };
                format!("{}/{entry}", digest.own_namespace_dir(namespace))
            }
        }
    }
}

/// How far the collector got with a grant, best first.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum GrantState {
    Open,
    /// Not advertised as it is, but a push may still rely on it.
    Condemned,
    /// Only good for reading, and for being mounted: a new manifest would come
    /// too late to keep it.
    Closing,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    pub key: GrantKey,
    pub state: GrantState,
    /// Its condemned markers, which it keeps while it closes.
    pub condemned: Vec<UniqueId>,
}

/// What one listing of [`DigestExt::own_namespace_dir`] says.
#[derive(Default)]
pub struct OwnListing {
    grants: Vec<GrantKey>,
    pending: Vec<UniqueId>,
    condemned: HashMap<GrantId, Vec<UniqueId>>,
    closing: HashSet<GrantId>,
}

impl OwnListing {
    pub fn insert(&mut self, entry: &OwnEntry) {
        match *entry {
            OwnEntry::Grant {
                id,
                placement,
                size,
            } => self.grants.push(GrantKey::Unique {
                id,
                placement,
                size,
            }),
            OwnEntry::Pending { id, .. } => self.pending.push(id),
            OwnEntry::Condemned { id, nonce } => self.condemned.entry(id).or_default().push(nonce),
            OwnEntry::Closing(id) => {
                self.closing.insert(id);
            }
        }
    }

    pub fn insert_legacy(&mut self) {
        self.grants.push(GrantKey::Legacy);
    }

    /// The condemned markers of `id`, whether or not its grant is there.
    pub fn condemned(&self, id: GrantId) -> Vec<UniqueId> {
        self.condemned.get(&id).cloned().unwrap_or_default()
    }

    /// The mounts being checked, or left by a crash.
    pub fn pending(&self) -> &[UniqueId] {
        &self.pending
    }

    /// The grants, the best first.
    pub fn grants(&self) -> Vec<Grant> {
        let mut grants: Vec<Grant> = self
            .grants
            .iter()
            .map(|&key| {
                let condemned = self.condemned(key.id());
                let state = if self.closing.contains(&key.id()) {
                    GrantState::Closing
                } else if condemned.is_empty() {
                    GrantState::Open
                } else {
                    GrantState::Condemned
                };
                Grant {
                    key,
                    state,
                    condemned,
                }
            })
            .collect();
        grants.sort_by_key(|grant| grant.state);
        grants
    }
}

impl MetadataStore {
    pub async fn put_own(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        entry: &OwnEntry,
    ) -> Result<(), Error> {
        let key = format!("{}/{entry}", digest.own_namespace_dir(namespace));
        if let OwnEntry::Pending { .. } = entry {
            // It protects a request, which dies with its server.
            self.object.put_volatile(&key, Bytes::new()).await?;
        } else {
            self.object.put(&key, Bytes::new()).await?;
        }
        Ok(())
    }

    pub async fn delete_own(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        entry: &OwnEntry,
    ) -> Result<(), Error> {
        let key = format!("{}/{entry}", digest.own_namespace_dir(namespace));
        self.object.delete(&key).await?;
        Ok(())
    }

    /// `namespace`'s grants of `digest` and the collector's markers of them all.
    /// The legacy grant itself is missing, for its key is elsewhere: see
    /// [`Self::grants`].
    pub async fn list_own(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<OwnListing, Error> {
        let mut listing = OwnListing::default();
        let dir = digest.own_namespace_dir(namespace);
        let mut entries = self.object.list_in_order(&dir);
        while let Some(entry) = entries.try_next().await? {
            if let Ok(entry) = entry.parse::<OwnEntry>() {
                listing.insert(&entry);
            }
        }
        Ok(listing)
    }

    /// `namespace`'s grants of `digest`, for a decision that rests on their
    /// state. The legacy grant is looked for after the listing, never beside
    /// it: a close deletes the grant and then its markers, so a grant seen
    /// before both and markers looked for after both would read as open.
    pub async fn grants(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<OwnListing, Error> {
        let mut listing = self.list_own(namespace, digest).await?;
        if self.owns(namespace, digest).await? {
            listing.insert_legacy();
        }
        Ok(listing)
    }

    /// Grant `namespace` bytes the caller knows to be there: those it just
    /// uploaded, or a mount's.
    pub async fn put_grant(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        placement: Placement,
        size: u64,
    ) -> Result<GrantKey, Error> {
        let id = UniqueId::generate();
        let grant = OwnEntry::Grant {
            id,
            placement,
            size,
        };
        self.put_own(namespace, digest, &grant).await?;
        Ok(GrantKey::Unique {
            id,
            placement,
            size,
        })
    }

    pub async fn grant_exists(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: GrantKey,
    ) -> Result<bool, Error> {
        Ok(self.object.exists(&grant.path(namespace, digest)).await?)
    }

    pub async fn delete_grant(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: GrantKey,
    ) -> Result<(), Error> {
        self.object.delete(&grant.path(namespace, digest)).await?;
        Ok(())
    }

    /// Delete those of a grant's condemned markers the caller saw.
    pub async fn delete_condemned(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: GrantId,
        seen: &[UniqueId],
    ) -> Result<(), Error> {
        for &nonce in seen {
            self.delete_own(namespace, digest, &OwnEntry::Condemned { id, nonce })
                .await?;
        }
        Ok(())
    }

    /// Delete the collector's markers of a grant that is gone. The closing one
    /// of a grant still there must stay: a push that missed it would rely on a
    /// grant whose close no longer looks for uses.
    pub async fn delete_markers(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: GrantId,
        condemned: &[UniqueId],
    ) -> Result<(), Error> {
        self.delete_condemned(namespace, digest, id, condemned)
            .await?;
        self.delete_own(namespace, digest, &OwnEntry::Closing(id))
            .await
    }

    /// Whether the bytes of `digest` at `placement` are about to be deleted.
    pub async fn reclaiming(
        &self,
        digest: &Digest,
        placement: Placement,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let dir = digest.reclaim_dir();
        let mut reclaims = self.object.list_in_order(&dir);
        while let Some(name) = reclaims.try_next().await? {
            if let Ok(reclaim) = name.parse::<ReclaimEntry>()
                && reclaim.placement == placement
                && self
                    .settings
                    .may_be_in_flight(reclaim.nonce.created_at(), now)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn put_reclaim(&self, digest: &Digest, entry: &ReclaimEntry) -> Result<(), Error> {
        let key = format!("{}/{entry}", digest.reclaim_dir());
        self.object.put(&key, Bytes::new()).await?;
        Ok(())
    }

    pub async fn delete_reclaim(&self, digest: &Digest, entry: &ReclaimEntry) -> Result<(), Error> {
        let key = format!("{}/{entry}", digest.reclaim_dir());
        self.object.delete(&key).await?;
        Ok(())
    }
}
