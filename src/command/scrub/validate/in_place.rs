//! The keys of a store that keeps blobs in place. Its collector, which the
//! servers run, settles them through jobs and upload sessions; this finds what
//! neither comes back to, and has the collector decide on anything a client may
//! still read.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use tokio::io::{copy, sink};
use tracing::warn;

use angos_oci::{Algorithm, Digest, Namespace};
use angos_storage::Error as StorageError;

use crate::command::maintenance::Error;
use crate::command::maintenance::action::{Action, InPlaceAction, WalkedStore};
use crate::command::scrub::validate::Validator;
use crate::registry::Error as RegistryError;
use crate::registry::blob_store::hashing::{Hasher, HashingReader};
use crate::registry::collector::GcJob;
use crate::registry::keys::{
    BlobId, DigestExt, NamespaceExt, OwnEntry, Placement, ReclaimEntry, UniqueId, UseEntry,
    parse_holder_key,
};
use crate::registry::metadata_store::LinkKind;
use crate::registry::metadata_store::grants::{Grant, GrantKey, GrantState, OwnListing};
use crate::registry::metadata_store::uses::Uses;

impl Validator {
    /// How `namespace` holds `digest`, once for all its keys: a grant names
    /// bytes that are there, a manifest uses one, and nothing else stays.
    pub async fn validate_holds(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<(), Error> {
        if !self.claim(&format!("holds:{namespace}:{digest}")).await {
            return Ok(());
        }
        let store = &self.metadata_store;
        let now = Utc::now();
        let dir = digest.own_namespace_dir(namespace);
        let mut listing = OwnListing::default();
        let mut entries: Vec<OwnEntry> = Vec::new();
        let mut names = store.object_store().list_in_order(&dir);
        while let Some(name) = names.try_next().await.map_err(RegistryError::from)? {
            if let Ok(entry) = name.parse() {
                listing.insert(&entry);
                entries.push(entry);
            }
        }
        // After the listing, as `MetadataStore::grants` says.
        if store.owns(namespace, digest).await? {
            listing.insert_legacy();
        }

        let mut grants = Vec::new();
        for grant in listing.grants() {
            if self.is_young(namespace, digest, grant.key, now).await?
                || !self.is_lost(digest, grant.key).await?
            {
                if let Placement::Id(id) = grant.key.placement() {
                    self.witness(id).await;
                }
                grants.push(grant);
                continue;
            }
            warn!(
                "scrub: '{namespace}' holds {digest}, whose bytes are gone; clients have to \
                 upload it again"
            );
            self.remove_lost_grant(namespace, digest, grant.key).await?;
        }
        self.sweep_markers(namespace, digest, &entries, &grants, now)
            .await?;
        self.settle_grants(namespace, digest, &grants, now).await
    }

    async fn is_young(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: GrantKey,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let store = &self.metadata_store;
        Ok(match grant {
            GrantKey::Unique { id, .. } => store.settings.may_be_in_flight(id.created_at(), now),
            GrantKey::Legacy => {
                store
                    .key_may_be_in_flight(&grant.path(namespace, digest), now)
                    .await?
            }
        })
    }

    /// Whether the bytes a grant names are not there, or not all of them.
    async fn is_lost(&self, digest: &Digest, grant: GrantKey) -> Result<bool, Error> {
        match self.blob_store.size_at(digest, grant.placement()).await {
            Ok(stored) => Ok(grant.size().is_some_and(|size| stored < size)),
            Err(RegistryError::BlobUnknown) => Ok(true),
            Err(e) => Err(e.into()),
        }
    }

    async fn remove_lost_grant(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grant: GrantKey,
    ) -> Result<(), Error> {
        match grant {
            GrantKey::Legacy => {
                self.emit(Action::RemoveBlobIndexLink {
                    namespace: namespace.clone(),
                    blob: digest.clone(),
                    link: LinkKind::Blob(digest.clone()),
                })
                .await
            }
            GrantKey::Unique { .. } => {
                let key = grant.path(namespace, digest);
                self.delete_leftover(key, "the bytes it grants are gone")
                    .await
            }
        }
    }

    /// Delete a key that nothing comes back to. One that a server deleted since
    /// the walk listed it is no defect, and the run must not report it as one.
    async fn delete_leftover(&self, key: String, reason: &'static str) -> Result<(), Error> {
        if !self.metadata_exists(&key).await? {
            return Ok(());
        }
        self.emit(Action::InPlace(InPlaceAction::DeleteLeftover {
            key,
            reason,
        }))
        .await
    }

    /// Delete the mounts that never ended, and the collector's markers of a
    /// grant that is not among `grants`, once no request can be behind them.
    async fn sweep_markers(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        entries: &[OwnEntry],
        grants: &[Grant],
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        for entry in entries {
            let key = format!("{}/{entry}", digest.own_namespace_dir(namespace));
            let (id, reason) = match entry {
                OwnEntry::Grant { .. } => continue,
                OwnEntry::Pending { .. } => (None, "the mount it announces is over"),
                OwnEntry::Condemned { id, .. } | OwnEntry::Closing(id) => {
                    (Some(*id), "the grant it marks is gone")
                }
            };
            if grants.iter().any(|grant| Some(grant.key.id()) == id) {
                continue;
            }
            let young = match entry {
                OwnEntry::Pending { id: since, .. } | OwnEntry::Condemned { nonce: since, .. } => {
                    store.settings.may_be_in_flight(since.created_at(), now)
                }
                _ => store.key_may_be_in_flight(&key, now).await?,
            };
            if !young {
                self.delete_leftover(key, reason).await?;
            }
        }
        Ok(())
    }

    /// Have the collector look at the grants that no job of its own comes back
    /// to: those nothing uses, and those it stopped closing halfway.
    async fn settle_grants(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        grants: &[Grant],
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let mut unattended = false;
        for grant in grants {
            if self.is_young(namespace, digest, grant.key, now).await? {
                continue;
            }
            match (grant.state, grant.condemned.iter().min()) {
                (GrantState::Closing, _) => {
                    let id = grant.key.id();
                    let marker = OwnEntry::Closing(id);
                    let marker = format!("{}/{marker}", digest.own_namespace_dir(namespace));
                    // Gone, it says that the close ended meanwhile.
                    if !store.key_may_be_in_flight(&marker, now).await?
                        && self.metadata_exists(&marker).await?
                    {
                        self.emit(Action::InPlace(InPlaceAction::Collect(GcJob::Close {
                            namespace: namespace.clone(),
                            digest: digest.clone(),
                            grant: id,
                        })))
                        .await?;
                    }
                }
                // Its close is due when the window ends.
                (GrantState::Condemned, Some(oldest)) => {
                    let due = oldest.created_at() + store.settings.gc_window();
                    unattended |= !store.settings.may_be_in_flight(due, now);
                }
                _ => unattended = true,
            }
        }
        if !unattended || !matches!(store.uses(namespace, digest, now).await?, Uses::Dead(_)) {
            return Ok(());
        }
        self.emit(Action::InPlace(InPlaceAction::Collect(GcJob::Evaluate {
            namespace: namespace.clone(),
            digest: digest.clone(),
        })))
        .await
    }

    /// One use of a blob: the manifest it names is stored, and has no newer use
    /// that says as much.
    pub async fn validate_use(
        &self,
        key: &str,
        namespace: &Namespace,
        digest: &Digest,
        entry: &UseEntry,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        let now = Utc::now();
        let young = |nonce: UniqueId| store.settings.may_be_in_flight(nonce.created_at(), now);
        if young(entry.nonce) {
            return Ok(());
        }
        if !store.revision_exists(namespace, &entry.manifest).await? {
            return self
                .delete_leftover(key.to_string(), "the manifest it names is not stored")
                .await;
        }
        if !self.claim(&format!("uses:{namespace}:{digest}")).await {
            return Ok(());
        }
        let mut by_manifest: HashMap<Digest, Vec<UniqueId>> = HashMap::new();
        for entry in store.list_uses(namespace, digest).await? {
            // One of a push that may still take it back keeps nothing.
            if !young(entry.nonce) {
                by_manifest
                    .entry(entry.manifest)
                    .or_default()
                    .push(entry.nonce);
            }
        }
        for (manifest, mut nonces) in by_manifest {
            nonces.sort_unstable();
            nonces.pop();
            if nonces.is_empty() || !store.revision_exists(namespace, &manifest).await? {
                continue;
            }
            for nonce in nonces {
                let entry = UseEntry {
                    manifest: manifest.clone(),
                    nonce,
                };
                self.emit(Action::InPlace(InPlaceAction::DeleteLeftover {
                    key: format!("{}/{entry}", digest.use_namespace_dir(namespace)),
                    reason: "a newer one says as much",
                }))
                .await?;
            }
        }
        Ok(())
    }

    /// Have the collector know that the stored `manifest` uses `blob`: from the
    /// use of its push, `nonce`, from a 1.14 reference, or from any other use.
    pub async fn ensure_use(
        &self,
        namespace: &Namespace,
        manifest: &Digest,
        nonce: Option<UniqueId>,
        blob: &Digest,
    ) -> Result<(), Error> {
        let store = &self.metadata_store;
        if let Some(nonce) = nonce {
            let entry = UseEntry {
                manifest: manifest.clone(),
                nonce,
            };
            let key = format!("{}/{entry}", blob.use_namespace_dir(namespace));
            if self.metadata_exists(&key).await? {
                return Ok(());
            }
        }
        let reference = LinkKind::ReferencedBy(manifest.clone());
        if self
            .metadata_exists(&blob.blob_ref_path(namespace, &reference))
            .await?
        {
            return Ok(());
        }
        // Until the collector knows the uses of the namespace, it asks the
        // manifests that no push of this layout stored.
        if nonce.is_none() && !store.uses_known(namespace).await? {
            return Ok(());
        }
        let uses = store.list_uses(namespace, blob).await?;
        if uses.iter().any(|entry| entry.manifest == *manifest) {
            return Ok(());
        }
        self.emit(Action::InPlace(InPlaceAction::RecordUse {
            namespace: namespace.clone(),
            blob: blob.clone(),
            manifest: manifest.clone(),
        }))
        .await
    }

    /// The key that says that the uses of `namespace` are known goes with the
    /// last content, as its catalog key does.
    pub async fn validate_uses_known(&self, key: &str, namespace: &Namespace) -> Result<(), Error> {
        if self
            .metadata_exists(&namespace.catalog_index_path())
            .await?
            || self.younger_than_grace(key).await?
            || self
                .metadata_store
                .holds_manifest_content(namespace)
                .await?
        {
            return Ok(());
        }
        self.delete_leftover(key.to_string(), "its namespace holds nothing any more")
            .await
    }

    /// The announcement of a deletion, which its run deletes unless it crashes.
    pub async fn validate_reclaim(&self, key: &str, entry: &ReclaimEntry) -> Result<(), Error> {
        let settings = &self.metadata_store.settings;
        if settings.may_be_in_flight(entry.nonce.created_at(), Utc::now()) {
            return Ok(());
        }
        self.delete_leftover(key.to_string(), "the deletion it announces is over")
            .await
    }

    /// Delete an undecodable session, which the sweeper cannot tell the age of.
    pub async fn validate_upload_session(&self, key: &str, id: BlobId) -> Result<(), Error> {
        match self.blob_store.in_place_session(id).await {
            Ok(_) => Ok(()),
            Err(RegistryError::Corrupt(e)) => {
                warn!("scrub: deleting the upload session '{key}': {e}");
                self.delete_corrupt(WalkedStore::Blob, key).await
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The bytes an upload wrote, when neither its session nor a grant names
    /// them. The walk may have missed their grant, which only their digest
    /// finds, so they are read in full before the collector is told of them.
    pub async fn validate_placed_data(&self, id: BlobId) -> Result<(), Error> {
        let settings = &self.metadata_store.settings;
        let blobs = self.blob_store.object_store();
        if settings.may_be_in_flight(id.created_at(), Utc::now())
            || self.is_witnessed(id).await
            || blobs
                .exists(&id.session_path())
                .await
                .map_err(RegistryError::from)?
        {
            return Ok(());
        }
        let reader = match blobs.get_stream(&id.data_path(), None).await {
            Ok((reader, _)) => reader,
            Err(StorageError::NotFound) => return Ok(()),
            Err(e) => return Err(RegistryError::from(e).into()),
        };
        let mut reader = HashingReader::new(reader, Hasher::new());
        copy(&mut reader, &mut sink())
            .await
            .map_err(RegistryError::from)?;
        let hasher = reader.into_hasher();
        for &algorithm in Algorithm::supported_algorithms() {
            let digest = hasher.digest(algorithm)?;
            if self.is_granted(&digest, Placement::Id(id)).await? {
                return Ok(());
            }
        }
        self.emit(Action::InPlace(InPlaceAction::Collect(GcJob::Bytes {
            digest: hasher.digest(Algorithm::Sha256)?,
            placement: Placement::Id(id),
        })))
        .await
    }

    /// Whether a grant names the bytes of `digest` at `placement`, or a mount
    /// is about to.
    pub async fn is_granted(&self, digest: &Digest, placement: Placement) -> Result<bool, Error> {
        let dir = digest.own_dir();
        let mut keys = self.metadata_store.object_store().list_in_order(&dir);
        while let Some(key) = keys.try_next().await.map_err(RegistryError::from)? {
            if let Some((
                _,
                OwnEntry::Grant { placement: at, .. } | OwnEntry::Pending { placement: at, .. },
            )) = parse_holder_key(&key)
                && at == placement
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
