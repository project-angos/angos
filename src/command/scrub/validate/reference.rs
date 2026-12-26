//! Blob-index reference validation: each `v2/ref/` key is probed against the
//! link backing it. Runs after the link pass, so every grant a manifest implies
//! has been re-issued before entries are pruned against the links.

use tracing::{debug, warn};

use angos_oci::{Digest, Namespace};

use crate::command::maintenance::Error;
use crate::command::maintenance::action::Action;
use crate::command::scrub::validate::Validator;
use crate::registry::Error as RegistryError;
use crate::registry::metadata_store::LinkKind;

impl Validator {
    /// Validate one reference key of `digest`'s blob index: the link that
    /// backs it must still exist, or the key is removed.
    pub async fn validate_ref(
        &self,
        key: &str,
        digest: &Digest,
        namespace_raw: &str,
        link: LinkKind,
    ) -> Result<(), Error> {
        let Ok(namespace) = Namespace::try_new(namespace_raw) else {
            warn!("scrub: reference key '{key}' names invalid namespace '{namespace_raw}'");
            return Ok(());
        };
        if matches!(link, LinkKind::Blob(_)) && self.metadata_store.switched().await {
            self.witness(digest).await;
            return self.validate_holds(&namespace, digest).await;
        }
        let dangling = self.ref_dangling(key, digest, &namespace, &link).await;
        // Witness for blob GC, an enumeration independent of the per-blob
        // listing, of every key this walk leaves in place.
        if !matches!(dangling, Ok(true)) {
            self.witness(digest).await;
            return dangling.map(|_| ());
        }
        self.emit(Action::RemoveBlobIndexLink {
            namespace,
            blob: digest.clone(),
            link,
        })
        .await
    }

    /// Whether the reference key is dangling and may be removed: its blob has
    /// bytes, it is no ownership key, and its backing is confirmed dead twice.
    async fn ref_dangling(
        &self,
        key: &str,
        digest: &Digest,
        namespace: &Namespace,
        link: &LinkKind,
    ) -> Result<bool, Error> {
        match self.blob_store.size(digest).await {
            Ok(_) => {}
            // Usual in a store that keeps blobs in place: the collector deletes
            // bytes and leaves their references. Whether a manifest backs the key
            // decides.
            Err(RegistryError::BlobUnknown) if self.metadata_store.switched().await => {}
            Err(RegistryError::BlobUnknown | RegistryError::NotFound) => {
                // Normal for an in-flight upload or a lazily filled cache
                // entry; the age-gated purge is prune's job.
                debug!("scrub: reference key '{key}' references byteless blob '{digest}'");
                return Ok(false);
            }
            Err(e) => return Err(e.into()),
        }

        // The blob's own ownership key carries the grant itself.
        if matches!(link, LinkKind::Blob(_)) {
            return Ok(false);
        }
        // A key younger than the grace period may belong to a push between its
        // reference wave and its commit, whose backing does not exist yet. A
        // gone key reads as not-young, and the reverify below sees its absence.
        if self.younger_than_grace(key).await? {
            return Ok(false);
        }
        // Only a confirmed-dead backing justifies removing the key; a transient
        // read error must not.
        if self
            .metadata_store
            .reference_backed(namespace, link, digest)
            .await?
        {
            return Ok(false);
        }
        // Re-observed: the key must still exist while its backing is still dead.
        if !self.metadata_exists(key).await? {
            return Ok(false);
        }
        Ok(!self
            .metadata_store
            .reference_backed(namespace, link, digest)
            .await?)
    }
}
