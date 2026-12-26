//! Which manifests of a namespace use a blob: one key per push, blob and
//! manifest under [`DigestExt::use_namespace_dir`], beside the reference 1.14
//! wrote. A use only keeps a grant; it never gives read access.

use std::future::ready;
use std::pin::pin;
use std::slice;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};
use tokio::try_join;

use angos_oci::{Digest, Namespace};
use angos_storage::Error as StorageError;

use crate::registry::Error;
use crate::registry::keys::{DigestExt, NamespaceExt, UniqueId, UseEntry};
use crate::registry::metadata_store::{LinkKind, MetadataStore};

/// What stands behind a namespace's uses of one blob.
#[derive(Debug, Eq, PartialEq)]
pub enum Uses {
    /// A stored manifest names the blob.
    Recorded,
    /// No stored manifest does, but a push about to store one may be running.
    Young,
    /// Nothing does: these keys outlived their manifests, or their pushes.
    Dead(Vec<UseEntry>),
}

impl MetadataStore {
    /// What stands behind `namespace`'s uses of `digest`, as listed now. Each
    /// is looked at as it is listed, and the first stored manifest settles it:
    /// thousands that are gone may have named the blob too.
    pub async fn uses(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<Uses, Error> {
        let at_once = self.settings.reference_write_concurrency.get();

        let dir = digest.use_namespace_dir(namespace);
        let named = self
            .use_entries(&dir)
            .map_ok(|entry| async move {
                let recorded = self.revision_exists(namespace, &entry.manifest).await?;
                let announced = entry.nonce.created_at();
                let young = self.settings.may_be_in_flight(announced, now);
                Ok((recorded, young, Some(entry)))
            })
            .try_buffer_unordered(at_once);

        let dir = digest.blob_ref_namespace_dir(namespace);
        let referring = self
            .object
            .list_all(&dir)
            .map_err(Error::from)
            .try_filter_map(|name| {
                let link = digest.parse_blob_ref_entry(&name);
                ready(Ok(
                    link.filter(|link| matches!(link, LinkKind::ReferencedBy(_)))
                ))
            })
            .map_ok(|link| async move {
                let key = digest.blob_ref_path(namespace, &link);
                let (recorded, young) = try_join!(
                    self.reference_backed(namespace, &link, digest),
                    self.key_may_be_in_flight(&key, now),
                )?;
                Ok((recorded, young, None))
            })
            .try_buffer_unordered(at_once);

        let mut uses = pin!(stream::select(named, referring));
        let (mut young, mut young_reference, mut entries) = (false, false, Vec::new());
        while let Some((recorded, fresh, entry)) = uses.try_next().await? {
            if recorded {
                return Ok(Uses::Recorded);
            }
            match entry {
                Some(entry) => {
                    young |= fresh;
                    entries.push(entry);
                }
                None => young_reference |= fresh,
            }
        }

        // A push of this layout announces a use before it writes a reference, and
        // none of the former one runs any more once the collector does.
        young |= young_reference && !self.collects().await?;
        Ok(if young {
            Uses::Young
        } else {
            Uses::Dead(entries)
        })
    }

    /// The uses among the keys of `dir`, a [`DigestExt::use_namespace_dir`].
    fn use_entries<'a>(&'a self, dir: &'a str) -> impl Stream<Item = Result<UseEntry, Error>> + 'a {
        self.object
            .list_all(dir)
            .map_err(Error::from)
            .try_filter_map(|name| ready(Ok(name.parse().ok())))
    }

    /// The uses `namespace` has of `digest`, whatever stands behind them, 1.14's
    /// references aside.
    pub async fn list_uses(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<Vec<UseEntry>, Error> {
        self.use_entries(&digest.use_namespace_dir(namespace))
            .try_collect()
            .await
    }

    /// Announce that `manifest` uses `digest`, under the nonce of its push.
    pub async fn put_use(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        entry: &UseEntry,
    ) -> Result<(), Error> {
        let key = format!("{}/{entry}", digest.use_namespace_dir(namespace));
        self.object.put(&key, Bytes::new()).await?;
        Ok(())
    }

    /// Give `manifest`, stored under the former layout, a use of `digest`
    /// unless some key already tells of one that stays. That layout left a
    /// manifest without a reference to a blob its namespace did not hold yet.
    ///
    /// A use rather than the missing reference: the reference would let the
    /// namespace read the blob, which is what the push was refused. And beside
    /// one that is young, for it may be that of a push of the same manifest,
    /// which takes it back if it is refused.
    pub async fn recover_use(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        manifest: &Digest,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        let reference = LinkKind::ReferencedBy(manifest.clone());
        let stays = |entry: UseEntry| {
            let announced = entry.nonce.created_at();
            entry.manifest == *manifest && !self.settings.may_be_in_flight(announced, now)
        };
        let known = self
            .object
            .exists(&digest.blob_ref_path(namespace, &reference))
            .await?
            || self
                .use_entries(&digest.use_namespace_dir(namespace))
                .try_any(|entry| ready(stays(entry)))
                .await?;
        if known {
            return Ok(());
        }
        let entry = UseEntry {
            manifest: manifest.clone(),
            nonce: UniqueId::generate(),
        };
        self.put_use(namespace, digest, &entry).await
    }

    /// Whether every manifest of `namespace` has keys telling what it uses.
    /// Until then a blob without one may have a use all the same.
    pub async fn uses_known(&self, namespace: &Namespace) -> Result<bool, Error> {
        Ok(self.object.exists(&namespace.uses_known_path()).await?)
    }

    pub async fn set_uses_known(&self, namespace: &Namespace) -> Result<(), Error> {
        self.object
            .put(&namespace.uses_known_path(), Bytes::new())
            .await?;
        Ok(())
    }

    pub async fn revision_exists(
        &self,
        namespace: &Namespace,
        manifest: &Digest,
    ) -> Result<bool, Error> {
        Ok(self
            .object
            .exists(&namespace.revision_record_path(manifest))
            .await?)
    }

    /// Whether the request that wrote `key` may still be running. A key with
    /// no timestamp never counts in favour of a deletion.
    pub async fn key_may_be_in_flight(&self, key: &str, now: DateTime<Utc>) -> Result<bool, Error> {
        match self.object.head(key).await {
            Ok(meta) => Ok(meta
                .last_modified
                .is_none_or(|modified| self.settings.may_be_in_flight(modified, now))),
            Err(StorageError::NotFound) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete uses nothing stands behind. Each key is its push's own, so no
    /// later use can be among them.
    pub async fn delete_uses(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        uses: &[UseEntry],
    ) -> Result<(), Error> {
        let dir = digest.use_namespace_dir(namespace);
        let deletes: Vec<_> = uses
            .iter()
            .map(|entry| {
                let key = format!("{dir}/{entry}");
                async move { self.object.delete(&key).await.map_err(Error::from) }
            })
            .collect();
        stream::iter(deletes)
            .buffer_unordered(self.settings.reference_write_concurrency.get())
            .try_collect()
            .await
    }

    /// Delete the uses that one push of a manifest, which `entry` names, wrote
    /// of `blobs`.
    pub async fn delete_uses_of(
        &self,
        namespace: &Namespace,
        blobs: &[Digest],
        entry: &UseEntry,
    ) -> Result<(), Error> {
        let deletes: Vec<_> = blobs
            .iter()
            .map(|blob| self.delete_uses(namespace, blob, slice::from_ref(entry)))
            .collect();
        stream::iter(deletes)
            .buffer_unordered(self.settings.reference_write_concurrency.get())
            .try_collect()
            .await
    }
}
