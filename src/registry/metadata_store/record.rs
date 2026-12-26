//! Revision and referrer records.
//!
//! A stored manifest is one record at [`NamespaceExt::revision_record_path`]
//! whose existence makes the digest resolvable; a referrer is one record per
//! (subject, referrer) whose body is the referring manifest's descriptor.

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use angos_oci::{Descriptor, Digest, MediaType, Namespace};
use angos_storage::Error as StorageError;

use crate::registry::Error;
use crate::registry::keys::{NamespaceExt, UniqueId};
use crate::registry::metadata_store::{LinkMetadata, MetadataStore, stored_media_type};

/// The stored body of a revision record. A re-push of a stored digest changes
/// nothing of it but, in the in-place layout, its nonce.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RevisionRecord {
    #[serde(
        default,
        deserialize_with = "stored_media_type",
        skip_serializing_if = "Option::is_none"
    )]
    pub media_type: Option<MediaType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    /// The manifest's exact bytes; `None` for a record an angos before 1.15
    /// wrote, whose manifest is read from the blob store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// Drawn by the push that wrote the record, and named by the use keys it
    /// wrote. `None` under the former layout, whose references say as much.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<UniqueId>,
}

impl MetadataStore {
    /// Write the revision record with one create-if-absent, returning whether
    /// it was created. A replicated write stamps its author's time, anything
    /// else this replica's clock. `body` is the manifest, which 1.14 ignores.
    pub async fn put_revision(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        media_type: Option<MediaType>,
        authored_at: Option<DateTime<Utc>>,
        body: Option<String>,
    ) -> Result<bool, Error> {
        let record = serde_json::to_vec(&RevisionRecord {
            media_type,
            created_at: Some(authored_at.unwrap_or_else(Utc::now)),
            body,
            nonce: None,
        })?;
        let created = self
            .object_store()
            .create_if_absent(&namespace.revision_record_path(digest), Bytes::from(record))
            .await?;
        if created {
            self.index_namespace(namespace).await;
        }
        Ok(created)
    }

    /// Write the revision record over the one a former push may have left: a
    /// record names the uses of one push alone.
    pub async fn overwrite_revision(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        record: &RevisionRecord,
    ) -> Result<(), Error> {
        let body = Bytes::from(serde_json::to_vec(record)?);
        self.object_store()
            .put(&namespace.revision_record_path(digest), body)
            .await?;
        Ok(())
    }

    /// Write the referrer record with one create-if-absent. The body is the
    /// referring manifest's descriptor, or an empty object when the push
    /// carried none (the listing needs only the key).
    pub async fn put_referrer(
        &self,
        namespace: &Namespace,
        subject: &Digest,
        referrer: &Digest,
        descriptor: Option<&Descriptor>,
    ) -> Result<(), Error> {
        let body = match descriptor {
            Some(descriptor) => serde_json::to_vec(descriptor)?,
            None => b"{}".to_vec(),
        };
        self.object_store()
            .create_if_absent(
                &namespace.referrer_record_path(subject, referrer),
                Bytes::from(body),
            )
            .await?;
        Ok(())
    }

    /// Delete the referrer record; a record already gone is a no-op.
    pub async fn delete_referrer(
        &self,
        namespace: &Namespace,
        subject: &Digest,
        referrer: &Digest,
    ) -> Result<(), Error> {
        self.object_store()
            .delete(&namespace.referrer_record_path(subject, referrer))
            .await?;
        Ok(())
    }

    /// Delete the revision record; a record already gone is a no-op.
    pub async fn delete_revision(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<(), Error> {
        self.object_store()
            .delete(&namespace.revision_record_path(digest))
            .await?;
        Ok(())
    }

    /// Resolve a manifest revision to link-shaped metadata.
    pub async fn resolve_revision(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<LinkMetadata, Error> {
        let record = self.revision_record(namespace, digest).await?;
        let record = record.ok_or(Error::NotFound)?;
        Ok(LinkMetadata {
            target: digest.clone(),
            created_at: record.created_at,
            media_type: record.media_type,
            descriptor: None,
        })
    }

    /// The record of a manifest revision, or `None` when it is not stored.
    pub async fn revision_record(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<Option<RevisionRecord>, Error> {
        let key = namespace.revision_record_path(digest);
        let body = match self.object_store().get(&key).await {
            Ok(body) => body,
            Err(StorageError::NotFound) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let record: RevisionRecord = serde_json::from_slice(&body)
            .map_err(|e| Error::Corrupt(format!("revision record {key}: {e}")))?;
        if record.nonce.is_some() {
            self.met_in_place_layout();
        }
        Ok(Some(record))
    }

    /// Resolve a referrer back-link to its stored descriptor.
    pub async fn resolve_referrer(
        &self,
        namespace: &Namespace,
        subject: &Digest,
        referrer: &Digest,
    ) -> Result<LinkMetadata, Error> {
        let key = namespace.referrer_record_path(subject, referrer);
        match self.object_store().get(&key).await {
            Ok(body) => Ok(LinkMetadata {
                target: referrer.clone(),
                created_at: None,
                media_type: None,
                descriptor: serde_json::from_slice::<Descriptor>(&body).ok(),
            }),
            Err(StorageError::NotFound) => Err(Error::NotFound),
            Err(e) => Err(e.into()),
        }
    }
}
