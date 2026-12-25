//! A layer's stored listing: its entries in chunks sorted by path, its inflate
//! checkpoints in chunks, the gzipped JSON the entries endpoint serves, and
//! the `listing` object whose presence marks the layer indexed.

use bytes::Bytes;
use serde::de::DeserializeOwned;
use tokio::task::spawn_blocking;

use angos_extension_service::LayerEntry;
use angos_oci::Digest;
use angos_storage::{BoxedReader, Error as StorageError};

use crate::layer::{Checkpoints, Indexed};
use crate::registry::Error;
use crate::registry::keys::DigestExt;
use crate::registry::metadata_store::MetadataStore;

impl MetadataStore {
    /// A layer's listing; `None` when it was never indexed.
    pub async fn read_listing(&self, digest: &Digest) -> Result<Option<Indexed>, Error> {
        match self.object_store().get(&digest.layer_listing_path()).await {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Chunk `chunk` of a layer's entries.
    pub async fn read_entries(
        &self,
        digest: &Digest,
        chunk: usize,
    ) -> Result<Vec<LayerEntry>, Error> {
        let bytes = self
            .object_store()
            .get(&digest.layer_entries_chunk_path(chunk))
            .await?;
        decode(bytes).await
    }

    /// Chunk `chunk` of a layer's checkpoints, empty when none was stored.
    pub async fn read_checkpoints(
        &self,
        digest: &Digest,
        chunk: usize,
    ) -> Result<Checkpoints, Error> {
        match self
            .object_store()
            .get(&digest.layer_checkpoints_path(chunk))
            .await
        {
            Ok(bytes) => decode(bytes).await,
            Err(StorageError::NotFound) => Ok(Checkpoints::default()),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn put_entries(
        &self,
        digest: &Digest,
        chunk: usize,
        entries: &[LayerEntry],
    ) -> Result<(), Error> {
        let body = Bytes::from(serde_json::to_vec(entries)?);
        self.object_store()
            .put(&digest.layer_entries_chunk_path(chunk), body)
            .await?;
        Ok(())
    }

    pub async fn put_checkpoints(
        &self,
        digest: &Digest,
        chunk: usize,
        checkpoints: &Checkpoints,
    ) -> Result<(), Error> {
        let body = Bytes::from(serde_json::to_vec(checkpoints)?);
        self.object_store()
            .put(&digest.layer_checkpoints_path(chunk), body)
            .await?;
        Ok(())
    }

    /// The entries endpoint's gzipped JSON and its size. `None` when it is
    /// gone: a scrub of 1.14, which does not know it, moves it away.
    pub async fn read_listing_body(
        &self,
        digest: &Digest,
    ) -> Result<Option<(BoxedReader, u64)>, Error> {
        match self
            .object_store()
            .get_stream(&digest.layer_listing_body_path(), None)
            .await
        {
            Ok(body) => Ok(Some(body)),
            Err(StorageError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn has_listing_body(&self, digest: &Digest) -> Result<bool, Error> {
        Ok(self
            .object_store()
            .exists(&digest.layer_listing_body_path())
            .await?)
    }

    pub async fn put_listing_body(&self, digest: &Digest, body: Vec<u8>) -> Result<(), Error> {
        self.object_store()
            .put(&digest.layer_listing_body_path(), Bytes::from(body))
            .await?;
        Ok(())
    }

    /// Written after the chunks it describes: its presence is what marks the
    /// layer indexed.
    pub async fn put_listing(&self, digest: &Digest, listing: &Indexed) -> Result<(), Error> {
        let body = Bytes::from(serde_json::to_vec(listing)?);
        self.object_store()
            .put(&digest.layer_listing_path(), body)
            .await?;
        Ok(())
    }

    /// Delete a layer's listing with all its chunks.
    pub async fn delete_listing(&self, digest: &Digest) -> Result<(), Error> {
        self.object_store()
            .delete_prefix(&digest.layer_dir())
            .await?;
        Ok(())
    }
}

/// Decodes a stored chunk off the async threads: each runs to a megabyte of
/// JSON, and the entries endpoint decodes every chunk of a layer.
async fn decode<T>(bytes: Vec<u8>) -> Result<T, Error>
where
    T: DeserializeOwned + Send + 'static,
{
    spawn_blocking(move || serde_json::from_slice(&bytes))
        .await
        .map_err(|e| Error::Internal(e.to_string()))?
        .map_err(Error::from)
}
