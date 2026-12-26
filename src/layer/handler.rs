//! The layer index job handler: walks a layer's tar stream and stores its
//! listing.

use std::io::{Error as IoError, Read};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::runtime::Handle;
use tokio::task::spawn_blocking;
use tokio_util::io::SyncIoBridge;
use tracing::{debug, info};

use angos_extension_service::LayerListing;
use angos_inflate::Checkpoint;
use angos_oci::Digest;

use crate::jobs::store::{Error, JobEnvelope, JobHandler};
use crate::layer::{
    CHUNK_ENTRIES, Checkpoints, INDEX_LAYER_KIND, IndexLayerPayload, IndexLimits, Indexed, Listing,
    index_stream,
};
use crate::registry::Error as RegistryError;
use crate::registry::blob_store::BlobStore;
use crate::registry::holding::{Hold, any_grant};
use crate::registry::layers::encode;
use crate::registry::metadata_store::MetadataStore;

pub struct IndexLayerJobHandler {
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    limits: IndexLimits,
}

impl IndexLayerJobHandler {
    pub fn new(
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        limits: IndexLimits,
    ) -> Self {
        Self {
            blob_store,
            metadata_store,
            limits,
        }
    }

    /// Indexes the layer unless a current listing or a refusal already
    /// exists, or again when `force`; a layer whose bytes are gone has nothing
    /// to index and the job is done.
    pub async fn index(&self, digest: &Digest, force: bool) -> Result<(), Error> {
        if !force {
            let indexed = match self.metadata_store.read_listing(digest).await? {
                Some(Indexed::Listing(listing)) => {
                    !listing.is_outdated() && self.metadata_store.has_listing_body(digest).await?
                }
                Some(Indexed::Unindexable { .. }) => true,
                None => false,
            };
            if indexed {
                return Ok(());
            }
        }
        // The listing is one for every namespace that holds the layer.
        let granted = any_grant(&self.metadata_store, None, digest).await?;
        let hold = granted.map_or(Hold::References, |(_, grant)| Hold::Grant(grant.key));
        let (placement, size) = (hold.placement(), hold.size());
        let opened = self
            .blob_store
            .reader_at(digest, placement, size, None)
            .await;
        let (reader, _) = match opened {
            Ok(reader) => reader,
            Err(RegistryError::BlobUnknown) => {
                debug!("Index of {digest} skipped: the layer is gone");
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };
        let limits = self.limits;
        // Each chunk is stored as the walk passes it, so a layer's checkpoints
        // never sit in memory whole.
        let (runtime, store, layer) = (
            Handle::current(),
            self.metadata_store.clone(),
            digest.clone(),
        );
        let store_chunk = move |chunk: usize, checkpoints: Vec<Checkpoint>| {
            let checkpoints = Checkpoints::from_inflater(checkpoints);
            runtime
                .block_on(store.put_checkpoints(&layer, chunk, &checkpoints))
                .map_err(IoError::other)
        };
        let walked = spawn_blocking(move || {
            index_stream(Stored(SyncIoBridge::new(reader)), limits, store_chunk)
        })
        .await
        .map_err(|e| Error::Execution(format!("index task failed: {e}")))?;
        let (listing, entries) = match walked {
            Ok(walked) => walked,
            Err(e) => match e.downcast::<RegistryError>() {
                // Storage failed, which a retry may clear.
                Ok(e) => {
                    return Err(Error::Execution(format!(
                        "indexing layer {digest} failed: {e}"
                    )));
                }
                // The same bytes fail the same way on every attempt: recorded,
                // so asking for the listing answers why instead of indexing again.
                Err(e) => {
                    let refusal = Indexed::Unindexable {
                        reason: e.to_string(),
                        former: Listing::default(),
                    };
                    self.metadata_store.put_listing(digest, &refusal).await?;
                    return Err(Error::Terminal(format!(
                        "layer {digest} cannot be indexed: {e}"
                    )));
                }
            },
        };
        for (chunk, entries) in entries.chunks(CHUNK_ENTRIES).enumerate() {
            self.metadata_store
                .put_entries(digest, chunk, entries)
                .await?;
        }
        let (count, checkpoints) = (entries.len(), listing.checkpoints.len());
        // The entries endpoint serves this body as it is, rather than encoding
        // every chunk again per request.
        let served = LayerListing {
            refreshing: false,
            compressed: listing.compressed,
            uncompressed_size: listing.uncompressed_size,
            entries,
        };
        let body = spawn_blocking(move || encode(&served, true))
            .await
            .map_err(|e| Error::Execution(format!("listing encode task failed: {e}")))??;
        self.metadata_store.put_listing_body(digest, body).await?;
        self.metadata_store
            .put_listing(digest, &Indexed::Listing(listing))
            .await?;
        info!("Indexed layer {digest}: {count} entries, {checkpoints} checkpoint chunks");
        Ok(())
    }
}

/// The layer's bytes as storage serves them, a read error wrapped as the
/// registry error it is, so it is told from a fault in the bytes.
struct Stored<R>(R);

impl<R: Read> Read for Stored<R> {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, IoError> {
        self.0
            .read(buf)
            .map_err(|e| IoError::new(e.kind(), RegistryError::from(e)))
    }
}

#[async_trait]
impl JobHandler for IndexLayerJobHandler {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), Error> {
        let payload: IndexLayerPayload = envelope.payload(&[INDEX_LAYER_KIND])?;
        self.index(&payload.digest, payload.force).await
    }
}
