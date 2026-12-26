//! Pull-through cache-fill: durable jobs that fetch upstream blobs into the
//! local blob store and grant the pulling namespace a reference. Bytes and
//! grants land on their own stores, so the fill must stay idempotent under the
//! at-least-once queue contract. Distinct from `angos_cache`, the TTL
//! key-value cache backend.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::warn;

use angos_oci::{Digest, Namespace};

use crate::event_webhook::dispatcher::EventDispatcher;
use crate::event_webhook::event::{Event, EventActor, EventSubject};
use crate::jobs::Queue;
use crate::jobs::store::{Error, JobEnvelope, JobHandler};
use crate::registry::Error as RegistryError;
use crate::registry::blob::cache_blob;
use crate::registry::blob_store::BlobStore;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;

pub const CACHE_FETCH_BLOB_KIND: &str = "cache.fetch_blob";

/// Internal-process name stamped on the events cache fills emit.
pub const CACHE_ACTOR: &str = "cache";

/// JSON payload for a [`CACHE_FETCH_BLOB_KIND`] job on the `cache` queue.
#[derive(Debug, Serialize, Deserialize)]
pub struct CacheFetchBlobPayload {
    pub namespace: Namespace,
    pub digest: Digest,
}

/// Builds a [`JobEnvelope`] for a cache-fill job, keyed on
/// `{Queue::Cache}.{namespace}:{digest}` so identical pending fills coalesce.
///
/// # Errors
///
/// Returns an [`Error`] when the lock key is invalid or the payload cannot be
/// serialized.
pub fn build_envelope(namespace: &Namespace, digest: &Digest) -> Result<JobEnvelope, Error> {
    let payload = CacheFetchBlobPayload {
        namespace: namespace.clone(),
        digest: digest.clone(),
    };
    JobEnvelope::try_new(
        Queue::Cache,
        CACHE_FETCH_BLOB_KIND,
        &format!("{}.{namespace}:{digest}", Queue::Cache),
        &payload,
    )
}

pub struct CacheFillJobHandler {
    resolver: Arc<RepositoryResolver>,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    event_dispatcher: Option<Arc<EventDispatcher>>,
    /// A fill the upstream declares longer is refused unread.
    max_blob_size: u64,
}

impl CacheFillJobHandler {
    #[must_use]
    pub fn new(
        resolver: Arc<RepositoryResolver>,
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        event_dispatcher: Option<Arc<EventDispatcher>>,
        max_blob_size: u64,
    ) -> Self {
        Self {
            resolver,
            blob_store,
            metadata_store,
            event_dispatcher,
            max_blob_size,
        }
    }

    /// Cache-fill a blob for a pull-through namespace: fetches it from the
    /// upstream, verifies it and grants the namespace a reference. The
    /// `blob.push` emission is best effort, since a delivery failure must not
    /// re-run an idempotent fill.
    async fn fill(&self, namespace: &Namespace, digest: &Digest) -> Result<(), RegistryError> {
        let repository = self.resolver.resolve(namespace);
        let repository_name = repository.map_or_default(|r| r.name.to_string());
        let event = Event::new(
            EventSubject::BlobPush {
                digest: digest.clone(),
            },
            namespace,
            &repository_name,
            Some(&EventActor::internal(CACHE_ACTOR)),
        );
        if let Some(dispatcher) = &self.event_dispatcher
            && let Err(error) = dispatcher.dispatch(&event).await
        {
            warn!("Cache-fill event delivery failed: {error}");
        }

        let repository = repository.ok_or(RegistryError::NameUnknown)?;
        if !repository.is_pull_through() {
            return Err(RegistryError::Internal(
                "repository is not a pull-through proxy".to_string(),
            ));
        }

        // Even when the bytes are already stored, only the upstream's own copy
        // proves the namespace may read them; `cache_blob` drops the duplicate.
        let fetched = repository.get_blob(&[], namespace, digest, None).await?;
        if fetched.length > self.max_blob_size {
            return Err(RegistryError::BlobBodyTooLarge {
                limit: usize::try_from(self.max_blob_size).unwrap_or(usize::MAX),
            });
        }
        cache_blob(
            &self.blob_store,
            &self.metadata_store,
            namespace,
            digest,
            fetched.reader,
            fetched.length,
        )
        .await
    }
}

#[async_trait]
impl JobHandler for CacheFillJobHandler {
    async fn execute(&self, envelope: &JobEnvelope) -> Result<(), Error> {
        let payload: CacheFetchBlobPayload = envelope.payload(&[CACHE_FETCH_BLOB_KIND])?;
        Ok(self.fill(&payload.namespace, &payload.digest).await?)
    }
}

#[cfg(test)]
mod tests;
