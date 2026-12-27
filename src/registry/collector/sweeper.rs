//! The end of upload sessions, which no request deletes but a cancel: a client
//! that lost the answer to its closing request may ask again, and one that goes
//! away says nothing.

use chrono::{DateTime, Utc};
use futures_util::stream::{self, StreamExt};
use tracing::warn;

use angos_oci::{Digest, Namespace};
use angos_storage::UploadTarget;

use super::{CONCURRENCY, Collector, GcJob, Holders};
use crate::metrics_provider::metrics_provider;
use crate::registry::Error;
use crate::registry::keys::{BlobId, Placement, UP_ROOT, UniqueId};

impl Collector {
    /// End the uploads that no request can go on with, and answer how many: an
    /// abandoned one goes with its bytes, and what a finished one stored is
    /// evaluated, for a manifest may never have followed.
    pub async fn sweep_sessions(&self, now: DateTime<Utc>) -> Result<u64, Error> {
        // A request refuses a session idle for one window, and may run for
        // another. The third is for the clocks.
        let settled = now - self.metadata_store.settings.request_window() * 3;
        let mut swept = 0;
        let mut token = None;
        loop {
            let object = self.blob_store.object_store();
            let root = format!("{UP_ROOT}/");
            let page = object.list_children(&root, 1000, token, None).await?;
            let mut old = Vec::new();
            let mut reached_young = false;
            for name in &page.sub_prefixes {
                // A directory that names no upload is scrub's to quarantine.
                let Ok(id) = name.parse::<UniqueId>() else {
                    continue;
                };
                // An id begins with its time, so all that follow are younger.
                if id.created_at() >= settled {
                    reached_young = true;
                    break;
                }
                old.push(self.sweep_session(BlobId::from(id), settled, now));
            }
            let mut sweeps = stream::iter(old).buffer_unordered(CONCURRENCY);
            while let Some(result) = sweeps.next().await {
                match result {
                    Ok(true) => {
                        swept += 1;
                        metrics_provider().gc_swept_sessions_total.inc();
                    }
                    Ok(false) => {}
                    // The others may be fine, and this one comes again.
                    Err(e) => warn!("Failed to sweep an upload session: {e}"),
                }
            }
            token = page.next_token;
            if reached_young || token.is_none() {
                return Ok(swept);
            }
        }
    }

    /// End upload `id`, unless a request was at work on it after `settled`.
    async fn sweep_session(
        &self,
        id: BlobId,
        settled: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let object = self.blob_store.object_store();
        let session = match self.blob_store.in_place_session(id).await? {
            // A crash of the machine may take it, but not what closed the upload.
            None => self.blob_store.closed_session(id).await?,
            stored => stored,
        };
        if let Some(session) = session {
            if session.last_activity >= settled {
                return Ok(false);
            }
            let (key, scratch) = (id.data_path(), id.scratch_dir());
            let target = UploadTarget {
                key: &key,
                scratch: &scratch,
            };
            let mut named = session.digest;
            if named.is_none() {
                let closed = self.blob_store.closed_session(id).await?;
                named = closed.and_then(|closed| closed.digest);
            }
            if let Some(digest) = named {
                let namespace = &session.namespace;
                self.settle_upload(namespace, &digest, id, now).await?;
            } else {
                object.discard_upload(target).await?;
            }
        }
        object.delete_prefix(&id.upload_dir()).await?;
        Ok(true)
    }

    /// Queue what may take back what upload `id` stored.
    async fn settle_upload(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        id: BlobId,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        // Always, for its grant may be on the bytes of another upload.
        let evaluate = GcJob::evaluate(namespace, digest);
        self.run_at(&evaluate, now).await?;
        let placement = Placement::Id(id);
        if self.granted_holders(digest, Some(placement), now).await? != Holders::Some {
            let bytes = GcJob::bytes(digest, placement);
            self.run_after_requests(&bytes, now).await?;
        }
        Ok(())
    }
}
