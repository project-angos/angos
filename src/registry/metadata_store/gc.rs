//! The blob-reclamation marker protocol: the one place a writer and the
//! collector must agree, with no lock.
//!
//! A collector about to delete blob data publishes a [`GcRun`] whose key and
//! body both name its digest range, re-reads that marker before the
//! irreversible delete, and expires it afterwards; a writer that has just
//! written reference keys lists `v2/gc/` once and backs off on an unexpired
//! run covering one of its digests, writing its keys again if it waited the run
//! out. Either the writer's reference completed before the collector's liveness
//! listing (the key is younger than the grace period, so the blob reads live),
//! or it completed after, in which case the marker was still visible to the
//! writer's check.
//!
//! That last part is why a finished run expires its marker instead of removing
//! it at once: a writer whose reference landed after the run's last liveness
//! listing would otherwise find nothing and write onto reclaimed bytes. The
//! expiry also stops a crashed collector from wedging writers, since a live one
//! fences itself by refreshing before each delete.
//!
//! The process that released a marker deletes it once the linger has passed;
//! [`MetadataStore::gc_reap_expired`] collects what one that stopped first
//! left behind.

use std::time::{Duration as StdDuration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tokio::spawn;
use tokio::time::sleep;
use uuid::Uuid;

use angos_backoff::Backoff;
use angos_oci::Digest;
use angos_storage::Error as StorageError;

use crate::registry::Error;
use crate::registry::keys::{GC_ROOT, gc_run_name, parse_gc_run_name};
use crate::registry::metadata_store::MetadataStore;

/// Attempts and jittered backoff for a writer waiting out a collector run; a
/// run only covers one batch, so the wait is short.
const WRITER_BACKOFF_ATTEMPTS: u32 = 5;
const WRITER_BACKOFF: Backoff =
    Backoff::exponential(StdDuration::from_millis(50), StdDuration::from_millis(800)).with_jitter();

/// One collector run's published claim over an inclusive digest range.
/// `Digest` ordering matches the lexical order of its `algo:hash` string, so
/// the range covers exactly the stored keys between its bounds.
#[derive(Debug, Serialize, Deserialize)]
struct GcRun {
    start: Digest,
    end: Digest,
    expires_at: DateTime<Utc>,
    instance: String,
}

/// A held claim: the marker key plus the token that proves ownership on
/// refresh.
pub struct GcClaim {
    key: String,
    instance: String,
    start: Digest,
    end: Digest,
}

impl MetadataStore {
    /// Writer-side wait: brief backoff while an unexpired collector run
    /// covers any of `digests`. `false` means still covered after the budget,
    /// so the caller must treat the blobs as being reclaimed.
    pub async fn gc_clear(&self, digests: &[&Digest]) -> Result<bool, Error> {
        for attempt in 0..WRITER_BACKOFF_ATTEMPTS {
            if !self.gc_blocked(digests).await? {
                return Ok(true);
            }
            sleep(WRITER_BACKOFF.delay(attempt)).await;
        }
        Ok(false)
    }

    /// Wait for the runs covering `digests` to expire, for as long as a
    /// released marker lingers and then one [`Self::gc_clear`] more. A run may
    /// have swept keys written before the wait, so the caller writes them again.
    pub async fn gc_wait_out(&self, digests: &[&Digest]) -> Result<bool, Error> {
        let linger = u64::try_from(self.settings.release_linger_ms).unwrap_or(0);
        let deadline = Instant::now() + StdDuration::from_millis(linger);
        let mut attempt = 0;
        while Instant::now() < deadline {
            sleep(WRITER_BACKOFF.delay(attempt)).await;
            if !self.gc_blocked(digests).await? {
                return Ok(true);
            }
            attempt += 1;
        }
        self.gc_clear(digests).await
    }

    /// Whether an unexpired collector run covers any of `digests`. A marker's
    /// name spells its range, so only a covering marker, or a range-less one,
    /// costs a read. An expired marker is left in place: this clock may run
    /// ahead of the ones other writers judge it by.
    pub async fn gc_blocked(&self, digests: &[&Digest]) -> Result<bool, Error> {
        let covers = |start: &Digest, end: &Digest| {
            digests
                .iter()
                .any(|digest| start <= *digest && *digest <= end)
        };
        let mut runs = self.object_store().list_all(GC_ROOT);
        while let Some(run) = runs.try_next().await? {
            if let Some((start, end)) = parse_gc_run_name(&run)
                && !covers(&start, &end)
            {
                continue;
            }
            let key = format!("{GC_ROOT}/{run}");
            let raw = match self.object_store().get(&key).await {
                Ok(raw) => raw,
                // Released between the listing and the read.
                Err(StorageError::NotFound) => continue,
                Err(e) => return Err(e.into()),
            };
            // An unreadable marker blocks: failing open here would let a
            // corrupt marker green-light a delete race.
            let Ok(run) = serde_json::from_slice::<GcRun>(&raw) else {
                return Ok(true);
            };
            if run.expires_at >= Utc::now() && covers(&run.start, &run.end) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Delete the run markers whose process stopped before deleting them. They
    /// may bear another host's clock, so each must be a grace period past its
    /// expiry.
    pub async fn gc_reap_expired(&self) -> Result<(), Error> {
        let grace = i64::try_from(self.settings.gc_grace_secs).unwrap_or(i64::MAX);
        let mut runs = self.object_store().list_all(GC_ROOT);
        while let Some(run) = runs.try_next().await? {
            let key = format!("{GC_ROOT}/{run}");
            let raw = match self.object_store().get(&key).await {
                Ok(raw) => raw,
                Err(StorageError::NotFound) => continue,
                Err(e) => return Err(e.into()),
            };
            if serde_json::from_slice::<GcRun>(&raw).is_ok_and(|run| {
                Utc::now()
                    .signed_duration_since(run.expires_at)
                    .num_seconds()
                    > grace
            }) {
                let _ = self.object_store().delete(&key).await;
            }
        }
        Ok(())
    }

    /// Collector side: run `body` under a marker covering `start..=end`,
    /// released whatever `body` returns. `body` calls [`Self::gc_refresh`]
    /// with the claim before each irreversible delete.
    pub async fn with_gc_claim<T>(
        &self,
        start: &Digest,
        end: &Digest,
        body: impl AsyncFnOnce(&GcClaim) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let claim = self.gc_claim(start, end).await?;
        let result = body(&claim).await;
        let released = self.gc_release(claim).await;
        result.and_then(|value| released.map(|()| value))
    }

    /// Publish a run marker covering `start..=end`. The expiry is generous
    /// because safety rests on [`Self::gc_refresh`], not on the timer.
    async fn gc_claim(&self, start: &Digest, end: &Digest) -> Result<GcClaim, Error> {
        let claim = GcClaim {
            key: format!("{GC_ROOT}/{}", gc_run_name(start, end, Uuid::new_v4())),
            instance: Uuid::new_v4().to_string(),
            start: start.clone(),
            end: end.clone(),
        };
        // A fresh UUID cannot legitimately exist; adopting one would fence
        // against another collector's live marker.
        let body = self.gc_run_body(&claim, None)?;
        if !self
            .object_store()
            .create_if_absent(&claim.key, body)
            .await?
        {
            return Err(Error::Internal(format!(
                "gc run marker collision at {}",
                claim.key
            )));
        }
        Ok(claim)
    }

    /// Re-read and re-stamp the claim before an irreversible delete. `false`
    /// means the marker was lost or overwritten, so stop collecting: a writer
    /// may already have read it as expired and skipped its check.
    pub async fn gc_refresh(&self, claim: &GcClaim) -> Result<bool, Error> {
        match self.object_store().get(&claim.key).await {
            Ok(raw) => {
                let Ok(run) = serde_json::from_slice::<GcRun>(&raw) else {
                    return Ok(false);
                };
                if run.instance != claim.instance || run.expires_at < Utc::now() {
                    return Ok(false);
                }
            }
            Err(StorageError::NotFound) => return Ok(false),
            Err(e) => return Err(e.into()),
        }
        let body = self.gc_run_body(claim, None)?;
        self.object_store().put(&claim.key, body).await?;
        Ok(true)
    }

    /// Expire the claim rather than remove it (see the module docs), and delete
    /// its marker in the background once the linger has passed. The linger must
    /// outlast one listing plus the [`Self::gc_clear`] budget.
    async fn gc_release(&self, claim: GcClaim) -> Result<(), Error> {
        let linger = Duration::milliseconds(self.settings.release_linger_ms);
        let body = self.gc_run_body(&claim, Some(Utc::now() + linger))?;
        let store = self.object_store().clone();
        store.put(&claim.key, body).await?;
        spawn(async move {
            sleep(linger.to_std().unwrap_or_default()).await;
            let _ = store.delete(&claim.key).await;
        });
        Ok(())
    }

    /// The claim's marker body, expiring at `expires_at`. `None` takes twice
    /// the grace, floored so a marker outlives its own publish under a tiny
    /// grace and capped so an absurd one cannot overflow the chrono
    /// arithmetic. Capping costs nothing: the expiry only bounds how long a
    /// crashed collector wedges writers, since a live one refreshes before
    /// every delete.
    fn gc_run_body(
        &self,
        claim: &GcClaim,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<Bytes, Error> {
        let expires_at = expires_at.unwrap_or_else(|| {
            let ttl = i64::try_from(self.settings.gc_grace_secs)
                .unwrap_or(i64::MAX)
                .saturating_mul(2)
                .clamp(60, 86_400);
            Utc::now() + Duration::seconds(ttl)
        });
        Ok(Bytes::from(serde_json::to_vec(&GcRun {
            start: claim.start.clone(),
            end: claim.end.clone(),
            expires_at,
            instance: claim.instance.clone(),
        })?))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use chrono::{TimeDelta, Utc};
    use serde_json::json;
    use tokio::join;
    use tokio::time::sleep;
    use uuid::Uuid;

    use angos_oci::{Algorithm, Digest, MediaType, Namespace, Reference, Tag, UploadSessionId};
    use angos_storage::test_util::StoreOp;

    use crate::command::maintenance::action::Action;
    use crate::command::maintenance::executor::ActionSink;
    use crate::command::maintenance::test_helper::test_executor;
    use crate::registry::Error;
    use crate::registry::blob_ownership::{GrantOutcome, grant_existing, promote_and_grant};
    use crate::registry::keys::{GC_ROOT, NamespaceExt, gc_run_name};
    use crate::registry::metadata_store::gc::GcRun;
    use crate::registry::metadata_store::{LinkKind, MetadataStore, Settings};
    use crate::registry::test_utils::{
        FSRegistryTestCase, RegistryTestCase, counting_metadata_store, put_blob_direct,
        put_manifest_direct, upload_blob,
    };

    /// How long a released marker keeps blocking `store`, as a std duration
    /// to sleep on.
    fn linger(store: &MetadataStore) -> Duration {
        Duration::from_millis(u64::try_from(store.settings.release_linger_ms).unwrap_or(0))
    }

    /// An ownership key pins a blob unconditionally; only once it is revoked
    /// does the collector delete the bytes and the stale reference keys.
    #[tokio::test]
    async fn collector_never_reclaims_a_referenced_blob() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let namespace = Namespace::try_new("gc-referenced").unwrap();
        let digest = put_blob_direct(&case.blob_store(), b"gc-referenced-bytes").await;
        store
            .insert_reference(&namespace, &digest, &LinkKind::Blob(digest.clone()))
            .await
            .unwrap();

        let executor = test_executor(case.blob_store(), store.clone());
        executor
            .apply(Action::DeleteOrphanBlob(digest.clone()))
            .await
            .unwrap();
        assert!(
            case.blob_store().read(&digest).await.is_ok(),
            "an owned blob must never be reclaimed"
        );

        store
            .revoke_blob_ownership(&namespace, &digest)
            .await
            .unwrap();
        executor
            .apply(Action::DeleteOrphanBlob(digest.clone()))
            .await
            .unwrap();
        assert!(
            case.blob_store().read(&digest).await.is_err(),
            "an unreferenced blob past the grace must be reclaimed"
        );
        assert!(
            store.read_blob_index(&digest).await.is_err(),
            "the reclaimed blob's reference keys must be swept"
        );
    }

    /// An unexpired run covering a digest blocks writers, and releasing it
    /// unblocks them.
    #[tokio::test]
    async fn a_push_backs_off_while_a_collector_run_covers_its_blob() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let digest = put_blob_direct(&case.blob_store(), b"gc-covered-bytes").await;

        let claim = store.gc_claim(&digest, &digest).await.unwrap();
        assert!(
            store.gc_blocked(&[&digest]).await.unwrap(),
            "an unexpired run covering the digest must block a writer"
        );

        // Releasing expires the marker rather than removing it: a writer whose
        // reference landed after the run's last liveness listing must still find
        // it, since a finished run leaves nothing else to find.
        store.gc_release(claim).await.unwrap();
        assert!(
            store.gc_blocked(&[&digest]).await.unwrap(),
            "a released run must keep blocking until its linger expires"
        );

        sleep(linger(&store) * 2).await;
        assert!(
            !store.gc_blocked(&[&digest]).await.unwrap(),
            "an expired run must unblock writers"
        );
    }

    /// A run deletes each marker it released once the linger has passed and
    /// never before, so reclaiming many blobs leaves writers a short listing.
    #[tokio::test(start_paused = true)]
    async fn a_run_keeps_only_the_markers_inside_their_linger() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let executor = test_executor(case.blob_store(), store.clone());
        let step = linger(&store) / 10;

        for wave in 0..3 {
            for blob in 0..4 {
                let content = format!("gc-wave-{wave}-{blob}");
                let digest = put_blob_direct(&case.blob_store(), content.as_bytes()).await;
                executor
                    .apply(Action::DeleteOrphanBlob(digest))
                    .await
                    .unwrap();
            }

            sleep(step * 9).await;
            let lingering = store.object_store().list(GC_ROOT, 100, None).await.unwrap();
            assert_eq!(
                lingering.items.len(),
                4,
                "a marker must stay for its whole linger, and an earlier wave's must be gone"
            );
            sleep(step * 2).await;
        }

        let left = store.object_store().list(GC_ROOT, 100, None).await.unwrap();
        assert!(
            left.items.is_empty(),
            "a marker past its linger must be deleted, got {left:?}"
        );
    }

    /// A marker expired by less than the grace period may still protect a
    /// writer whose clock runs behind, so neither a writer nor the reap at the
    /// end of a maintenance run deletes it.
    #[tokio::test]
    async fn a_marker_expired_on_one_clock_is_kept_for_the_others() {
        let case = FSRegistryTestCase::new();
        let store = MetadataStore::new(
            case.metadata_store().object_store().clone(),
            Settings::default(),
        );
        let digest = Digest::sha256_of_bytes(b"gc-skewed-clock");
        let key = format!(
            "{GC_ROOT}/{}",
            gc_run_name(&digest, &digest, Uuid::new_v4())
        );
        let body = serde_json::to_vec(&GcRun {
            start: digest.clone(),
            end: digest.clone(),
            expires_at: Utc::now() - TimeDelta::seconds(5),
            instance: "skewed".to_string(),
        })
        .unwrap();
        store
            .object_store()
            .put(&key, Bytes::from(body))
            .await
            .unwrap();

        assert!(!store.gc_blocked(&[&digest]).await.unwrap());
        store.gc_reap_expired().await.unwrap();
        assert!(
            store.object_store().get(&key).await.is_ok(),
            "a marker barely past its expiry must be left to its own run"
        );
    }

    /// A marker's name spells its range, so a writer reads only the markers
    /// covering one of its digests, a digest strictly inside a range included.
    #[tokio::test]
    async fn a_writer_reads_only_the_markers_covering_its_digests() {
        let case = FSRegistryTestCase::new();
        let (store, marker_reads) = counting_metadata_store(
            case.metadata_store().object_store().clone(),
            |op| matches!(op, StoreOp::Get { key } if key.starts_with(GC_ROOT)),
        );
        let mut digests: Vec<Digest> = (0..5)
            .map(|index| Digest::sha256_of_bytes(format!("gc-range-{index}").as_bytes()))
            .collect();
        digests.sort();

        let range = store.gc_claim(&digests[0], &digests[2]).await.unwrap();
        let single = store.gc_claim(&digests[3], &digests[3]).await.unwrap();
        assert!(
            !store.gc_blocked(&[&digests[4]]).await.unwrap(),
            "a digest past every run's range must not be blocked"
        );
        assert_eq!(
            marker_reads.load(Ordering::SeqCst),
            0,
            "a writer must not read a marker whose name excludes its digests"
        );
        assert!(
            store.gc_blocked(&[&digests[1]]).await.unwrap(),
            "a digest inside the run's range must be blocked"
        );
        store.gc_release(range).await.unwrap();
        store.gc_release(single).await.unwrap();
    }

    /// A single-digest name stays within a file name's 255 bytes even for a
    /// sha512 digest, so the filesystem backend can still reclaim one.
    #[tokio::test]
    async fn a_sha512_run_marker_fits_a_file_name() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let digest = Digest::with_algorithm(Algorithm::Sha512, &"ab".repeat(64)).unwrap();

        let claim = store
            .gc_claim(&digest, &digest)
            .await
            .expect("a sha512 run marker must be publishable on a filesystem");
        store.gc_release(claim).await.unwrap();
    }

    /// An older version names its marker by a bare UUID and records the range
    /// only in the body, so a writer still reads it and backs off.
    #[tokio::test]
    async fn an_older_range_less_marker_still_blocks_a_covered_writer() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let digest = Digest::sha256_of_bytes(b"gc-older-marker");
        let body = serde_json::to_vec(&GcRun {
            start: digest.clone(),
            end: digest.clone(),
            expires_at: Utc::now() + TimeDelta::seconds(60),
            instance: "older".to_string(),
        })
        .unwrap();
        store
            .object_store()
            .put(&format!("{GC_ROOT}/{}", Uuid::new_v4()), Bytes::from(body))
            .await
            .unwrap();

        assert!(
            store.gc_blocked(&[&digest]).await.unwrap(),
            "a covering range-less marker must block a writer"
        );
    }

    /// A failing collector body still releases its run, or writers referencing
    /// the digest would be refused for the marker's whole TTL.
    #[tokio::test]
    async fn a_failed_collector_body_still_releases_its_run() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let digest = Digest::sha256_of_bytes(b"failed-run");

        let result = store
            .with_gc_claim(&digest, &digest, async |_| {
                Err::<(), _>(Error::Internal("listing failed".to_string()))
            })
            .await;
        assert!(result.is_err(), "the body's error must surface");

        sleep(linger(&store) * 2).await;
        assert!(
            !store.gc_blocked(&[&digest]).await.unwrap(),
            "a failed run must be released"
        );
    }

    /// A guarded grant against still-present bytes fails closed under a covering
    /// run rather than handing out bytes the collector may be deleting.
    #[tokio::test]
    async fn a_guarded_grant_fails_closed_while_a_run_covers_present_bytes() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let namespace = Namespace::try_new("gc-blocked-grant").unwrap();
        let digest = put_blob_direct(&case.blob_store(), b"gc-blocked-grant-bytes").await;

        let claim = store.gc_claim(&digest, &digest).await.unwrap();
        let outcome = grant_existing(&case.blob_store(), &store, &namespace, &digest)
            .await
            .unwrap();
        assert_eq!(
            outcome,
            GrantOutcome::ReclaimBlocked,
            "present bytes under a covering run must report the reclaim"
        );

        let result = promote_and_grant(
            &case.blob_store(),
            store.as_ref(),
            &namespace,
            &UploadSessionId::generate(),
            &digest,
            22,
        )
        .await;
        assert!(
            matches!(result, Err(Error::ReclamationInProgress(_))),
            "promotion over a covering run must fail closed with a retryable conflict, got {result:?}"
        );
        store.gc_release(claim).await.unwrap();
    }

    /// A grant racing a sweep re-probes the blob after the collector check, so
    /// it never hands out a reference to reclaimed bytes.
    #[tokio::test]
    async fn a_guarded_grant_never_returns_a_reclaimed_blob() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("gc-mount").unwrap();
        let digest = put_blob_direct(&case.blob_store(), b"gc-mount-bytes").await;

        // The sweep wins the race.
        case.blob_store().delete_blob(&digest).await.unwrap();
        let outcome = grant_existing(
            &case.blob_store(),
            &case.metadata_store(),
            &namespace,
            &digest,
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            GrantOutcome::BytesAbsent,
            "a reclaimed blob must never be granted"
        );
    }

    /// A crash between waves leaves only legal states, emulated by rewinding a
    /// completed push one wave at a time.
    #[tokio::test]
    async fn a_push_interrupted_between_waves_reads_consistently() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let store = case.metadata_store();
        let namespace = Namespace::try_new("test-repo/torn-push").unwrap();

        let config_digest = upload_blob(registry, &namespace, br#"{"torn":true}"#).await;
        let media_type = MediaType::try_new("application/vnd.oci.image.manifest.v1+json").unwrap();
        let content = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": media_type,
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": config_digest.to_string(),
                "size": 13
            },
            "layers": []
        }))
        .unwrap();
        let digest = put_manifest_direct(
            registry,
            &namespace,
            &Reference::Tag(Tag::try_new("latest").unwrap()),
            Some(&media_type),
            &content,
        )
        .await
        .unwrap()
        .digest;

        // Rewind wave D.
        store
            .object_store()
            .delete_prefix(&namespace.tag_entry_dir(&Tag::try_new("latest").unwrap()))
            .await
            .unwrap();
        assert!(
            store
                .read_link(&namespace, &LinkKind::Tag(Tag::try_new("latest").unwrap()))
                .await
                .is_err(),
            "without its wave-D entry the tag must read as absent"
        );
        assert!(
            store
                .read_link(&namespace, &LinkKind::Digest(digest.clone()))
                .await
                .is_ok(),
            "the wave-C revision must stay resolvable: the legal push-by-digest state"
        );

        // Rewind wave C.
        store
            .object_store()
            .delete(&namespace.revision_record_path(&digest))
            .await
            .unwrap();
        assert!(
            store
                .read_link(&namespace, &LinkKind::Digest(digest))
                .await
                .is_err(),
            "without its record the revision must read as absent"
        );
    }

    /// The writer half of the marker protocol through the public push path: a
    /// push referencing a covered blob fails with the reclamation conflict, and a
    /// retry after the run's release succeeds.
    #[tokio::test]
    async fn a_manifest_push_fails_closed_while_a_run_covers_its_blob() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let store = case.metadata_store();
        let namespace = Namespace::try_new("gc-writer-push").unwrap();

        let config_digest = upload_blob(registry, &namespace, br#"{"gc":true}"#).await;
        let media_type = MediaType::try_new("application/vnd.oci.image.manifest.v1+json").unwrap();
        let content = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": media_type,
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": config_digest.to_string(),
                "size": 11
            },
            "layers": []
        }))
        .unwrap();
        let reference = Reference::Tag(Tag::try_new("latest").unwrap());

        let claim = store
            .gc_claim(&config_digest, &config_digest)
            .await
            .unwrap();
        let error = put_manifest_direct(
            registry,
            &namespace,
            &reference,
            Some(&media_type),
            &content,
        )
        .await
        .err();
        assert!(
            matches!(error, Some(Error::ReclamationInProgress(_))),
            "a push referencing a covered blob must fail closed with the reclamation conflict, got {error:?}"
        );

        store.gc_release(claim).await.unwrap();
        sleep(linger(&store) * 2).await;
        put_manifest_direct(
            registry,
            &namespace,
            &reference,
            Some(&media_type),
            &content,
        )
        .await
        .expect("a retry past the released run's linger must succeed");
    }

    /// Pushing an image again right after a run deleted it waits out the marker,
    /// which blocks for longer than one backoff, and writes back the keys the
    /// run swept.
    #[tokio::test]
    async fn a_pin_outlasts_a_released_run_and_rewrites_its_keys() {
        let case = FSRegistryTestCase::new();
        let store = MetadataStore::new(
            case.metadata_store().object_store().clone(),
            Settings::default(),
        );
        let namespace = Namespace::try_new("gc-repush").unwrap();
        let digest = Digest::sha256_of_bytes(b"gc-repushed-manifest");
        let link = LinkKind::Digest(digest.clone());
        let pins = [(digest.clone(), link.clone())];

        let claim = store.gc_claim(&digest, &digest).await.unwrap();
        let (pinned, ()) = join!(store.pin_references(&namespace, &pins), async {
            while store.read_blob_index(&digest).await.is_err() {
                sleep(Duration::from_millis(5)).await;
            }
            store.delete_blob_references(&digest).await.unwrap();
            store.gc_release(claim).await.unwrap();
        });

        pinned.expect("a push must outlast a finished run's marker");
        let index = store.read_blob_index(&digest).await.unwrap();
        assert!(
            index
                .get(&namespace)
                .is_some_and(|links| links.contains(&link)),
            "the keys the run swept must be written again"
        );
    }

    /// The run deletes the manifest's own bytes along with the keys, so a push
    /// that waits it out must store them after the wait.
    #[tokio::test]
    async fn a_push_that_waits_out_a_run_keeps_its_manifest() {
        let case = FSRegistryTestCase::new();
        let store = case.metadata_store();
        let blobs = case.blob_store();
        let namespace = Namespace::try_new("gc-repush-body").unwrap();
        let content = br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}"#;
        let digest = Digest::sha256_of_bytes(content);
        let (tag, media_type) = (Tag::try_new("v1").unwrap(), MediaType::oci_index());
        let reference = Reference::Tag(tag);

        let claim = store.gc_claim(&digest, &digest).await.unwrap();
        let (pushed, ()) = join!(
            put_manifest_direct(
                case.registry(),
                &namespace,
                &reference,
                Some(&media_type),
                content,
            ),
            async {
                while store.read_blob_index(&digest).await.is_err() {
                    sleep(Duration::from_millis(1)).await;
                }
                let _ = blobs.delete_blob(&digest).await;
                store.delete_blob_references(&digest).await.unwrap();
                store.gc_release(claim).await.unwrap();
            }
        );

        pushed.expect("a push must outlast a finished run's marker");
        assert!(blobs.read(&digest).await.is_ok(), "the tag names no bytes");
    }

    /// The marker's TTL is clamped, so a grace period no chrono duration can hold
    /// still publishes a run instead of panicking in the expiry arithmetic.
    #[tokio::test]
    async fn an_absurd_grace_period_still_publishes_a_run_marker() {
        let case = FSRegistryTestCase::new();
        let store = MetadataStore::new(
            case.metadata_store().object_store().clone(),
            Settings {
                gc_grace_secs: u64::MAX,
                ..Settings::default()
            },
        );
        let digest = Digest::sha256_of_bytes(b"absurd-grace");

        let claim = store
            .gc_claim(&digest, &digest)
            .await
            .expect("an absurd grace must not stop a collector from claiming");
        store.gc_release(claim).await.expect("release the claim");
    }
}
