//! A registry of one layer, what must hold of it at any time, and the steps of
//! its collector one after the other. [`races`] runs them against each other.

mod races;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Error as IoError};
use std::iter;
use std::num::NonZeroU64;
use std::str;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::{TryStreamExt, stream};
use serde_json::json;
use tokio::io::{AsyncRead, empty};
use tokio::sync::Notify;
use tokio::time::{Instant, advance, sleep};
use tokio::{join, try_join};
use tokio_util::io::StreamReader;
use tracing::Level;
use tracing::subscriber::set_default;

use angos_oci::request::{CompleteUploadRequest, PatchUploadRequest};
use angos_oci::{Algorithm, Digest, Manifest, Namespace, Tag, UploadSessionId};
use angos_storage::test_util::{Gate, HookedStore, ListingStep, MemoryStore, StoreHook, StoreOp};
use angos_storage::{Error as StorageError, ObjectStore};

use super::{Collector, GcJob, Mounted, grant_of};
use crate::command::maintenance::categorize::{KeyCategory, categorize};
use crate::jobs::runner::run_once;
use crate::jobs::store::{
    ClaimMode, Error as JobError, JobEnvelope, JobHandler, JobStore, job_lock_key_index_path,
    parse_not_before,
};
use crate::jobs::{JobState, Queue};
use crate::registry::blob_store::BlobStore;
use crate::registry::blob_store::in_place_upload::InPlaceSession;
use crate::registry::holding::{
    Access, advertised, any_grant, finish_upload, grant_again, mount, readable,
};
use crate::registry::keys::{
    BlobId, DigestExt, GrantId, LAYOUT_KEY, LOST_AND_FOUND_PREFIX, NamespaceExt, OWN_ROOT,
    OwnEntry, Placement, ReclaimEntry, USE_ROOT, UniqueId, UseEntry,
};
use crate::registry::manifest::ReferencePolicy;
use crate::registry::metadata_store::grants::{GrantKey, GrantState};
use crate::registry::metadata_store::record::RevisionRecord;
use crate::registry::metadata_store::uses::Uses;
use crate::registry::metadata_store::{LinkKind, MetadataStore, Settings};
use crate::registry::push::{Push, PushedManifest, store_manifest};
use crate::registry::test_utils::{
    BlobLayout, RegistryTestCase, counting_metadata_store, create_test_repositories,
    for_each_backend_in, put_blob_direct, start_upload, stored, switch_to_in_place_blobs,
    upload_blob,
};
use crate::registry::{Error, Registry, RegistryConfig, RepositoryResolver};
use crate::test_fixtures::logging::LogCapture;

/// Also a manifest that names nothing: a manifest may be the layer of another.
const LAYER: &[u8] = br#"{"schemaVersion":2}"#;

/// How a namespace holds the layer when a test starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Held {
    InPlace,
    AtDigest,
    ByLegacyKey,
}

const EVERY_HOLD: [Held; 3] = [Held::InPlace, Held::AtDigest, Held::ByLegacyKey];

/// Whether 1.14 wrote a reference from the manifest to its layer, which it did
/// only for a layer that the namespace held.
#[derive(Clone, Copy, Eq, PartialEq)]
enum OldReference {
    Written,
    Missing,
}

/// What a push does about a layer its namespace does not hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Missing {
    Refuse,
    Accept,
}

/// Parks the calls whose order can matter and lets the others through: no race
/// test fills the lost and found, reads the catalog or lists the open uploads,
/// and of the queue's keys only those of pending jobs decide what runs.
struct Contended(Gate);

#[async_trait]
impl StoreHook for Contended {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        match &op {
            StoreOp::ListChildren { prefix } if prefix.starts_with(LOST_AND_FOUND_PREFIX) => Ok(()),
            StoreOp::Put { key } if key.starts_with("v2/cat/") || key.ends_with("/closed") => {
                Ok(())
            }
            // The manifests' own bodies: no job of these tests looks at them.
            StoreOp::Put { key } if MANIFEST_DIRS.iter().any(|dir| key.starts_with(dir)) => Ok(()),
            StoreOp::Get { key } | StoreOp::Head { key } | StoreOp::List { prefix: key }
                if key.starts_with("_jobs/") =>
            {
                Ok(())
            }
            StoreOp::Put { key } | StoreOp::Delete { key } if key.starts_with("_jobs/index/") => {
                Ok(())
            }
            _ => self.0.before(op).await,
        }
    }
}

/// Hashed once, not in every schedule.
static LAYER_DIGEST: LazyLock<Digest> = LazyLock::new(|| Digest::sha256_of_bytes(LAYER));
/// The layer by its other name, which a client may close the same upload with.
static LAYER_SHA512: LazyLock<Digest> =
    LazyLock::new(|| Digest::from_bytes(Algorithm::Sha512, LAYER));
static MANIFEST: LazyLock<Digest> = LazyLock::new(|| Digest::sha256_of_bytes(&IMAGE.body));
static OTHER_MANIFEST: LazyLock<Digest> =
    LazyLock::new(|| Digest::sha256_of_bytes(&OTHER_IMAGE.body));
static CACHE_INDEX: LazyLock<Digest> = LazyLock::new(|| Digest::sha256_of_bytes(&CACHE.body));
/// Where the bodies of the three and what 1.14 knows of them lie.
static MANIFEST_DIRS: LazyLock<Vec<String>> = LazyLock::new(|| {
    let manifests = [&*MANIFEST, &*OTHER_MANIFEST, &*CACHE_INDEX];
    let dirs = manifests.map(|digest| [digest.blob_path(), format!("{}/", digest.blob_ref_dir())]);
    dirs.into_iter().flatten().collect()
});

/// A manifest to push.
struct Sample {
    body: Vec<u8>,
    manifest: Manifest,
}

static IMAGE: LazyLock<Sample> = LazyLock::new(|| Sample::new(naming_the_layer("layers", "image")));
static OTHER_IMAGE: LazyLock<Sample> =
    LazyLock::new(|| Sample::new(naming_the_layer("layers", "other")));
/// The registry cache of `BuildKit`: an index of layers.
static CACHE: LazyLock<Sample> =
    LazyLock::new(|| Sample::new(naming_the_layer("manifests", "cache")));
static LAYER_AS_MANIFEST: LazyLock<Sample> = LazyLock::new(|| Sample::new(LAYER.to_vec()));

impl Sample {
    fn new(body: Vec<u8>) -> Self {
        let manifest = Manifest::from_slice(&body).unwrap();
        Self { body, manifest }
    }
}

/// A manifest that names the layer in `field`.
fn naming_the_layer(field: &str, name: &str) -> Vec<u8> {
    let body = json!({
        "schemaVersion": 2,
        field: [{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": &*LAYER_DIGEST,
            "size": LAYER.len(),
        }],
        "annotations": {"name": name},
    });
    body.to_string().into_bytes()
}

/// A push, without a tag, of the sample whose digest is `digest`.
fn pushed<'a>(
    namespace: &'a Namespace,
    digest: &'a Digest,
    missing: Missing,
) -> PushedManifest<'a> {
    let sample = if digest == &*OTHER_MANIFEST {
        &*OTHER_IMAGE
    } else if digest == &*CACHE_INDEX {
        &*CACHE
    } else if digest == &*LAYER_DIGEST {
        &*LAYER_AS_MANIFEST
    } else {
        // `MANIFEST`, or one that 1.14 stored, which names the layer alone too.
        &*IMAGE
    };
    PushedManifest {
        namespace,
        digest,
        manifest: &sample.manifest,
        body: &sample.body,
        media_type: None,
        subject: None,
        tags: &[],
        claimed: &[],
        policy: match missing {
            Missing::Refuse => ReferencePolicy::Strict,
            Missing::Accept => ReferencePolicy::Permissive,
        },
        authored_at: None,
    }
}

/// Whether a task of the schedule crashed, which leaves to a scrub what the
/// collector cannot see.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Crash {
    None,
    One,
}

/// A registry seeded with one layer, in memory unless it tests a backend.
struct Site<S: ?Sized = MemoryStore> {
    metadata: Arc<S>,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    jobs: Arc<JobStore>,
    /// What `jobs` lies in.
    queue: Arc<dyn ObjectStore>,
    collector: Arc<Collector>,
    /// When requests and jobs run. What they write is young, what is seeded
    /// need not be.
    now: DateTime<Utc>,
    /// Where a manifest was accepted without its layer, and where the layer
    /// came later.
    without_layer: Arc<Mutex<BTreeSet<Namespace>>>,
    uploaded: Arc<Mutex<BTreeSet<Namespace>>>,
}

impl<S: ?Sized> Clone for Site<S> {
    fn clone(&self) -> Self {
        Self {
            metadata: self.metadata.clone(),
            blob_store: self.blob_store.clone(),
            metadata_store: self.metadata_store.clone(),
            jobs: self.jobs.clone(),
            queue: self.queue.clone(),
            collector: self.collector.clone(),
            now: self.now,
            without_layer: self.without_layer.clone(),
            uploaded: self.uploaded.clone(),
        }
    }
}

impl Site {
    /// One whose `v2/own` listings take steps of `listing_step`.
    async fn in_memory(gate: &Gate, listing_step: ListingStep) -> Self {
        let settings = Settings::default();
        let gated = |memory: Arc<MemoryStore>| -> Arc<dyn ObjectStore> {
            let hook = Contended(gate.clone());
            Arc::new(HookedStore::listing_by(listing_step, memory, hook))
        };
        let metadata = Arc::new(MemoryStore::default());
        let metadata_store = Arc::new(MetadataStore::new(gated(metadata.clone()), settings));
        switch_to_in_place_blobs(&metadata_store).await;
        let blob_store = Arc::new(BlobStore::new(gated(Arc::default()), None));
        // Its listings are no part of what races.
        let queue: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            Arc::new(MemoryStore::default()),
            Contended(gate.clone()),
        ));
        Self::new(metadata, blob_store, metadata_store, queue)
    }

    /// The uses a manifest deleted long ago leaves behind, 1.14's included.
    async fn seed_dead_uses(&self, owner: &Namespace, manifest: &Digest, held: Held) {
        let used = UseEntry {
            manifest: manifest.clone(),
            nonce: UniqueId::at(self.long_ago()),
        };
        self.metadata_store
            .put_use(owner, &LAYER_DIGEST, &used)
            .await
            .unwrap();
        if held != Held::InPlace {
            self.seed_old_reference(owner, manifest).await;
        }
    }

    /// The key by which 1.14 says that `manifest` uses the layer.
    async fn seed_old_reference(&self, owner: &Namespace, manifest: &Digest) {
        let link = LinkKind::ReferencedBy(manifest.clone());
        let store = &self.metadata_store;
        store
            .insert_reference(owner, &LAYER_DIGEST, &link)
            .await
            .unwrap();
        self.metadata
            .set_modified(&LAYER_DIGEST.blob_ref_path(owner, &link), self.long_ago());
    }
}

impl Site<dyn ObjectStore> {
    fn over(case: &dyn RegistryTestCase) -> Self {
        let metadata_store = case.metadata_store();
        let metadata = metadata_store.object_store().clone();
        Self::new(
            metadata.clone(),
            case.blob_store(),
            metadata_store,
            metadata,
        )
    }
}

impl<S: ObjectStore + ?Sized> Site<S> {
    fn new(
        metadata: Arc<S>,
        blob_store: Arc<BlobStore>,
        metadata_store: Arc<MetadataStore>,
        queue: Arc<dyn ObjectStore>,
    ) -> Self {
        let jobs = MetadataStore::new(queue.clone(), metadata_store.settings);
        let jobs = Arc::new(JobStore::new(&jobs, "test", ClaimMode::Atomic));
        let collector = Collector::new(blob_store.clone(), metadata_store.clone(), jobs.clone());
        Self {
            metadata,
            collector: Arc::new(collector),
            blob_store,
            metadata_store,
            jobs,
            queue,
            now: Utc::now(),
            without_layer: Arc::default(),
            uploaded: Arc::default(),
        }
    }

    /// The same registry `later`.
    fn after(&self, later: TimeDelta) -> Self {
        Self {
            now: self.now + later,
            ..self.clone()
        }
    }

    fn long_ago(&self) -> DateTime<Utc> {
        self.now - self.metadata_store.settings.gc_window() * 10
    }

    /// Store the layer's bytes and have `owner`, all of whose manifests tell
    /// what they use, hold them.
    async fn seed(&self, owner: &Namespace, held: Held) -> GrantKey {
        self.metadata_store.set_uses_known(owner).await.unwrap();
        let placement = match held {
            Held::InPlace => Placement::Id(BlobId::from(UniqueId::generate())),
            Held::AtDigest | Held::ByLegacyKey => Placement::Digest,
        };
        self.write_layer(placement).await.unwrap();
        if let Held::ByLegacyKey = held {
            self.metadata_store
                .grant(owner, &LAYER_DIGEST)
                .await
                .unwrap();
            return GrantKey::Legacy;
        }
        self.metadata_store
            .put_grant(owner, &LAYER_DIGEST, placement, LAYER.len() as u64)
            .await
            .unwrap()
    }

    async fn write_layer(&self, placement: Placement) -> Result<(), StorageError> {
        self.blob_store
            .object_store()
            .put(&placement.path(&LAYER_DIGEST), Bytes::from_static(LAYER))
            .await
    }

    /// Store a manifest naming the layer as 1.14 does.
    async fn seed_former_manifest(
        &self,
        owner: &Namespace,
        name: &str,
        reference: OldReference,
    ) -> Digest {
        self.seed_former(owner, "layers", name, reference).await
    }

    /// The same, of a manifest naming the layer in `field`.
    async fn seed_former(
        &self,
        owner: &Namespace,
        field: &str,
        name: &str,
        reference: OldReference,
    ) -> Digest {
        let manifest = put_blob_direct(&self.blob_store, &naming_the_layer(field, name)).await;
        let store = &self.metadata_store;
        if reference == OldReference::Written {
            let link = LinkKind::ReferencedBy(manifest.clone());
            store
                .insert_reference(owner, &LAYER_DIGEST, &link)
                .await
                .unwrap();
        }
        store
            .put_revision(owner, &manifest, None, None, None)
            .await
            .unwrap();
        manifest
    }

    /// Have the store say that it switched `at` that moment.
    async fn set_switched(&self, at: DateTime<Utc>) -> Result<(), StorageError> {
        let body = json!({"switched_at": at}).to_string();
        let store = self.metadata_store.object_store();
        store.put(LAYOUT_KEY, Bytes::from(body)).await
    }

    /// Leave the grant as an evaluation did a whole window ago, its close due.
    async fn condemn(&self, owner: &Namespace, id: GrantId) {
        let close = GcJob::close(owner, &LAYER_DIGEST, id);
        self.collector.run_at(&close, self.now).await.unwrap();
        let nonce = UniqueId::at(self.now - self.metadata_store.settings.gc_window());
        self.metadata_store
            .put_own(owner, &LAYER_DIGEST, &OwnEntry::Condemned { id, nonce })
            .await
            .unwrap();
    }

    /// Push `manifest`, naming the layer; whether it was accepted.
    async fn push(
        &self,
        namespace: &Namespace,
        manifest: &Digest,
        missing: Missing,
    ) -> Result<bool, Error> {
        if missing == Missing::Accept {
            // Until it is told: nobody knows what one that crashes missed.
            self.without_layer.lock().unwrap().insert(namespace.clone());
        }
        let pushed = pushed(namespace, manifest, missing);
        match store_manifest(&self.collector, &pushed, self.now).await {
            Ok(stored) if stored.missing.is_empty() => {
                self.without_layer.lock().unwrap().remove(namespace);
                Ok(true)
            }
            Ok(_) => Ok(true),
            Err(Error::ManifestBlobUnknown) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// A push that dies once it told what it uses.
    async fn announce(&self, namespace: &Namespace, manifest: &Digest) -> Result<(), Error> {
        let pushed = pushed(namespace, manifest, Missing::Refuse);
        Push::announce(&self.collector, &pushed, self.now).await?;
        Ok(())
    }

    /// [`Self::push`] where the layer is held for sure.
    async fn push_held(&self, namespace: &Namespace, manifest: &Digest) -> Result<(), Error> {
        if self.push(namespace, manifest, Missing::Refuse).await? {
            Ok(())
        } else {
            Err(Error::Internal("a layer held was refused".to_string()))
        }
    }

    /// What deleting a manifest does before its follow-up.
    async fn delete_manifest(&self, namespace: &Namespace, manifest: &Digest) -> Result<(), Error> {
        self.collector
            .delete_manifest(namespace, manifest, &[], None, self.now)
            .await?;
        Ok(())
    }

    /// Mount the layer from what `source` reads it by, as a client asks.
    async fn mount(
        &self,
        namespace: &Namespace,
        source: &Namespace,
    ) -> Result<Option<GrantKey>, Error> {
        let (collector, blob) = (&self.collector, (namespace, &*LAYER_DIGEST));
        mount(collector, blob, source, Access::Referenced, self.now).await
    }

    /// Write the bytes of an upload whose closing request is yet to come.
    async fn upload(&self, namespace: &Namespace) -> BlobId {
        let id = BlobId::from(UniqueId::at(self.now));
        let session = InPlaceSession::try_new(namespace, None).unwrap();
        let (body, len) = (Box::new(Cursor::new(LAYER)), Some(LAYER.len() as u64));
        let appended = self
            .blob_store
            .append_in_place(id, session, body, len, None)
            .await;
        let mut session = appended.unwrap().session;
        session.last_activity = self.now;
        self.blob_store
            .put_in_place_session(id, &session)
            .await
            .unwrap();
        id
    }

    /// Have the sweeper meet the session of an upload of the layer, which ended
    /// up holding the bytes of another.
    async fn leave_to_sweeper(&self, namespace: &Namespace) {
        let mut session = InPlaceSession::try_new(namespace, None).unwrap();
        session.last_activity = self.now;
        session.digest = Some(LAYER_DIGEST.clone());
        self.blob_store
            .put_in_place_session(BlobId::from(UniqueId::at(self.now)), &session)
            .await
            .unwrap();
    }

    /// The registry that clients of this site talk to.
    fn registry(&self) -> Arc<Registry> {
        let resolver = RepositoryResolver::try_new(create_test_repositories()).unwrap();
        Registry::new(
            self.blob_store.clone(),
            self.metadata_store.clone(),
            Arc::new(resolver),
            RegistryConfig::new(self.jobs.clone()),
        )
    }

    /// Finish the upload `id`, holding bytes already granted to anyone rather
    /// than its own if it can.
    async fn finish_upload(&self, namespace: &Namespace, id: BlobId) -> Result<(), Error> {
        let (session, shared) = try_join!(
            self.blob_store.in_place_session(id),
            any_grant(&self.metadata_store, Some(namespace), &LAYER_DIGEST),
        )?;
        let session = session.ok_or(Error::BlobUploadUnknown)?;
        let blob = (namespace, &*LAYER_DIGEST);
        finish_upload(&self.collector, blob, id, session, shared, self.now).await?;
        self.uploaded.lock().unwrap().insert(namespace.clone());
        Ok(())
    }

    /// Repeat the closing request of the upload `id`, whose answer was lost.
    async fn finish_again(&self, namespace: &Namespace, id: BlobId) -> Result<bool, Error> {
        let (placement, size) = (Placement::Id(id), LAYER.len() as u64);
        let blob = (namespace, &*LAYER_DIGEST);
        let granted = grant_again(&self.collector, blob, placement, size, self.now).await?;
        Ok(granted.is_some())
    }

    /// Whether a client that asks is told that the layer is there.
    async fn advertised(&self, namespace: &Namespace) -> Result<bool, Error> {
        let (collector, access) = (&self.collector, Access::Referenced);
        let hold = advertised(collector, namespace, &LAYER_DIGEST, access, self.now).await?;
        Ok(hold.is_some())
    }

    async fn readable(&self, namespace: &Namespace) -> Result<bool, Error> {
        let (store, access) = (&self.metadata_store, Access::Referenced);
        let hold = readable(store, namespace, &LAYER_DIGEST, access).await?;
        Ok(hold.is_some())
    }

    async fn delete_blob(&self, namespace: &Namespace) -> Result<(), Error> {
        let collector = &self.collector;
        collector
            .delete_blob(namespace, &LAYER_DIGEST, self.now)
            .await
    }

    async fn close(&self, namespace: &Namespace, id: GrantId) -> Result<(), Error> {
        let close = GcJob::close(namespace, &LAYER_DIGEST, id);
        self.collector.run(&close, self.now).await
    }

    async fn reclaim(&self, placement: Placement) -> Result<(), Error> {
        let bytes = GcJob::bytes(&LAYER_DIGEST, placement);
        self.collector.run(&bytes, self.now).await
    }

    /// The first queued job, and when it is due.
    async fn next_job(&self) -> Result<Option<(String, DateTime<Utc>)>, JobError> {
        let pending = self.jobs.list_pending(Queue::Gc, 1).await?;
        Ok(pending.first().map(|key| {
            let due = parse_not_before(key).unwrap();
            (key.clone(), due)
        }))
    }

    async fn read_job(&self, key: &str) -> Result<GcJob, JobError> {
        let envelope = self.jobs.read_pending(Queue::Gc, key).await?;
        envelope.payload(&GcJob::KINDS)
    }

    /// Run a queued job as a claim of it does: one queued meanwhile does not
    /// coalesce into it.
    async fn run_job(&self, key: &str) -> Result<(), Error> {
        let envelope = self.jobs.read_pending(Queue::Gc, key).await?;
        let index = job_lock_key_index_path(Queue::Gc.as_str(), &envelope.lock_key);
        self.queue.delete(&index).await?;
        let job = envelope.payload(&GcJob::KINDS)?;
        self.collector.run(&job, self.now).await?;
        Ok(self.drop_job(key).await?)
    }

    async fn drop_job(&self, key: &str) -> Result<(), JobError> {
        let state = JobState::Pending;
        match self.jobs.delete_job(Queue::Gc, state, key).await {
            // Another run of it ended first.
            Err(JobError::NotFound) => Ok(()),
            dropped => dropped,
        }
    }

    /// Run the queued job of that `kind`, if any, as a server does: it only
    /// goes once it ran, so two may run it.
    async fn consume(&self, kind: &str) -> Result<(), Error> {
        for key in self.jobs.list_pending(Queue::Gc, 100).await? {
            let job = self.read_job(&key).await?;
            let elsewhere = matches!(&job, GcJob::Bytes { digest, .. } if digest != &*LAYER_DIGEST);
            if job.kind() == kind && !elsewhere {
                return self.run_job(&key).await;
            }
        }
        Ok(())
    }

    /// What the queue holds, by kind and time from now.
    async fn queued(&self) -> Vec<(&'static str, TimeDelta)> {
        let mut queued = Vec::new();
        for key in self.jobs.list_pending(Queue::Gc, 100).await.unwrap() {
            let job = self.read_job(&key).await.unwrap();
            let due = parse_not_before(&key).unwrap() - self.now;
            // Jobs are due to the millisecond, `now` is not.
            let due = (due + TimeDelta::seconds(1)).num_minutes();
            queued.push((job.kind(), TimeDelta::minutes(due)));
        }
        queued
    }

    /// Run the first queued job at its time, if that is by `then`.
    async fn run_next(&mut self, then: DateTime<Utc>) -> Result<bool, String> {
        match self.next_job().await.map_err(|e| e.to_string())? {
            Some((key, due)) if due <= then => {
                self.now = self.now.max(due) + TimeDelta::milliseconds(1);
                self.run_job(&key).await.map_err(|e| e.to_string())?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Run the queued jobs due by then, each at its time, and be there.
    async fn run_until(&mut self, then: DateTime<Utc>) -> Result<(), String> {
        for _ in 0..60 {
            if !self.run_next(then).await? {
                self.now = self.now.max(then);
                return Ok(());
            }
            self.check_invariants().await?;
        }
        Err("the collector never comes to rest".to_string())
    }

    /// Run the queued jobs until none is left.
    async fn drain(&mut self) -> Result<(), String> {
        // None waits for longer than this after another.
        while self.next_job().await.map_err(|e| e.to_string())?.is_some() {
            self.run_until(self.now + self.metadata_store.settings.gc_window() * 2)
                .await?;
        }
        Ok(())
    }

    /// Sweep the sessions once all were idle for three request windows: one in
    /// which a request may still find them, one for it to run, and one for the
    /// clocks to differ.
    async fn sweep_sessions(&mut self) -> Result<(), String> {
        self.now += self.metadata_store.settings.request_window() * 3 + TimeDelta::seconds(1);
        self.collector
            .sweep_sessions(self.now)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn blobs(&self) -> Result<BTreeSet<String>, String> {
        let keys = keys(self.blob_store.object_store().as_ref()).await?;
        // Manifests are no part of the invariants.
        let layers = keys.into_iter().filter(|key| {
            !matches!(categorize(key), KeyCategory::BlobData { digest } if digest != *LAYER_DIGEST)
        });
        Ok(layers.collect())
    }

    /// The bytes are there for every grant, and every stored manifest's layer
    /// has one, or a reference 1.14 reads by, unless it was accepted without
    /// and never came.
    async fn check_invariants(&self) -> Result<(), String> {
        let blobs = self.blobs().await?;
        let mut holders = BTreeSet::new();
        let mut recorded = BTreeSet::new();
        for key in keys(self.metadata.as_ref()).await? {
            let (owner, placement) = match categorize(&key) {
                KeyCategory::Own {
                    namespace,
                    entry: OwnEntry::Grant { placement, .. },
                    ..
                } => (namespace, placement),
                KeyCategory::BlobRef {
                    namespace: raw,
                    link: LinkKind::Blob(_),
                    ..
                } => (Namespace::try_new(&raw).unwrap(), Placement::Digest),
                KeyCategory::BlobRef {
                    namespace: raw,
                    link: LinkKind::ReferencedBy(manifest),
                    ..
                } => {
                    let owner = Namespace::try_new(&raw).unwrap();
                    let store = &self.metadata_store;
                    let backed = store.revision_exists(&owner, &manifest).await;
                    if backed.map_err(|e| e.to_string())?
                        && blobs.contains(&LAYER_DIGEST.blob_path())
                    {
                        holders.insert(owner);
                    }
                    continue;
                }
                // The layer itself, stored as a manifest, needs none.
                KeyCategory::RevisionRecord { namespace, digest } if digest != *LAYER_DIGEST => {
                    recorded.insert(namespace);
                    continue;
                }
                _ => continue,
            };
            if !blobs.contains(&placement.path(&LAYER_DIGEST)) {
                return Err(format!("I1: the bytes of {key} are gone"));
            }
            holders.insert(owner);
        }
        let (without_layer, uploaded) = (
            self.without_layer.lock().unwrap(),
            self.uploaded.lock().unwrap(),
        );
        for owner in recorded.difference(&holders) {
            if uploaded.contains(owner) || !without_layer.contains(owner) {
                return Err(format!("I2: a manifest of '{owner}' lost its layer"));
            }
        }
        Ok(())
    }

    /// Every manifest whose record has its body has it at the digest path too,
    /// where 1.14 reads it.
    async fn check_bodies(&self) -> Result<(), String> {
        for key in keys(self.metadata.as_ref()).await? {
            let KeyCategory::RevisionRecord { namespace, digest } = categorize(&key) else {
                continue;
            };
            let record = self
                .metadata_store
                .revision_record(&namespace, &digest)
                .await
                .map_err(|e| e.to_string())?;
            if record.is_some_and(|record| record.body.is_some()) {
                let body = self.blob_store.size_at(&digest, Placement::Digest).await;
                body.map_err(|e| format!("the body of {digest}: {e}"))?;
            }
        }
        Ok(())
    }

    /// What a scrub does about what a crash left without a job, by the exact
    /// rules it has for the keys of this layout.
    async fn audit(&self) -> Result<(), String> {
        let store = &self.metadata_store;
        let old = |id: UniqueId| !store.settings.may_be_in_flight(id.created_at(), self.now);
        let mut elsewhere = BTreeSet::new();
        for key in keys(self.metadata.as_ref()).await? {
            let evaluate = match categorize(&key) {
                KeyCategory::Own {
                    digest,
                    namespace,
                    entry: entry @ (OwnEntry::Condemned { id, .. } | OwnEntry::Closing(id)),
                } => {
                    let grants = store
                        .grants(&namespace, &digest)
                        .await
                        .map_err(|e| e.to_string())?;
                    if grants.grants().iter().all(|grant| grant.key.id() != id) {
                        let deleted = store.delete_own(&namespace, &digest, &entry).await;
                        deleted.map_err(|e| e.to_string())?;
                    }
                    None
                }
                KeyCategory::Own {
                    entry: OwnEntry::Pending { id, .. },
                    ..
                } if old(id) => {
                    self.metadata
                        .delete(&key)
                        .await
                        .map_err(|e| e.to_string())?;
                    None
                }
                KeyCategory::Reclaim { entry, .. } if old(entry.nonce) => {
                    self.metadata
                        .delete(&key)
                        .await
                        .map_err(|e| e.to_string())?;
                    None
                }
                KeyCategory::Own {
                    digest,
                    namespace,
                    entry,
                } => {
                    if let OwnEntry::Grant { placement, .. } = entry
                        && digest != *LAYER_DIGEST
                    {
                        elsewhere.insert(placement.path(&digest));
                    }
                    Some((namespace, digest))
                }
                KeyCategory::BlobRef {
                    namespace: raw,
                    digest,
                    link: LinkKind::Blob(_),
                } => Some((Namespace::try_new(&raw).unwrap(), digest)),
                KeyCategory::Use {
                    namespace, entry, ..
                } if old(entry.nonce) => {
                    let recorded = store.revision_exists(&namespace, &entry.manifest).await;
                    if !recorded.map_err(|e| e.to_string())? {
                        self.metadata
                            .delete(&key)
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                    None
                }
                _ => None,
            };
            if let Some((owner, digest)) = evaluate {
                self.collector
                    .evaluate(&owner, &digest, self.now)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        // Those granted as another blob are not judged by the grants of this one.
        for key in self.blobs().await?.difference(&elsewhere) {
            let placement = match categorize(key) {
                KeyCategory::PlacedData { id } => Placement::Id(id),
                _ => Placement::Digest,
            };
            self.reclaim(placement).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// The invariants hold while the collector catches up, which then leaves
    /// nothing no manifest needs, but for what a crash hid from it until a
    /// scrub; and nothing at all once the manifests are deleted too.
    async fn check(&mut self, crash: Crash) -> Result<(), String> {
        self.check_invariants().await?;
        self.sweep_sessions().await?;
        self.drain().await?;
        match crash {
            Crash::None => self.check_bodies().await?,
            Crash::One => {
                self.now += self.metadata_store.settings.request_window() * 3;
                self.audit().await?;
                self.drain().await?;
            }
        }

        let mut manifests: BTreeMap<Namespace, Vec<Digest>> = BTreeMap::new();
        for key in keys(self.metadata.as_ref()).await? {
            if let KeyCategory::RevisionRecord { namespace, digest } = categorize(&key) {
                manifests.entry(namespace).or_default().push(digest);
            }
        }
        self.check_leftovers(&manifests, crash).await?;

        for (namespace, manifests) in &manifests {
            for manifest in manifests {
                let deleted = self.delete_manifest(namespace, manifest).await;
                deleted.map_err(|e| e.to_string())?;
            }
        }
        self.drain().await?;
        self.check_leftovers(&BTreeMap::new(), Crash::None)
            .await
            .map_err(|e| format!("once the manifests are deleted, {e}"))
    }

    async fn check_leftovers(
        &self,
        manifests: &BTreeMap<Namespace, Vec<Digest>>,
        crash: Crash,
    ) -> Result<(), String> {
        let blobs = self.blobs().await?;
        let mut granted = BTreeSet::new();
        for key in keys(self.metadata.as_ref()).await? {
            let keeps = match categorize(&key) {
                KeyCategory::Own {
                    namespace,
                    entry: OwnEntry::Grant { placement, .. },
                    ..
                } => {
                    granted.insert(placement.path(&LAYER_DIGEST));
                    manifests.contains_key(&namespace)
                }
                // The last thing a stalled close did, after another run of it
                // settled the grant: nothing looks at one in use again.
                KeyCategory::Own {
                    namespace,
                    entry: OwnEntry::Closing(id),
                    ..
                } if crash == Crash::One && manifests.contains_key(&namespace) => {
                    let grants = self.metadata_store.grants(&namespace, &LAYER_DIGEST).await;
                    grant_of(&grants.map_err(|e| e.to_string())?, id).is_some()
                }
                KeyCategory::Own { .. } | KeyCategory::Reclaim { .. } => false,
                KeyCategory::Use {
                    namespace, entry, ..
                } => manifests
                    .get(&namespace)
                    .is_some_and(|manifests| manifests.contains(&entry.manifest)),
                KeyCategory::BlobRef {
                    namespace: raw,
                    link,
                    ..
                } => {
                    let owner = manifests.get(&Namespace::try_new(&raw).unwrap());
                    let holds = match &link {
                        LinkKind::Blob(_) => owner.is_some(),
                        LinkKind::ReferencedBy(manifest) | LinkKind::Digest(manifest) => {
                            owner.is_some_and(|manifests| manifests.contains(manifest))
                        }
                        _ => false,
                    };
                    if holds {
                        granted.insert(LAYER_DIGEST.blob_path());
                    }
                    // Dead references are left to scrub.
                    holds || !matches!(link, LinkKind::Blob(_))
                }
                _ => true,
            };
            if !keeps {
                return Err(format!("the collector leaves {key}"));
            }
        }
        // A manifest accepted without its layer uses it all the same, so the
        // bytes that only a dead reference still names wait for it, or for a
        // scrub, to go.
        let without_layer = self.without_layer.lock().unwrap();
        let waits = manifests.keys().any(|owner| without_layer.contains(owner));
        for key in blobs {
            let waits = waits && key == LAYER_DIGEST.blob_path();
            if !granted.contains(&key) && !waits {
                return Err(format!("the collector leaves the bytes {key}"));
            }
        }
        Ok(())
    }
}

/// Open an upload that has `chunk` so far.
async fn open(registry: &Registry, namespace: &Namespace, chunk: &'static [u8]) -> UploadSessionId {
    let session_id = start_upload(registry, namespace).await;
    let request = PatchUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
        content_range: None,
        content_length: Some(chunk.len() as u64),
    };
    registry.handle_patch_upload(request, chunk).await.unwrap();
    session_id
}

/// Close an upload as `digest`, with `body` for its last bytes.
async fn close(
    registry: &Registry,
    namespace: &Namespace,
    session_id: &UploadSessionId,
    digest: &Digest,
    body: impl AsyncRead + Unpin + Send + Sync + 'static,
) -> Result<(), Error> {
    let request = CompleteUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
        digest: digest.clone(),
        content_range: None,
        content_length: None,
    };
    registry
        .handle_complete_upload(None, request, body)
        .await
        .map(|_| ())
}

/// Run `test` on every backend, over a store whose collector runs.
async fn for_each_site(test: impl AsyncFn(Site<dyn ObjectStore>)) {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        test(Site::over(case)).await;
    })
    .await;
}

#[tokio::test]
async fn a_layer_goes_once_no_manifest_uses_it() {
    for_each_site(async |mut site| {
        let (owner, guest) = (
            Namespace::try_new("owner").unwrap(),
            Namespace::try_new("guest").unwrap(),
        );
        for held in EVERY_HOLD {
            site.seed(&owner, held).await;
            site.push_held(&owner, &MANIFEST).await.unwrap();
            assert!(site.mount(&guest, &owner).await.unwrap().is_some());
            site.push_held(&guest, &CACHE_INDEX).await.unwrap();
            // Deletes both manifests in the end.
            site.check(Crash::None)
                .await
                .unwrap_or_else(|e| panic!("held {held:?}: {e}"));
        }
        let left = keys(site.blob_store.object_store().as_ref()).await;
        assert_eq!(left.unwrap(), Vec::<String>::new());
    })
    .await;
}

/// An upload goes with its bytes once idle for three request windows, as
/// [`Site::sweep_sessions`] explains; so does what a cancel or a crash left.
#[tokio::test]
async fn an_abandoned_upload_goes_with_its_bytes() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let blob_store = site.blob_store.clone();
        let object = blob_store.object_store().clone();
        site.upload(&owner).await;
        let cancelled = site.upload(&owner).await;
        let session = blob_store.in_place_session(cancelled).await.unwrap();
        blob_store
            .cancel_in_place(cancelled, &session.unwrap())
            .await
            .unwrap();
        let without_session = BlobId::from(UniqueId::at(site.now));
        let claim = format!("{}/chunk.0", without_session.scratch_dir());
        object.put(&claim, Bytes::new()).await.unwrap();
        let unreadable = BlobId::from(UniqueId::at(site.now));
        object
            .put(&unreadable.session_path(), Bytes::from("{"))
            .await
            .unwrap();
        let slow = site.upload(&owner).await;

        site.now += site.metadata_store.settings.request_window() * 3 - TimeDelta::minutes(1);
        let mut session = blob_store.in_place_session(slow).await.unwrap().unwrap();
        session.last_activity = site.now;
        blob_store
            .put_in_place_session(slow, &session)
            .await
            .unwrap();
        assert_eq!(site.collector.sweep_sessions(site.now).await.unwrap(), 0);

        site.now += TimeDelta::minutes(2);
        assert_eq!(site.collector.sweep_sessions(site.now).await.unwrap(), 3);
        let left = keys(object.as_ref()).await.unwrap();
        // What cannot be read is a scrub's to judge.
        for kept in [slow.session_path(), unreadable.session_path()] {
            assert!(left.contains(&kept), "{kept} is gone");
        }
        let kept = [slow.data_path(), slow.upload_dir(), unreadable.upload_dir()];
        for key in left {
            let stays = kept.iter().any(|kept| key.starts_with(kept));
            assert!(stays, "{key} is left");
        }
        // Fails without the bytes.
        site.finish_upload(&owner, slow).await.unwrap();
    })
    .await;
}

/// The claim that finishes an upload comes before S3 joins its parts, so one
/// whose parts cannot be joined is finished to whoever looks, and nothing but
/// what holds no blob tells that it is not. The sweeper needs its digest for
/// that, which may take longer to store than S3 to refuse.
#[tokio::test]
async fn an_upload_that_cannot_be_finished_goes_with_its_bytes() {
    for_each_site(async |site| {
        let object = site.blob_store.object_store().clone();
        let slow = Arc::new(HookedStore::new(object.clone(), SlowSessions));
        let blob_store = Arc::new(BlobStore::new(slow, None));
        let metadata = site.metadata.clone();
        let mut site = Site::new(metadata.clone(), blob_store, site.metadata_store, metadata);
        let blob_store = site.blob_store.clone();
        let owner = Namespace::try_new("owner").unwrap();
        let id = BlobId::from(UniqueId::at(site.now));
        // More than S3 takes without opening a multipart upload.
        let body = vec![1; 5 * 1024 * 1024 + 1];
        let (digest, len) = (Digest::sha256_of_bytes(&body), body.len() as u64);
        let session = InPlaceSession::try_new(&owner, None).unwrap();
        let body = Box::new(Cursor::new(body));
        let appended = blob_store
            .append_in_place(id, session, body, Some(len), None)
            .await;
        let mut session = appended.unwrap().session;
        blob_store.put_in_place_session(id, &session).await.unwrap();
        // Neither backend has what the session says then.
        session.progress.size += 1;
        for part in &mut session.progress.parts {
            part.e_tag = "0123456789abcdef0123456789abcdef".to_string();
        }
        finish_upload(
            &site.collector,
            (&owner, &digest),
            id,
            session,
            None,
            site.now,
        )
        .await
        .unwrap_err();
        let open = async || {
            let page = object.list_multipart_uploads(None, None).await.unwrap();
            page.uploads.iter().any(|open| open.key == id.data_path())
        };
        let left = async || keys(object.as_ref()).await;
        let kept = left().await.unwrap();
        let bytes = kept.iter().any(|key| key.contains("/tail."));
        assert!(bytes || open().await, "nothing is left to delete");

        site.sweep_sessions().await.unwrap();
        site.drain().await.unwrap();
        assert!(!open().await, "the multipart upload is still open");
        assert_eq!(left().await.unwrap(), Vec::<String>::new());
    })
    .await;
}

/// Takes its time to store the session of an upload.
struct SlowSessions;

#[async_trait]
impl StoreHook for SlowSessions {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if matches!(op, StoreOp::Put { key } if key.ends_with("/session")) {
            sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }
}

/// The write of an older session may come last, or a crash of the machine empty
/// the file. Neither says anything of the grant made since.
#[tokio::test]
async fn a_granted_upload_keeps_its_bytes_whatever_its_session_says() {
    for crashed in [false, true] {
        for_each_site(async |mut site| {
            let owner = Namespace::try_new("owner").unwrap();
            let id = site.upload(&owner).await;
            let object = site.blob_store.object_store().clone();
            let older = object.get(&id.session_path()).await.unwrap();
            site.finish_upload(&owner, id).await.unwrap();
            let left = if crashed { Bytes::new() } else { older.into() };
            object.put(&id.session_path(), left).await.unwrap();

            site.sweep_sessions().await.unwrap();
            assert!(site.readable(&owner).await.unwrap());
            site.check(Crash::None).await.unwrap();
            assert!(site.blobs().await.unwrap().is_empty());
        })
        .await;
    }
}

/// A closing request that read the session before another one closed the upload
/// must not have the sweeper look for grants under a digest of its own.
#[tokio::test]
async fn a_late_closing_request_costs_nobody_the_bytes_of_the_upload() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let mut site = Site::over(case);
        let registry = case.registry();
        let [app, other] =
            ["app", "other"].map(|name| Namespace::try_new(&format!("test-repo/{name}")).unwrap());
        let (first, rest) = LAYER.split_at(9);
        let session_id = open(registry, &app, first).await;

        let (reads, goes_on) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let end = {
            let (reads, goes_on) = (reads.clone(), goes_on.clone());
            async move {
                reads.notify_one();
                goes_on.notified().await;
                Ok::<_, IoError>(Bytes::new())
            }
        };
        let end = StreamReader::new(Box::pin(stream::once(end)));
        let short = Digest::sha256_of_bytes(first);
        let late = close(registry, &app, &session_id, &short, end);
        let others = async {
            reads.notified().await;
            let closed = close(registry, &app, &session_id, &LAYER_DIGEST, rest).await;
            closed.unwrap();
            goes_on.notify_one();
        };
        let (late, ()) = join!(late, others);
        assert!(matches!(late, Err(Error::RangeNotSatisfiable)), "{late:?}");

        upload_blob(registry, &other, LAYER).await;
        site.push_held(&other, &MANIFEST).await.unwrap();
        site.now = Utc::now();
        site.sweep_sessions().await.unwrap();
        let window = site.metadata_store.settings.request_window();
        site.run_until(site.now + window * 3).await.unwrap();
        assert_eq!(
            stored(registry, &other, &LAYER_DIGEST).await.unwrap(),
            LAYER
        );
    })
    .await;
}

/// The bytes would have a grant under either digest, and go with the one that
/// is deleted.
#[tokio::test]
async fn two_closing_requests_at_once_store_one_blob() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let mut site = Site::over(case);
        let registry = case.registry();
        let [app, other] =
            ["app", "other"].map(|name| Namespace::try_new(&format!("test-repo/{name}")).unwrap());
        let session_id = open(registry, &app, LAYER).await;
        let (sha256, sha512) = join!(
            close(registry, &app, &session_id, &LAYER_DIGEST, empty()),
            close(registry, &app, &session_id, &LAYER_SHA512, empty()),
        );
        let (stored_as, not_as) = if sha256.is_ok() {
            (&*LAYER_DIGEST, &*LAYER_SHA512)
        } else {
            (&*LAYER_SHA512, &*LAYER_DIGEST)
        };

        let mounted = mount(
            &site.collector,
            (&other, stored_as),
            &app,
            Access::Referenced,
            Utc::now(),
        );
        assert!(mounted.await.unwrap().is_some());
        site.now = Utc::now();
        let deleted = site.collector.delete_blob(&app, not_as, site.now).await;
        let window = site.metadata_store.settings.request_window();
        site.run_until(site.now + window * 5).await.unwrap();
        assert_eq!(stored(registry, &other, stored_as).await.unwrap(), LAYER);
        assert!(matches!(deleted, Err(Error::BlobUnknown)), "{deleted:?}");
        let refused = sha256.and(sha512);
        assert!(
            matches!(
                refused,
                Err(Error::RangeNotSatisfiable | Error::DigestInvalid)
            ),
            "{refused:?}"
        );
    })
    .await;
}

/// An upload is evaluated while its image is still being pushed, whose client
/// does not ask again for what it uploaded.
#[tokio::test]
async fn an_unused_layer_waits_a_whole_window_for_its_manifest() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let id = site.upload(&owner).await;
        site.finish_upload(&owner, id).await.unwrap();
        let finished = site.now;
        site.sweep_sessions().await.unwrap();

        site.run_until(finished + site.metadata_store.settings.gc_window())
            .await
            .unwrap();
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// Its close may be lost, but whoever queues it again must not put it off.
#[tokio::test]
async fn a_condemned_grant_waits_one_window_however_often_it_is_evaluated() {
    for_each_site(async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let window = site.metadata_store.settings.gc_window();
        site.seed(&owner, Held::InPlace).await;
        for waited in [TimeDelta::zero(), window / 3, window / 2] {
            let site = site.after(waited);
            let evaluated = site.collector.evaluate(&owner, &LAYER_DIGEST, site.now);
            evaluated.await.unwrap();
            assert_eq!(site.queued().await, [("gc.close", window - waited)]);
            let (key, _) = site.next_job().await.unwrap().unwrap();
            site.drop_job(&key).await.unwrap();
        }
    })
    .await;
}

/// Whether an upload found the layer there already or a client mounted it, the
/// grant names bytes that are not its own, and the build may stop there.
#[tokio::test]
async fn a_hold_that_no_manifest_follows_goes_again() {
    for_each_site(async |mut site| {
        let (owner, guest) = (
            Namespace::try_new("owner").unwrap(),
            Namespace::try_new("guest").unwrap(),
        );
        for mounts in [false, true] {
            site.seed(&owner, Held::InPlace).await;
            site.push_held(&owner, &MANIFEST).await.unwrap();
            if mounts {
                assert!(site.mount(&guest, &owner).await.unwrap().is_some());
            } else {
                let id = site.upload(&guest).await;
                site.finish_upload(&guest, id).await.unwrap();
            }
            assert!(site.readable(&guest).await.unwrap());

            site.sweep_sessions().await.unwrap();
            site.drain().await.unwrap();
            assert!(!site.readable(&guest).await.unwrap(), "mounts: {mounts}");
            site.check(Crash::None).await.unwrap();
        }
    })
    .await;
}

/// Each would be listed by every request for the blob, and closed by itself.
#[tokio::test]
async fn a_namespace_needs_one_grant_however_often_it_gets_a_blob() {
    for_each_site(async |mut site| {
        let (owner, guest) = (
            Namespace::try_new("owner").unwrap(),
            Namespace::try_new("guest").unwrap(),
        );
        for _ in 0..3 {
            for namespace in [&owner, &guest] {
                let id = site.upload(namespace).await;
                site.finish_upload(namespace, id).await.unwrap();
            }
            assert!(site.mount(&guest, &owner).await.unwrap().is_some());
        }
        for namespace in [&owner, &guest] {
            let grants = site.metadata_store.grants(namespace, &LAYER_DIGEST).await;
            assert_eq!(grants.unwrap().grants().len(), 1, "{namespace}");
        }
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// 1.14 left some layers with no hold but the reference of a manifest, which
/// goes with it, hours after a client was told that the layer is there.
#[tokio::test]
async fn a_layer_told_of_outlives_the_manifest_that_alone_held_it() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        let old = site
            .seed_former_manifest(&owner, "old", OldReference::Written)
            .await;
        site.now += site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
        let told = site.now;
        assert!(site.advertised(&owner).await.unwrap());
        site.delete_manifest(&owner, &old).await.unwrap();

        let last_moment = told + site.metadata_store.settings.gc_window() - TimeDelta::minutes(1);
        site.run_until(last_moment).await.unwrap();
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// The two times must not add up: a close queued long ago runs right after the
/// grant was condemned, or after a client was told that the layer is there.
#[tokio::test]
async fn a_layer_outlives_what_a_client_was_told_by_a_whole_window() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let (start, window) = (site.now, site.metadata_store.settings.gc_window());
        for (step, held) in EVERY_HOLD.into_iter().enumerate() {
            let owner = Namespace::try_new(&format!("{owner}/{step}")).unwrap();
            let start = start + window * 10 * i32::try_from(step).unwrap();
            site.run_until(start).await.unwrap();
            site.seed(&owner, held).await;
            // A push that dies leaves a use too young to condemn the grant.
            site.announce(&owner, &MANIFEST).await.unwrap();
            let evaluate = async |site: &Site<dyn ObjectStore>| {
                let evaluated = site
                    .collector
                    .evaluate(&owner, &LAYER_DIGEST, site.now)
                    .await;
                evaluated.unwrap();
                site.metadata_store
                    .grants(&owner, &LAYER_DIGEST)
                    .await
                    .unwrap()
            };
            let grants = evaluate(&site).await.grants();
            assert_eq!(grants[0].state, GrantState::Open);
            site.run_until(start + window - TimeDelta::minutes(10))
                .await
                .unwrap();
            let grants = evaluate(&site).await.grants();
            assert_eq!(grants[0].state, GrantState::Condemned);

            site.run_until(start + window - TimeDelta::minutes(6))
                .await
                .unwrap();
            assert!(site.advertised(&owner).await.unwrap(), "held {held:?}");
            site.run_until(site.now + window - TimeDelta::minutes(1))
                .await
                .unwrap();
            site.push_held(&owner, &MANIFEST)
                .await
                .unwrap_or_else(|e| panic!("held {held:?}: {e}"));
        }
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// A close that finds a push still running has to come back.
#[tokio::test]
async fn a_push_that_dies_only_delays_the_collector() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        for by_reference in [false, true] {
            if by_reference {
                site.write_layer(Placement::Digest).await.unwrap();
                let old = site
                    .seed_former_manifest(&owner, "old", OldReference::Written)
                    .await;
                site.delete_manifest(&owner, &old).await.unwrap();
                // What 1.14 wrote it at counts for the time of the test.
                site.now += site.metadata_store.settings.request_window() * 2;
            } else {
                let grant = site.seed(&owner, Held::InPlace).await;
                site.condemn(&owner, grant.id()).await;
            }
            site.announce(&owner, &MANIFEST).await.unwrap();
            // The job due now meets it.
            site.run_until(site.now).await.unwrap();
            site.check(Crash::None)
                .await
                .unwrap_or_else(|e| panic!("by reference: {by_reference}: {e}"));
        }
    })
    .await;
}

/// The run that deleted the grant may have stopped right there.
#[tokio::test]
async fn a_close_run_again_clears_what_the_first_run_left() {
    for_each_site(async |mut site| {
        let (owner, store) = (
            Namespace::try_new("owner").unwrap(),
            site.metadata_store.clone(),
        );
        let grant = site.seed(&owner, Held::InPlace).await;
        site.condemn(&owner, grant.id()).await;
        for nonce in [site.long_ago(), site.now].map(UniqueId::at) {
            let manifest = MANIFEST.clone();
            let used = UseEntry { manifest, nonce };
            store.put_use(&owner, &LAYER_DIGEST, &used).await.unwrap();
        }
        let bytes = GcJob::bytes(&LAYER_DIGEST, grant.placement());
        site.collector.run_at(&bytes, site.now).await.unwrap();
        store
            .delete_grant(&owner, &LAYER_DIGEST, grant)
            .await
            .unwrap();

        site.run_until(site.now).await.unwrap();
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// Only an upload helps it, and that comes with a grant of its own.
#[tokio::test]
async fn a_used_grant_on_missing_bytes_is_left_alone() {
    for_each_site(async |site| {
        let (owner, store) = (Namespace::try_new("owner").unwrap(), &site.metadata_store);
        let grant = site.seed(&owner, Held::ByLegacyKey).await;
        site.push_held(&owner, &MANIFEST).await.unwrap();
        let closing = OwnEntry::Closing(grant.id());
        store
            .put_own(&owner, &LAYER_DIGEST, &closing)
            .await
            .unwrap();
        let placement = grant.placement();
        site.blob_store
            .delete_at(&LAYER_DIGEST, placement)
            .await
            .unwrap();

        site.close(&owner, grant.id()).await.unwrap();
        assert_eq!(site.queued().await, []);
        let grants = store.grants(&owner, &LAYER_DIGEST).await.unwrap().grants();
        let left: Vec<_> = grants.iter().map(|left| left.key).collect();
        assert_eq!(left, [grant]);
    })
    .await;
}

/// It may have been closing when its bytes went, and a client told of the blob
/// since, or a push may be running. Nothing else would ever end it.
#[tokio::test]
async fn an_unused_grant_on_missing_bytes_goes_too() {
    for_each_site(async |mut site| {
        let (owner, store) = (
            Namespace::try_new("owner").unwrap(),
            site.metadata_store.clone(),
        );
        for (held, pushed) in [
            (Held::ByLegacyKey, false),
            (Held::ByLegacyKey, true),
            (Held::InPlace, false),
        ] {
            let grant = site.seed(&owner, held).await;
            let closing = OwnEntry::Closing(grant.id());
            store
                .put_own(&owner, &LAYER_DIGEST, &closing)
                .await
                .unwrap();
            let placement = grant.placement();
            site.blob_store
                .delete_at(&LAYER_DIGEST, placement)
                .await
                .unwrap();
            if pushed {
                site.announce(&owner, &MANIFEST).await.unwrap();
            }

            // The bytes, or a use, may be where an older scrub took them.
            let blobs = site.blob_store.object_store();
            let id = BlobId::from(UniqueId::generate());
            let taken = quarantine(blobs.as_ref(), &id.session_path(), b"").await;
            site.close(&owner, grant.id()).await.unwrap();
            let left = store
                .grant_exists(&owner, &LAYER_DIGEST, grant)
                .await
                .unwrap();
            assert!(left, "held {held:?}");
            blobs.delete(&taken).await.unwrap();

            let forever = site.now + site.metadata_store.settings.gc_window() * 100;
            for _ in 0..20 {
                site.run_next(forever).await.unwrap();
            }
            assert_eq!(site.queued().await, [], "held {held:?}");
            let own = keys(site.metadata.as_ref()).await;
            let mut left = own.unwrap();
            left.retain(|key| key.contains(LAYER_DIGEST.hash()));
            assert_eq!(left, Vec::<String>::new(), "held {held:?}");
        }
    })
    .await;
}

/// The digest path and a grant's own may both hold the layer.
#[tokio::test]
async fn bytes_that_only_a_reference_held_go_beside_those_of_a_grant() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, Held::InPlace).await;
        site.write_layer(Placement::Digest).await.unwrap();
        let old = site
            .seed_former_manifest(&owner, "old", OldReference::Written)
            .await;
        site.now += site.metadata_store.settings.request_window() * 2;
        site.delete_manifest(&owner, &old).await.unwrap();
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// The record may still be there when a job that comes too early looks, and
/// nothing would come back to its blobs.
#[tokio::test]
async fn a_manifest_deletion_is_followed_up_once_every_request_ended() {
    for_each_site(async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, Held::InPlace).await;
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.delete_manifest(&owner, &MANIFEST).await.unwrap();
        let queued = site.queued().await;
        assert_eq!(
            queued,
            [(
                "gc.manifest_gone",
                site.metadata_store.settings.request_window() * 2
            )]
        );

        // One that is back needs none.
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.consume("gc.manifest_gone").await.unwrap();
        assert_eq!(site.queued().await, []);
    })
    .await;
}

/// A push writes its references first and its record last, and may rely on a
/// manifest's body that is there already.
#[tokio::test]
async fn a_reference_too_young_to_be_backed_holds_the_bytes() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let store = site.metadata_store.clone();
        site.write_layer(Placement::Digest).await.unwrap();
        let pinned = LinkKind::Digest(LAYER_DIGEST.clone());
        store
            .insert_reference(&owner, &LAYER_DIGEST, &pinned)
            .await
            .unwrap();
        site.reclaim(Placement::Digest).await.unwrap();
        assert!(!site.blobs().await.unwrap().is_empty());

        // The push died.
        site.drain().await.unwrap();
        assert!(site.blobs().await.unwrap().is_empty());
    })
    .await;
}

/// Their names are used again: a push may be writing the same one.
#[tokio::test]
async fn deleting_bytes_leaves_every_reference_to_scrub() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        let links = [
            LinkKind::Tag(Tag::try_new("latest").unwrap()),
            LinkKind::Digest(LAYER_DIGEST.clone()),
            LinkKind::ReferencedBy(MANIFEST.clone()),
        ];
        let store = site.metadata_store.clone();
        for link in &links {
            store
                .insert_reference(&owner, &LAYER_DIGEST, link)
                .await
                .unwrap();
        }

        site.now += site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
        site.reclaim(Placement::Digest).await.unwrap();

        assert!(site.blobs().await.unwrap().is_empty());
        let left = store
            .listed_ref_entries(&owner, &LAYER_DIGEST)
            .await
            .unwrap();
        assert_eq!(left.len(), links.len(), "{left:?}");
    })
    .await;
}

/// 1.14 wrote no reference for a layer that came after its manifest, whose
/// `own` key alone kept it.
#[tokio::test]
async fn a_manifest_that_told_of_no_use_keeps_its_layer() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let store = site.metadata_store.clone();
        store.grant(&owner, &LAYER_DIGEST).await.unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        let image = site
            .seed_former_manifest(&owner, "image", OldReference::Missing)
            .await;
        let cache = site
            .seed_former(&owner, "manifests", "cache", OldReference::Missing)
            .await;
        let gone = site
            .seed_former_manifest(&owner, "gone", OldReference::Missing)
            .await;
        let unreadable = site
            .seed_former_manifest(&owner, "unreadable", OldReference::Missing)
            .await;
        let second = site
            .seed_former_manifest(&owner, "second", OldReference::Written)
            .await;
        // Nobody can pull that one any more, so it asks for nothing.
        site.blob_store
            .delete_at(&gone, Placement::Digest)
            .await
            .unwrap();
        let body = unreadable.blob_path();
        let blobs = site.blob_store.object_store().clone();
        let original = blobs.get(&body).await.unwrap();
        blobs.put(&body, Bytes::from_static(b"{")).await.unwrap();

        site.delete_manifest(&owner, &second).await.unwrap();
        site.now += site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
        site.consume("gc.manifest_gone").await.unwrap();
        site.consume("gc.learn").await.unwrap();
        assert!(!store.uses_known(&owner).await.unwrap());
        // The others told of theirs all the same, and one more step in need of
        // the uses waits for the same next walk.
        let uses = store.uses(&owner, &LAYER_DIGEST, site.now).await.unwrap();
        assert_eq!(uses, Uses::Recorded);
        site.collector
            .evaluate(&owner, &OTHER_MANIFEST, site.now)
            .await
            .unwrap();
        let mut queued = site.queued().await;
        queued.sort_unstable();
        let waiting = ["gc.evaluate", "gc.learn", "gc.manifest_gone"];
        assert_eq!(
            queued,
            waiting.map(|kind| (kind, site.metadata_store.settings.request_window()))
        );
        blobs.put(&body, Bytes::from(original)).await.unwrap();
        site.delete_manifest(&owner, &unreadable).await.unwrap();
        site.drain().await.unwrap();
        assert!(store.uses_known(&owner).await.unwrap());
        let uses = store.uses(&owner, &LAYER_DIGEST, site.now).await.unwrap();
        assert_eq!(uses, Uses::Recorded);
        let mut told = BTreeSet::new();
        for key in keys(site.metadata.as_ref()).await.unwrap() {
            if let KeyCategory::Use { entry, .. } = categorize(&key) {
                told.insert(entry.manifest);
            }
        }
        assert_eq!(told, BTreeSet::from([image, cache]));
        let queued = site.queued().await;
        let closes = queued.iter().any(|(kind, _)| *kind == "gc.close");
        assert!(!closes, "{queued:?}");

        // The layer never becomes readable where only a manifest names it.
        let guest = Namespace::try_new("guest").unwrap();
        site.seed_former_manifest(&guest, "foreign", OldReference::Missing)
            .await;
        site.without_layer.lock().unwrap().insert(guest.clone());
        site.collector
            .evaluate(&guest, &LAYER_DIGEST, site.now)
            .await
            .unwrap();
        site.consume("gc.learn").await.unwrap();
        assert!(store.uses_known(&guest).await.unwrap());
        assert!(!site.readable(&guest).await.unwrap());
        assert!(!store.can_read(&guest, &LAYER_DIGEST).await.unwrap());
        site.check(Crash::None).await.unwrap();
        // Nor do the manifests' own bodies stay.
        let left = keys(blobs.as_ref()).await;
        assert_eq!(left.unwrap(), Vec::<String>::new());
    })
    .await;
}

/// Its age is that of the key, for its name has none, and counts until the
/// collector runs.
#[tokio::test]
async fn a_reference_of_1_14_counts_as_a_use() {
    for_each_site(async |mut site| {
        let (owner, store) = (
            Namespace::try_new("owner").unwrap(),
            site.metadata_store.clone(),
        );
        site.seed(&owner, Held::InPlace).await;
        // A server that has yet to learn of the switch is pushing.
        site.set_switched(Utc::now()).await.unwrap();
        let link = LinkKind::ReferencedBy(MANIFEST.clone());
        store
            .insert_reference(&owner, &LAYER_DIGEST, &link)
            .await
            .unwrap();
        let deleted = site.delete_blob(&owner).await;
        assert!(matches!(deleted, Err(Error::BlobReferenced)), "{deleted:?}");

        store
            .put_revision(&owner, &MANIFEST, None, None, None)
            .await
            .unwrap();
        site.now += site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
        site.collector
            .evaluate(&owner, &LAYER_DIGEST, site.now)
            .await
            .unwrap();
        let grants = store.grants(&owner, &LAYER_DIGEST).await.unwrap().grants();
        assert!(grants.iter().all(|grant| grant.state == GrantState::Open));

        store.delete_revision(&owner, &MANIFEST).await.unwrap();
        site.delete_blob(&owner).await.unwrap();
        assert!(!site.readable(&owner).await.unwrap());
    })
    .await;
}

/// The push of a manifest writes a reference for 1.14 to a layer stored before
/// the switch, and that stays behind when the manifest goes.
#[tokio::test]
async fn a_layer_can_be_deleted_right_after_the_manifests_pushed_a_moment_ago() {
    for_each_site(async |site| {
        for held in EVERY_HOLD {
            let owner = Namespace::try_new(&format!("{held:?}").to_lowercase()).unwrap();
            site.seed(&owner, held).await;
            let former = site
                .seed_former_manifest(&owner, "former", OldReference::Written)
                .await;
            for manifest in [&former, &*OTHER_MANIFEST] {
                site.push_held(&owner, manifest).await.unwrap();
            }
            for manifest in [&former, &*OTHER_MANIFEST] {
                let refused = site.delete_blob(&owner).await;
                assert!(
                    matches!(refused, Err(Error::BlobReferenced)),
                    "held {held:?}: {refused:?}"
                );
                site.delete_manifest(&owner, manifest).await.unwrap();
            }
            let deleted = site.delete_blob(&owner).await;
            assert!(deleted.is_ok(), "held {held:?}: {deleted:?}");
            assert!(!site.readable(&owner).await.unwrap(), "held {held:?}");
        }
    })
    .await;
}

#[tokio::test]
async fn deleting_a_blob_hides_it_at_once_unless_a_manifest_may_use_it() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        for held in EVERY_HOLD {
            let refused = site.delete_blob(&owner).await;
            assert!(
                matches!(refused, Err(Error::BlobUnknown)),
                "held {held:?}: {refused:?}"
            );
            let grant = site.seed(&owner, held).await;
            site.announce(&owner, &MANIFEST).await.unwrap();
            let refused = site.delete_blob(&owner).await;
            assert!(
                matches!(refused, Err(Error::BlobReferenced)),
                "held {held:?}: {refused:?}"
            );
            site.push_held(&owner, &OTHER_MANIFEST).await.unwrap();
            site.now += site.metadata_store.settings.request_window() * 2;
            let refused = site.delete_blob(&owner).await;
            assert!(
                matches!(refused, Err(Error::BlobReferenced)),
                "held {held:?}: {refused:?}"
            );
            assert!(site.readable(&owner).await.unwrap(), "held {held:?}");
            let left = site
                .metadata_store
                .grants(&owner, &LAYER_DIGEST)
                .await
                .unwrap();
            let left: Vec<_> = left.grants().iter().map(|grant| grant.key).collect();
            assert_eq!(left, [grant], "a refusal changes nothing");

            // A manifest deleted a moment ago is in the way no longer.
            site.delete_manifest(&owner, &OTHER_MANIFEST).await.unwrap();
            site.delete_blob(&owner).await.unwrap();
            assert!(!site.readable(&owner).await.unwrap(), "held {held:?}");
            assert!(!site.blobs().await.unwrap().is_empty(), "a pull may run");
            let left = keys(site.metadata.as_ref()).await.unwrap();
            let holds = |key: &&String| key.starts_with(OWN_ROOT) || key.starts_with(USE_ROOT);
            let left: Vec<_> = left.iter().filter(holds).collect();
            assert!(left.is_empty(), "held {held:?}: {left:?}");
            // To finish what a crash would have left closing.
            let queued = site.queued().await;
            assert!(
                queued.contains(&("gc.close", site.metadata_store.settings.request_window())),
                "{queued:?}"
            );
            site.check(Crash::None)
                .await
                .unwrap_or_else(|e| panic!("held {held:?}: {e}"));
            assert!(site.blobs().await.unwrap().is_empty());
        }

        // The body of a stored manifest is none that can be deleted.
        site.write_layer(Placement::Digest).await.unwrap();
        let (store, pinned) = (&site.metadata_store, LinkKind::Digest(LAYER_DIGEST.clone()));
        store
            .insert_reference(&owner, &LAYER_DIGEST, &pinned)
            .await
            .unwrap();
        store
            .put_revision(&owner, &LAYER_DIGEST, None, None, None)
            .await
            .unwrap();
        let refused = site.delete_blob(&owner).await;
        assert!(matches!(refused, Err(Error::BlobReferenced)), "{refused:?}");
    })
    .await;
}

/// Every key of `store`.
async fn keys(store: &(impl ObjectStore + ?Sized)) -> Result<Vec<String>, String> {
    store
        .list_in_order("")
        .try_collect()
        .await
        .map_err(|e| e.to_string())
}

/// Leave `body` where a scrub that does not know `key` moves it.
async fn quarantine(store: &dyn ObjectStore, key: &str, body: &'static [u8]) -> String {
    let taken = format!("{LOST_AND_FOUND_PREFIX}/{key}");
    store.put(&taken, Bytes::from_static(body)).await.unwrap();
    taken
}

/// A key of the layout that is missing may be the very one that keeps a blob.
#[tokio::test]
async fn nothing_goes_while_an_older_scrub_holds_keys_of_the_layout() {
    for_each_site(async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let blobs = site.blob_store.object_store();
        let (metadata, store) = (site.metadata.as_ref(), &site.metadata_store);
        let id = UniqueId::generate();
        let data = BlobId::from(id);
        // Any scrub quarantines the malformed keys it meets, and nothing brings
        // back the bytes of that grant.
        let own = LAYER_DIGEST.own_namespace_dir(&owner);
        for key in [
            "v2/ref/malformed".to_string(),
            "v2/own/malformed".to_string(),
            "v2/use/malformed".to_string(),
            format!("{own}/{id}.grant.{id}.5"),
        ] {
            quarantine(metadata, &key, b"").await;
        }
        quarantine(blobs.as_ref(), "v2/data/malformed", b"").await;

        let uses = LAYER_DIGEST.use_namespace_dir(&owner);
        let manifest = UseEntry {
            manifest: MANIFEST.clone(),
            nonce: id,
        };
        let reclaim = ReclaimEntry {
            nonce: id,
            placement: Placement::Digest,
        };
        let layout_keys = [
            (metadata, format!("{uses}/{manifest}")),
            (metadata, format!("{own}/{id}.grant.digest.5")),
            (metadata, format!("{own}/{id}.closing")),
            (
                metadata,
                format!("{}/{reclaim}", LAYER_DIGEST.reclaim_dir()),
            ),
            (metadata, LAYOUT_KEY.to_string()),
            (blobs.as_ref(), Placement::Id(data).path(&LAYER_DIGEST)),
            (blobs.as_ref(), data.session_path()),
        ];
        // What the grant on the digest path names.
        site.write_layer(Placement::Digest).await.unwrap();
        for (taker, key) in layout_keys {
            let grant = site.seed(&owner, Held::InPlace).await;
            site.condemn(&owner, grant.id()).await;
            let taken = quarantine(taker, &key, b"").await;
            site.close(&owner, grant.id()).await.unwrap();
            let again = ("gc.close", site.metadata_store.settings.request_window());
            assert!(site.queued().await.contains(&again), "{key}");
            let left = store
                .grant_exists(&owner, &LAYER_DIGEST, grant)
                .await
                .unwrap();
            assert!(left, "{key}");
            assert!(site.readable(&owner).await.unwrap(), "{key}");
            taker.delete(&taken).await.unwrap();
            site.close(&owner, grant.id()).await.unwrap();
            let left = store
                .grant_exists(&owner, &LAYER_DIGEST, grant)
                .await
                .unwrap();
            assert!(!left, "{key}");

            let taken = quarantine(taker, &key, b"").await;
            site.reclaim(grant.placement()).await.unwrap();
            let again = ("gc.bytes", site.metadata_store.settings.request_window());
            assert!(site.queued().await.contains(&again), "{key}");
            let bytes = grant.placement().path(&LAYER_DIGEST);
            assert!(blobs.exists(&bytes).await.unwrap(), "{key}");
            taker.delete(&taken).await.unwrap();
            site.reclaim(grant.placement()).await.unwrap();
            assert!(!blobs.exists(&bytes).await.unwrap(), "{key}");
        }
    })
    .await;
}

/// The answer would claim that the blob is gone, or that it cannot go.
#[tokio::test]
async fn deleting_a_blob_first_takes_back_what_an_older_scrub_took() {
    for_each_site(async |mut site| {
        let owner = Namespace::try_new("owner").unwrap();
        let store = site.metadata_store.clone();
        for used in [false, true] {
            let grant = site.seed(&owner, Held::InPlace).await;
            let use_of_it = async || {
                let nonce = UniqueId::at(site.now);
                let manifest = MANIFEST.clone();
                let entry = UseEntry { manifest, nonce };
                let dir = LAYER_DIGEST.use_namespace_dir(&owner);
                quarantine(site.metadata.as_ref(), &format!("{dir}/{entry}"), b"").await;
            };
            if used {
                use_of_it().await;
            } else {
                // The scrub copies a key before it deletes the original.
                let key = LAYER_DIGEST.own_namespace_dir(&owner);
                let GrantKey::Unique { id, .. } = grant else {
                    panic!("not in place: {grant:?}");
                };
                let key = format!("{key}/{id}.grant.{}.{}", grant.placement(), LAYER.len());
                quarantine(site.metadata.as_ref(), &key, b"").await;
                site.now +=
                    site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
            }

            let deleted = site.delete_blob(&owner).await;
            let readable = site.readable(&owner).await.unwrap();
            if used {
                assert!(matches!(deleted, Err(Error::BlobReferenced)), "{deleted:?}");
                assert!(readable);
            } else {
                deleted.unwrap();
                assert!(!readable);
            }
            let left = store
                .object_store()
                .list(LOST_AND_FOUND_PREFIX, 10, None)
                .await
                .unwrap();
            assert_eq!(left.items, Vec::<String>::new(), "used: {used}");
        }
        site.check(Crash::None).await.unwrap();
    })
    .await;
}

/// The session, the grant and their bytes may each be on either side.
#[tokio::test]
async fn what_an_older_scrub_took_comes_back_where_its_bytes_are() {
    for_each_site(async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let (metadata, blobs) = (site.metadata.clone(), site.blob_store.object_store());
        let there = BlobId::from(UniqueId::generate());
        let gone = BlobId::from(UniqueId::generate());
        let own = LAYER_DIGEST.own_namespace_dir(&owner);
        let grant = |data: BlobId| {
            let (id, placement) = (UniqueId::generate(), Placement::Id(data));
            format!("{own}/{id}.grant.{placement}.5")
        };
        let (granted, dangling, kept) = (grant(there), grant(gone), grant(there));
        for key in [&granted, &dangling, &kept] {
            quarantine(metadata.as_ref(), key, b"").await;
        }
        metadata.put(&kept, Bytes::new()).await.unwrap();
        quarantine(metadata.as_ref(), LAYOUT_KEY, b"older").await;
        quarantine(metadata.as_ref(), "v2/use/malformed", b"").await;
        let data = Placement::Id(there).path(&LAYER_DIGEST);
        quarantine(blobs.as_ref(), &data, LAYER).await;
        let evaluate = GcJob::evaluate(&owner, &LAYER_DIGEST);
        site.collector.run_at(&evaluate, site.now).await.unwrap();
        let (job, _) = site.next_job().await.unwrap().unwrap();
        let job = format!("_jobs/pending/{}/{job}.json", Queue::Gc);
        let taken = format!("{LOST_AND_FOUND_PREFIX}/{job}");
        metadata.move_object(&job, &taken).await.unwrap();

        site.collector.restore(site.now).await.unwrap();

        assert_eq!(blobs.get(&data).await.unwrap(), LAYER);
        assert!(metadata.exists(&granted).await.unwrap());
        assert!(!metadata.exists(&dangling).await.unwrap());
        assert!(metadata.exists(&job).await.unwrap());
        assert_ne!(metadata.get(LAYOUT_KEY).await.unwrap(), b"older");
        let left = async || {
            let page = metadata.list(LOST_AND_FOUND_PREFIX, 10, None).await;
            page.unwrap().items.into_iter().collect::<BTreeSet<_>>()
        };
        // Whoever copied these may still be about to delete the originals.
        let mut expected = BTreeSet::from([
            "v2/use/malformed".to_string(),
            LAYOUT_KEY.to_string(),
            dangling,
            kept,
        ]);
        assert_eq!(left().await, expected);
        let later =
            site.now + site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1);
        site.collector.restore(later).await.unwrap();
        expected.retain(|key| {
            key.contains("malformed") || key.contains(&Placement::Id(gone).to_string())
        });
        assert_eq!(left().await, expected);
    })
    .await;
}

/// Before that, a push of the former layout may be at work, whose keys the
/// collector does not wait for.
#[tokio::test]
async fn a_step_due_before_the_collector_may_run_comes_back_a_request_later() {
    for_each_site(async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, Held::InPlace).await;
        let store = &site.metadata_store;
        for (switched_at, runs) in [(Utc::now(), false), (DateTime::UNIX_EPOCH, true)] {
            site.set_switched(switched_at).await.unwrap();
            let close = GcJob::close(&owner, &LAYER_DIGEST, grant.id());
            let envelope =
                JobEnvelope::try_new(Queue::Gc, close.kind(), "gc.test", &close).unwrap();

            let site = site.after(Utc::now() - site.now);
            site.collector.execute(&envelope).await.unwrap();

            // Either the same step again, or the one after condemning the grant.
            let (key, due) = site.next_job().await.unwrap().unwrap();
            let next = site.jobs.read_pending(Queue::Gc, &key).await.unwrap();
            assert_eq!(next.max_attempts, Some(u32::MAX), "never given up");
            site.drop_job(&key).await.unwrap();

            let wait = if runs {
                site.metadata_store.settings.gc_window()
            } else {
                site.metadata_store.settings.request_window()
            };
            let late = due - site.now - wait;
            assert!(late.abs() < TimeDelta::minutes(1), "{late} late: {runs}");

            // Nor does it walk a namespace in which a push may still store what
            // the walk misses.
            let guest = Namespace::try_new(if runs { "late" } else { "early" }).unwrap();
            let learn = GcJob::Learn {
                namespace: guest.clone(),
            };
            site.collector.run(&learn, site.now).await.unwrap();
            assert_eq!(store.uses_known(&guest).await.unwrap(), runs);
            assert_eq!(
                site.queued().await,
                [("gc.learn", site.metadata_store.settings.request_window())]
            );
            let (key, _) = site.next_job().await.unwrap().unwrap();
            site.drop_job(&key).await.unwrap();
            let grants = store.grants(&owner, &LAYER_DIGEST).await.unwrap().grants();
            assert_eq!(grants[0].state == GrantState::Condemned, runs);
        }
    })
    .await;
}

/// A push may write the body at the digest path right before the deletion of
/// what an earlier one left there.
#[tokio::test]
async fn deleting_a_body_puts_back_that_of_a_stored_manifest() {
    for_each_site(async |site| {
        let (owner, store) = (Namespace::try_new("owner").unwrap(), &site.metadata_store);
        let pinned = LinkKind::Digest(LAYER_DIGEST.clone());
        store
            .insert_reference(&owner, &LAYER_DIGEST, &pinned)
            .await
            .unwrap();
        let text = str::from_utf8(LAYER).unwrap().to_string();
        for (body, comes_back) in [(None, false), (Some(text), true)] {
            let record = RevisionRecord {
                body,
                ..RevisionRecord::default()
            };
            store
                .overwrite_revision(&owner, &LAYER_DIGEST, &record)
                .await
                .unwrap();
            site.reclaim(Placement::Digest).await.unwrap();
            match site.blob_store.read(&LAYER_DIGEST).await {
                Ok(body) if comes_back => assert_eq!(body, LAYER),
                Err(Error::BlobUnknown) if !comes_back => {}
                other => panic!("comes back: {comes_back}, {other:?}"),
            }
        }
    })
    .await;
}

/// Answers every call after a while, as a remote store does.
struct Remote(Duration);

#[async_trait]
impl StoreHook for Remote {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        // A record holds the body of its manifest.
        assert!(!matches!(op, StoreOp::Get { .. }), "{op:?} reads it whole");
        sleep(self.0).await;
        Ok(())
    }
}

/// A base layer keeps a reference of every manifest that ever named it, until a
/// scrub. One after the other, they take longer than the step may.
#[tokio::test(start_paused = true)]
async fn the_references_of_manifests_long_gone_do_not_hold_up_the_collector() {
    let answer = Duration::from_millis(20);
    let settings = Settings {
        request_window_secs: NonZeroU64::new(15).unwrap(),
        ..Settings::default()
    };
    let metadata = Arc::new(MemoryStore::default());
    let remote = Arc::new(HookedStore::new(metadata.clone(), Remote(answer)));
    let metadata_store = Arc::new(MetadataStore::new(remote.clone(), settings));
    let blob_store = Arc::new(BlobStore::new(Arc::new(MemoryStore::default()), None));
    let site = Site::new(metadata.clone(), blob_store, metadata_store, remote);
    let (owner, seeds) = (
        Namespace::try_new("owner").unwrap(),
        MetadataStore::new(metadata, settings),
    );
    // One that is stored lists before all the others.
    let others = (0u32..).map(|n| Digest::sha256_of_bytes(n.to_be_bytes()));
    let gone = others.filter(|gone| *gone > *MANIFEST).take(400);
    let manifests = iter::once(MANIFEST.clone()).chain(gone);
    for manifest in manifests {
        let link = LinkKind::ReferencedBy(manifest.clone());
        seeds
            .insert_reference(&owner, &LAYER_DIGEST, &link)
            .await
            .unwrap();
        let nonce = UniqueId::at(site.now);
        let entry = UseEntry { manifest, nonce };
        seeds.put_use(&owner, &LAYER_DIGEST, &entry).await.unwrap();
    }
    let site = site.after(site.metadata_store.settings.request_window() * 3);
    site.write_layer(Placement::Digest).await.unwrap();

    seeds
        .put_revision(&owner, &MANIFEST, None, None, None)
        .await
        .unwrap();
    let asked = Instant::now();
    let uses = site
        .metadata_store
        .uses(&owner, &LAYER_DIGEST, site.now)
        .await;
    assert_eq!(uses.unwrap(), Uses::Recorded);
    assert!(asked.elapsed() <= answer * 3, "the first use settles it");
    let asked = Instant::now();
    site.reclaim(Placement::Digest).await.unwrap();
    assert!(asked.elapsed() <= answer * 5, "so does the first reference");
    assert!(!site.blobs().await.unwrap().is_empty());

    seeds.delete_revision(&owner, &MANIFEST).await.unwrap();
    site.reclaim(Placement::Digest).await.unwrap();
    assert!(site.blobs().await.unwrap().is_empty());
}

/// Lets the time `by` go by before every call that `stalled` matches.
struct Stall<F> {
    stalled: F,
    by: Duration,
}

#[async_trait]
impl<F: Fn(&StoreOp<'_>) -> bool + Send + Sync> StoreHook for Stall<F> {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if (self.stalled)(&op) {
            advance(self.by).await;
        }
        Ok(())
    }
}

/// A registry, and how many of the calls to its metadata store `counted`
/// matched.
async fn counting(
    counted: impl Fn(&StoreOp<'_>) -> bool + Send + Sync + 'static,
) -> (Site, Arc<AtomicUsize>) {
    let metadata = Arc::new(MemoryStore::default());
    let (metadata_store, count) = counting_metadata_store(metadata.clone(), counted);
    switch_to_in_place_blobs(&metadata_store).await;
    let blob_store = Arc::new(BlobStore::new(Arc::new(MemoryStore::default()), None));
    let queue = metadata_store.object_store().clone();
    let site = Site::new(metadata, blob_store, metadata_store, queue);
    (site, count)
}

/// Were each step in need of the uses to read every manifest itself, those of a
/// namespace with an unreadable one would never end, and no other would have its
/// turn.
#[tokio::test]
async fn an_unreadable_manifest_holds_up_no_other_namespace() {
    const MANIFESTS: usize = 20;
    const STEPS: usize = 30;
    let (broken, other) = (
        Namespace::try_new("broken").unwrap(),
        Namespace::try_new("other").unwrap(),
    );
    let records = broken.revision_records_root();
    let read =
        move |op: &StoreOp<'_>| matches!(op, StoreOp::Get { key } if key.starts_with(&records));
    let (site, reads) = counting(read).await;
    for n in 0..MANIFESTS {
        site.seed_former_manifest(&broken, &n.to_string(), OldReference::Written)
            .await;
    }
    let unreadable = site
        .seed_former_manifest(&broken, "0", OldReference::Written)
        .await;
    let blobs = site.blob_store.object_store();
    let body = unreadable.blob_path();
    blobs.put(&body, Bytes::from_static(b"{")).await.unwrap();
    for n in 0..STEPS {
        let gone = GcJob::ManifestGone {
            namespace: broken.clone(),
            manifest: Digest::sha256_of_bytes(n.to_be_bytes()),
            blobs: vec![LAYER_DIGEST.clone()],
        };
        site.collector.run_at(&gone, site.now).await.unwrap();
    }
    let grant = site.seed(&other, Held::InPlace).await;
    site.condemn(&other, grant.id()).await;

    let mut runs = 0;
    while run_once(&site.jobs, site.collector.as_ref(), Queue::Gc)
        .await
        .unwrap()
    {
        runs += 1;
    }

    assert_eq!(runs, STEPS + 2, "the steps, their walk and the close");
    assert_eq!(reads.load(Ordering::Relaxed), MANIFESTS);
    let store = &site.metadata_store;
    assert!(!store.uses_known(&broken).await.unwrap());
    assert!(
        !store
            .grant_exists(&other, &LAYER_DIGEST, grant)
            .await
            .unwrap()
    );
}

/// 1.14 deletes it too. What it named shows in the body at the digest path, if
/// that is there.
#[tokio::test]
async fn a_manifest_whose_record_is_unreadable_can_be_deleted() {
    for_each_site(async |mut site| {
        let store = site.metadata_store.clone();
        for body_is_there in [true, false] {
            let owner = Namespace::try_new(if body_is_there { "whole" } else { "bare" }).unwrap();
            site.seed(&owner, Held::InPlace).await;
            site.push_held(&owner, &MANIFEST).await.unwrap();
            let record = owner.revision_record_path(&MANIFEST);
            let corrupt = Bytes::from_static(b"{");
            site.metadata.put(&record, corrupt).await.unwrap();
            if !body_is_there {
                site.blob_store
                    .delete_at(&MANIFEST, Placement::Digest)
                    .await
                    .unwrap();
            }

            site.delete_manifest(&owner, &MANIFEST).await.unwrap();

            assert!(!store.revision_exists(&owner, &MANIFEST).await.unwrap());
            site.drain().await.unwrap();
            // Without it, a scrub finds the layer that nothing uses.
            assert_eq!(site.readable(&owner).await.unwrap(), !body_is_there);
        }
        site.audit().await.unwrap();
        site.drain().await.unwrap();
        assert!(site.blobs().await.unwrap().is_empty());
    })
    .await;
}

/// The queue runs thousands of jobs, and each round of the upkeep finds again
/// what cannot come back.
#[tokio::test]
async fn a_job_a_deleted_blob_and_a_key_beyond_restore_take_a_line_each() {
    let site = Site::in_memory(&Gate::default(), ListingStep::Directory).await;
    site.write_layer(Placement::Digest).await.unwrap();
    let logs = LogCapture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::DEBUG)
        .with_ansi(false)
        .with_writer(logs.clone())
        .finish();
    let _guard = set_default(subscriber);
    let bytes = GcJob::bytes(&LAYER_DIGEST, Placement::Digest);
    site.collector.run_at(&bytes, site.now).await.unwrap();
    let ran = run_once(&site.jobs, site.collector.as_ref(), Queue::Gc).await;
    assert!(ran.unwrap() && site.blobs().await.unwrap().is_empty());
    let own = LAYER_DIGEST.own_namespace_dir(&Namespace::try_new("owner").unwrap());
    let id = UniqueId::generate();
    let dangling = format!("{own}/{id}.grant.{id}.5");
    quarantine(site.metadata.as_ref(), &dangling, b"").await;
    for _ in 0..2 {
        site.collector.restore(site.now).await.unwrap();
    }

    let logs = logs.contents();
    for level in ["DEBUG", "INFO", "ERROR"] {
        let lines: Vec<_> = logs.lines().filter(|line| line.contains(level)).collect();
        assert!(
            matches!(lines[..], [line] if line.contains(LAYER_DIGEST.hash())),
            "{level}: {lines:?}"
        );
    }
}

/// It may have any number of manifests, and the client waits. 1.14 refuses for
/// the references it sees too.
#[tokio::test]
async fn deleting_a_blob_never_walks_the_namespace() {
    let owner = Namespace::try_new("owner").unwrap();
    let root = owner.revision_records_root();
    let walk = move |op: &StoreOp<'_>| matches!(op, StoreOp::List { prefix } if *prefix == root);
    let (site, walks) = counting(walk).await;
    site.metadata_store
        .grant(&owner, &LAYER_DIGEST)
        .await
        .unwrap();
    site.write_layer(Placement::Digest).await.unwrap();
    site.seed_former_manifest(&owner, "untold", OldReference::Missing)
        .await;
    let told = site
        .seed_former_manifest(&owner, "told", OldReference::Written)
        .await;
    let refused = site.delete_blob(&owner).await;
    assert!(matches!(refused, Err(Error::BlobReferenced)), "{refused:?}");
    let site =
        site.after(site.metadata_store.settings.request_window() * 2 + TimeDelta::minutes(1));
    site.delete_manifest(&owner, &told).await.unwrap();
    site.delete_blob(&owner).await.unwrap();
    assert_eq!(walks.load(Ordering::Relaxed), 0);
}

/// A client waits for each call that waits for the one before it.
#[tokio::test(start_paused = true)]
async fn deleting_a_blob_takes_ten_calls_in_a_row() {
    let answer = Duration::from_millis(20);
    let remote =
        |memory| -> Arc<dyn ObjectStore> { Arc::new(HookedStore::new(memory, Remote(answer))) };
    for held in EVERY_HOLD {
        for manifest_was_there in [false, true] {
            let metadata = Arc::new(MemoryStore::default());
            let queue = remote(metadata.clone());
            let metadata_store = MetadataStore::new(queue.clone(), Settings::default());
            let blob_store = BlobStore::new(remote(Arc::new(MemoryStore::default())), None);
            let site = Site::new(
                metadata,
                Arc::new(blob_store),
                Arc::new(metadata_store),
                queue,
            );
            let owner = Namespace::try_new("owner").unwrap();
            site.seed(&owner, held).await;
            if manifest_was_there {
                site.seed_dead_uses(&owner, &MANIFEST, held).await;
                site.seed_dead_uses(&owner, &OTHER_MANIFEST, held).await;
            }

            let asked = Instant::now();
            site.delete_blob(&owner).await.unwrap();

            let calls = asked.elapsed().as_millis() / answer.as_millis();
            assert!(
                calls <= 10,
                "{calls} calls, held {held:?}, a manifest was there: {manifest_was_there}"
            );
        }
    }
}

/// The walk may take hours, in which clients are told that a layer is there and
/// others read it, so no step goes on behind it with what it knew before.
#[tokio::test]
async fn a_step_that_has_uses_learnt_comes_back_a_request_later() {
    for_each_site(async |site| {
        let store = &site.metadata_store;
        let kinds = ["gc.manifest_gone", "gc.evaluate", "gc.close"];
        for (step, kind) in kinds.into_iter().enumerate() {
            let owner = Namespace::try_new(&format!("owner/{step}")).unwrap();
            let size = LAYER.len() as u64;
            let id = store
                .put_grant(&owner, &LAYER_DIGEST, Placement::Digest, size)
                .await
                .unwrap()
                .id();
            let nonce = UniqueId::at(site.long_ago());
            let condemned = OwnEntry::Condemned { id, nonce };
            store
                .put_own(&owner, &LAYER_DIGEST, &condemned)
                .await
                .unwrap();
            let before = store.grants(&owner, &LAYER_DIGEST).await.unwrap().grants();
            let job = match kind {
                "gc.manifest_gone" => GcJob::ManifestGone {
                    namespace: owner.clone(),
                    manifest: MANIFEST.clone(),
                    blobs: vec![LAYER_DIGEST.clone()],
                },
                "gc.evaluate" => GcJob::evaluate(&owner, &LAYER_DIGEST),
                _ => GcJob::close(&owner, &LAYER_DIGEST, id),
            };

            site.collector.run(&job, site.now).await.unwrap();

            let learn = ("gc.learn", TimeDelta::zero());
            assert_eq!(
                site.queued().await,
                [learn, (kind, site.metadata_store.settings.request_window())]
            );
            let after = store.grants(&owner, &LAYER_DIGEST).await.unwrap().grants();
            assert_eq!(after, before, "{kind}");
            assert!(!store.uses_known(&owner).await.unwrap());
            while let Some((key, _)) = site.next_job().await.unwrap() {
                site.drop_job(&key).await.unwrap();
            }
        }
    })
    .await;
}

/// The listing of a layer's files tells of its digest, wherever its bytes are.
#[tokio::test]
async fn the_listing_of_a_layer_goes_with_the_last_of_its_bytes() {
    for_each_site(async |site| {
        let (owner, store) = (Namespace::try_new("owner").unwrap(), &site.metadata_store);
        let grant = site.seed(&owner, Held::InPlace).await;
        site.write_layer(Placement::Digest).await.unwrap();
        let listing = b"listing".to_vec();
        store
            .put_listing_body(&LAYER_DIGEST, listing)
            .await
            .unwrap();

        site.reclaim(Placement::Digest).await.unwrap();
        assert!(store.has_listing_body(&LAYER_DIGEST).await.unwrap());

        // The same bytes once more, as 1.14 stores and holds them.
        let former = site.seed(&owner, Held::ByLegacyKey).await;
        for (grant, listed) in [(grant, true), (former, false)] {
            store
                .delete_grant(&owner, &LAYER_DIGEST, grant)
                .await
                .unwrap();
            site.reclaim(grant.placement()).await.unwrap();
            let stays = store.has_listing_body(&LAYER_DIGEST).await.unwrap();
            assert_eq!(stays, listed, "without {grant:?}");
        }
    })
    .await;
}

/// Nothing else comes back to it but a scrub.
#[tokio::test]
async fn the_announcement_of_a_deletion_that_crashed_goes_with_the_next_one() {
    for_each_site(async |site| {
        let crashed = ReclaimEntry {
            nonce: UniqueId::at(site.long_ago()),
            placement: Placement::Digest,
        };
        let store = &site.metadata_store;
        store.put_reclaim(&LAYER_DIGEST, &crashed).await.unwrap();
        site.reclaim(Placement::Digest).await.unwrap();

        let left = keys(site.metadata.as_ref()).await.unwrap();
        let announced = LAYER_DIGEST.reclaim_dir();
        assert!(
            !left.iter().any(|key| key.starts_with(&announced)),
            "{left:?}"
        );
    })
    .await;
}

/// Fails the calls its predicate matches.
struct Refuse<F>(F);

#[async_trait]
impl<F: Fn(&StoreOp<'_>) -> bool + Send + Sync> StoreHook for Refuse<F> {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if (self.0)(&op) {
            return Err(StorageError::Backend("refused".to_string()));
        }
        Ok(())
    }
}

/// Nothing else comes back to the bytes once their grant is gone, and what S3
/// answers with an error may still delete them.
#[tokio::test]
async fn a_failed_step_leaves_what_the_next_ones_rest_on() {
    let refusing = |refused: fn(&StoreOp<'_>) -> bool| -> Arc<dyn ObjectStore> {
        Arc::new(HookedStore::new(
            Arc::new(MemoryStore::default()),
            Refuse(refused),
        ))
    };
    let queue = refusing(|op| matches!(op, StoreOp::Put { .. }));
    let blobs = refusing(|op| matches!(op, StoreOp::DiscardUpload { .. }));
    let metadata = Arc::new(MemoryStore::default());
    let metadata_store = Arc::new(MetadataStore::new(metadata.clone(), Settings::default()));
    let blob_store = Arc::new(BlobStore::new(blobs, None));
    let site = Site::new(metadata, blob_store, metadata_store, queue);
    let (owner, store) = (Namespace::try_new("owner").unwrap(), &site.metadata_store);
    let grant = site.seed(&owner, Held::InPlace).await;
    let condemned = OwnEntry::Condemned {
        id: grant.id(),
        nonce: UniqueId::at(site.long_ago()),
    };
    store
        .put_own(&owner, &LAYER_DIGEST, &condemned)
        .await
        .unwrap();

    site.close(&owner, grant.id()).await.unwrap_err();
    assert!(
        store
            .grant_exists(&owner, &LAYER_DIGEST, grant)
            .await
            .unwrap()
    );

    store
        .delete_grant(&owner, &LAYER_DIGEST, grant)
        .await
        .unwrap();
    site.reclaim(grant.placement()).await.unwrap_err();
    let dir = LAYER_DIGEST.reclaim_dir();
    let reclaims = site.metadata.list_all_children(&dir).await.unwrap();
    assert_eq!(reclaims.objects.len(), 1);
}

/// Others then take the key that announces the step for one a crash left.
#[tokio::test(start_paused = true)]
async fn a_step_that_takes_longer_than_a_request_gives_up() {
    let owner = Namespace::try_new("owner").unwrap();
    let request = Settings::default().request_window().to_std().unwrap();
    for late in [Duration::ZERO, request] {
        let metadata = Arc::new(MemoryStore::default());
        let stall = Stall {
            stalled: |op: &StoreOp<'_>| matches!(op, StoreOp::List { prefix } if prefix.starts_with("v2/own/")),
            by: late,
        };
        let hooked = Arc::new(HookedStore::new(metadata.clone(), stall));
        let metadata_store = Arc::new(MetadataStore::new(hooked.clone(), Settings::default()));
        let blob_store = Arc::new(BlobStore::new(Arc::new(MemoryStore::default()), None));
        let mut site = Site::new(metadata, blob_store, metadata_store, hooked);
        let grant = site.seed(&owner, Held::InPlace).await;

        let guest = Namespace::try_new("guest").unwrap();
        let mounted = site
            .collector
            .mount_grant(
                (&guest, &*LAYER_DIGEST),
                &owner,
                grant,
                LAYER.len() as u64,
                site.now,
            )
            .await
            .unwrap();
        let mounted = matches!(mounted, Mounted::Grant(_));
        assert_eq!(mounted, late.is_zero());

        for namespace in [&owner, &guest] {
            let dir = LAYER_DIGEST.own_namespace_dir(namespace);
            site.metadata.delete_prefix(&dir).await.unwrap();
        }
        site.reclaim(grant.placement()).await.unwrap();
        assert_eq!(site.blobs().await.unwrap().is_empty(), late.is_zero());
        let mut queued = site.queued().await.into_iter();
        let comes_back = queued.any(|(kind, _)| kind == "gc.bytes");
        assert_eq!(comes_back, !late.is_zero());
        site.now += site.metadata_store.settings.request_window() * 3;
    }
}
