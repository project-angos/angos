//! What the audit of a store that keeps blobs in place finds. Every defect is
//! seeded as raw keys, and the collector's jobs run where the servers would.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::sleep;

use angos_oci::{Algorithm, Digest, Namespace};
use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
use angos_storage::{Error as StorageError, ObjectStore};

use super::{push_healthy_image, run_passes};
use crate::command::maintenance::Error;
use crate::command::maintenance::action::Action;
use crate::command::maintenance::executor::{ActionSink, Executor};
use crate::command::maintenance::test_helper::test_executor;
use crate::command::maintenance::walk;
use crate::command::scrub::validate::{Pass, Validator};
use crate::jobs::Queue;
use crate::jobs::runner::run_once;
use crate::registry::Error as RegistryError;
use crate::registry::blob_store::BlobStore;
use crate::registry::blob_store::in_place_upload::InPlaceSession;
use crate::registry::collector::Collector;
use crate::registry::keys::{
    BlobId, DigestExt, GrantId, LAYOUT_KEY, NamespaceExt, OwnEntry, Placement, ReclaimEntry,
    UniqueId, UseEntry,
};
use crate::registry::metadata_store::uses::Uses;
use crate::registry::metadata_store::{LinkKind, MetadataStore, Settings};
use crate::registry::test_utils::{
    BlobLayout, RegistryTestCase, for_each_backend, for_each_backend_in, get_blob, put_blob_direct,
    test_job_store,
};

/// Long enough for everything written before to count as settled where a
/// request lasts a second at most.
const SETTLE: Duration = Duration::from_millis(2100);

/// Applies the actions, and keeps what each said.
struct Recording {
    executor: Executor,
    said: Mutex<Vec<String>>,
}

#[async_trait]
impl ActionSink for Recording {
    async fn apply(&self, action: Action) -> Result<(), Error> {
        self.said.lock().unwrap().push(action.to_string());
        self.executor.apply(action).await
    }
}

/// The case's store, seen by processes whose requests last a second at most.
struct Site<'a> {
    case: &'a dyn RegistryTestCase,
    store: Arc<MetadataStore>,
    namespace: Namespace,
}

impl<'a> Site<'a> {
    async fn new(case: &'a dyn RegistryTestCase) -> Self {
        let settings = Settings {
            request_window_secs: NonZeroU64::MIN,
            ..case.metadata_store().settings
        };
        let object = case.metadata_store().object_store().clone();
        let store = Arc::new(MetadataStore::new(object, settings));
        store.switched().await;
        Self {
            case,
            store,
            namespace: Namespace::try_new("test-repo/app").unwrap(),
        }
    }

    /// What a scrub did, sorted.
    async fn scrub(&self) -> Vec<String> {
        let blob_store = self.case.blob_store();
        let sink = Arc::new(Recording {
            executor: test_executor(blob_store.clone(), self.store.clone()),
            said: Mutex::default(),
        });
        run_passes(&blob_store, &self.store, sink.clone()).await;
        let mut said = sink.said.lock().unwrap().clone();
        said.sort();
        said
    }

    /// Run every job of the collector that is due.
    async fn collect(&self) {
        let jobs = test_job_store(&self.store);
        let collector = Collector::new(self.case.blob_store(), self.store.clone(), jobs.clone());
        while run_once(&jobs, &collector, Queue::Gc).await.unwrap() {}
    }

    async fn put_own(&self, digest: &Digest, entry: OwnEntry) -> String {
        self.store
            .put_own(&self.namespace, digest, &entry)
            .await
            .unwrap();
        format!("{}/{entry}", digest.own_namespace_dir(&self.namespace))
    }

    async fn put_use(&self, digest: &Digest, manifest: &Digest, nonce: UniqueId) -> String {
        let entry = UseEntry {
            manifest: manifest.clone(),
            nonce,
        };
        self.store
            .put_use(&self.namespace, digest, &entry)
            .await
            .unwrap();
        format!("{}/{entry}", digest.use_namespace_dir(&self.namespace))
    }

    async fn place(&self, id: UniqueId, body: &'static [u8]) -> String {
        let key = BlobId::from(id).data_path();
        let blobs = self.case.blob_store().object_store().clone();
        blobs.put(&key, Bytes::from_static(body)).await.unwrap();
        key
    }

    /// Place `body`, and grant it from `since`.
    async fn hold(&self, body: &'static [u8], since: DateTime<Utc>) -> (Digest, UniqueId) {
        let (digest, id) = (Digest::sha256_of_bytes(body), UniqueId::at(since));
        self.place(id, body).await;
        let grant = OwnEntry::Grant {
            id,
            placement: Placement::Id(id.into()),
            size: body.len() as u64,
        };
        self.put_own(&digest, grant).await;
        (digest, id)
    }

    fn release(&self, digest: &Digest) -> String {
        let namespace = &self.namespace;
        format!(
            "have the collector release '{digest}' from '{namespace}', where no manifest uses it"
        )
    }
}

fn leftover(key: &str, reason: &str) -> String {
    format!("delete leftover key '{key}': {reason}")
}

/// Seed one of each grant that no job comes back to, all as old as `since`, and
/// tell what an audit has to say of them. `manifest` is stored.
async fn seed_grants(site: &Site<'_>, manifest: &Digest, since: DateTime<Utc>) -> Vec<String> {
    let namespace = &site.namespace;
    let mut found = Vec::new();
    let at = || UniqueId::at(since);
    let of = |content: &str| Digest::sha256_of_bytes(content.as_bytes());

    // An upload that no manifest followed, and one whose close was forgotten.
    let (unused, _) = site.hold(b"unused", since).await;
    found.push(site.release(&unused));
    let (forgotten, id) = site.hold(b"forgotten", since).await;
    let nonce = UniqueId::at(since - TimeDelta::days(3));
    let id = GrantId::Unique(id);
    site.put_own(&forgotten, OwnEntry::Condemned { id, nonce })
        .await;
    found.push(site.release(&forgotten));

    // One whose close stopped halfway, though a manifest uses it.
    let (halfway, id) = site.hold(b"halfway", since).await;
    site.put_use(&halfway, manifest, at()).await;
    site.put_own(&halfway, OwnEntry::Closing(GrantId::Unique(id)))
        .await;
    found.push(format!(
        "have the collector finish releasing '{halfway}' from '{namespace}'"
    ));

    // What 1.14 left of a manifest it deleted.
    let former = put_blob_direct(&site.case.blob_store(), b"former").await;
    site.store.grant(namespace, &former).await.unwrap();
    found.push(site.release(&former));

    // Grants without bytes, as an incomplete backup leaves them.
    for (content, body) in [("gone", None), ("cut short", Some(&b"cut"[..]))] {
        let (digest, id) = (of(content), at());
        if let Some(body) = body {
            let data = site.place(id, body).await;
            let digest = Digest::sha256_of_bytes(body);
            found.push(format!(
                "have the collector delete the bytes of '{digest}' at '{data}', which nothing holds"
            ));
        }
        site.put_use(&digest, manifest, at()).await;
        let grant = OwnEntry::Grant {
            id,
            placement: Placement::Id(id.into()),
            size: 9,
        };
        let key = site.put_own(&digest, grant).await;
        found.push(leftover(&key, "the bytes it grants are gone"));
    }
    let gone = of("gone since 1.14");
    site.store.grant(namespace, &gone).await.unwrap();
    let link = LinkKind::Blob(gone.clone());
    found.push(format!(
        "remove invalid link from blob index '{namespace}/{gone}': '{link}'"
    ));

    found
}

/// [`seed_grants`], and one of each other thing that is left behind.
async fn seed_leftovers(site: &Site<'_>, manifest: &Digest, since: DateTime<Utc>) -> Vec<String> {
    let namespace = &site.namespace;
    let mut found = seed_grants(site, manifest, since).await;
    let at = || UniqueId::at(since);
    let of = |content: &str| Digest::sha256_of_bytes(content.as_bytes());

    // What crashes leave.
    let crashed = of("crashed");
    let (id, placement) = (at(), Placement::Digest);
    let pending = OwnEntry::Pending {
        id,
        placement,
        size: 1,
    };
    let key = site.put_own(&crashed, pending).await;
    found.push(leftover(&key, "the mount it announces is over"));
    for id in [GrantId::Legacy, GrantId::Unique(at())] {
        for marker in [
            OwnEntry::Condemned { id, nonce: at() },
            OwnEntry::Closing(id),
        ] {
            let key = site.put_own(&crashed, marker).await;
            found.push(leftover(&key, "the grant it marks is gone"));
        }
    }
    let reclaim = ReclaimEntry {
        nonce: id,
        placement,
    };
    site.store.put_reclaim(&crashed, &reclaim).await.unwrap();
    let key = format!("{}/{reclaim}", crashed.reclaim_dir());
    found.push(leftover(&key, "the deletion it announces is over"));

    // Uses that say nothing, or nothing more than another.
    let key = site.put_use(&crashed, &of("never stored"), at()).await;
    found.push(leftover(&key, "the manifest it names is not stored"));
    for before in [2, 1, 0] {
        let nonce = UniqueId::at(since - TimeDelta::minutes(before));
        let key = site.put_use(&crashed, manifest, nonce).await;
        if before > 0 {
            found.push(leftover(&key, "a newer one says as much"));
        }
    }

    // Bytes whose session is lost, and a reference whose manifest is.
    let data = site.place(at(), b"lost").await;
    let lost = of("lost");
    found.push(format!(
        "have the collector delete the bytes of '{lost}' at '{data}', which nothing holds"
    ));
    let link = LinkKind::ReferencedBy(of("deleted"));
    site.store
        .insert_reference(namespace, &lost, &link)
        .await
        .unwrap();
    found.push(format!(
        "remove invalid link from blob index '{namespace}/{lost}': '{link}'"
    ));

    // What 1.14 left of a manifest whose keys are gone.
    let unnamed = put_blob_direct(&site.case.blob_store(), b"unnamed").await;
    let data = unnamed.blob_path();
    found.push(format!(
        "have the collector delete the bytes of '{unnamed}' at '{data}', which nothing holds"
    ));

    let emptied = Namespace::try_new("test-repo/emptied").unwrap();
    site.store.set_uses_known(&emptied).await.unwrap();
    let key = emptied.uses_known_path();
    found.push(leftover(&key, "its namespace holds nothing any more"));

    found.sort();
    found
}

/// Nothing else is garbage, and nothing is left of it afterwards.
#[tokio::test]
async fn an_audit_finds_what_nothing_comes_back_to() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let (manifest, config, layer) = push_healthy_image(case, &site.namespace).await;
        let since = Utc::now() - TimeDelta::hours(3);
        let expected = seed_leftovers(&site, &manifest, since).await;
        sleep(SETTLE).await;

        assert_eq!(site.scrub().await, expected);
        site.collect().await;
        // Until the steps that waited for the walk of the namespace are due, and
        // then the bytes of the forgotten grant.
        for _ in 0..2 {
            sleep(SETTLE).await;
            site.collect().await;
        }
        assert_eq!(site.scrub().await, Vec::<String>::new());

        let registry = case.registry();
        let repository = registry.repository_for_namespace(&site.namespace).unwrap();
        for digest in [&config, &layer, &Digest::sha256_of_bytes(b"halfway")] {
            get_blob(registry, repository, &[], &site.namespace, digest, None)
                .await
                .unwrap();
        }
    })
    .await;
}

/// All of it may belong to a request that is still running.
#[tokio::test]
async fn an_audit_leaves_what_is_young() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let (manifest, ..) = push_healthy_image(case, &site.namespace).await;
        seed_leftovers(&site, &manifest, Utc::now()).await;
        let settings = Settings {
            gc_grace_secs: 300,
            ..Settings::default()
        };
        let object = site.store.object_store().clone();
        let store = Arc::new(MetadataStore::new(object, settings));
        store.switched().await;
        let site = Site { store, ..site };

        assert_eq!(site.scrub().await, Vec::<String>::new());
    })
    .await;
}

/// Ends the close of a grant at the moment the audit looks at its marker.
struct EndsCloses(Arc<dyn ObjectStore>);

#[async_trait]
impl StoreHook for EndsCloses {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        match op {
            StoreOp::Head { key } if key.ends_with(".closing") => self.0.delete(key).await,
            _ => Ok(()),
        }
    }
}

/// The servers go on deleting while the audit walks, and what they delete is no
/// repair of its own.
#[tokio::test]
async fn an_audit_does_not_report_what_a_server_deletes_meanwhile() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        push_healthy_image(case, &site.namespace).await;
        // The walk lists the marker with its grant, or after that went.
        let since = Utc::now() - TimeDelta::hours(3);
        let (closing, id) = site.hold(b"closing", since).await;
        for digest in [closing, Digest::sha256_of_bytes(b"closed")] {
            site.put_own(&digest, OwnEntry::Closing(GrantId::Unique(id)))
                .await;
        }

        let object = site.store.object_store().clone();
        let hooked = HookedStore::new(object.clone(), EndsCloses(object));
        let store = Arc::new(MetadataStore::new(Arc::new(hooked), site.store.settings));
        store.switched().await;
        let site = Site { store, ..site };

        assert_eq!(site.scrub().await, Vec::<String>::new());
    })
    .await;
}

/// A backend may leave a key out of the listing of a whole store. Here the walk
/// saw no grant at all.
#[tokio::test]
async fn bytes_whose_grant_the_walk_missed_stay() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        push_healthy_image(case, &site.namespace).await;
        let since = Utc::now() - TimeDelta::hours(3);
        let (id, body) = (UniqueId::at(since), &b"by sha512"[..]);
        site.place(id, body).await;
        let grant = OwnEntry::Grant {
            id,
            placement: Placement::Id(id.into()),
            size: body.len() as u64,
        };
        let digest = Digest::from_bytes(Algorithm::Sha512, body);
        site.put_own(&digest, grant).await;
        // One whose session is there is the sweeper's.
        let open = UniqueId::at(since);
        site.place(open, b"open").await;
        let session = InPlaceSession::try_new(&site.namespace, None).unwrap();
        let blob_store = case.blob_store();
        blob_store
            .put_in_place_session(open.into(), &session)
            .await
            .unwrap();
        // At the digest path, by a grant alone.
        let mounted = put_blob_direct(&blob_store, b"mounted").await;
        let grant = OwnEntry::Grant {
            id,
            placement: Placement::Digest,
            size: 7,
        };
        site.put_own(&mounted, grant).await;
        sleep(SETTLE).await;

        let sink = Arc::new(Mutex::new(Vec::new()));
        let validator = Validator::new(
            blob_store.clone(),
            site.store.clone(),
            sink.clone(),
            /* delete_unknown= */ false,
        );
        let validator = &validator;
        walk::for_each_key(blob_store.object_store(), "", 4, |key| async move {
            validator.process(Pass::Blob, &key).await;
        })
        .await
        .unwrap();

        let actions: Vec<String> = sink.lock().unwrap().iter().map(Action::to_string).collect();
        // Not even for the body of the healthy manifest, which references alone
        // hold.
        assert_eq!(actions, Vec::<String>::new());
    })
    .await;
}

/// Records which bytes are read.
#[derive(Clone, Default)]
struct Reads(Arc<Mutex<Vec<String>>>);

#[async_trait]
impl StoreHook for Reads {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if let StoreOp::GetStream { key } = op {
            self.0.lock().unwrap().push(key.to_string());
        }
        Ok(())
    }
}

/// Each audit would read the whole store otherwise.
#[tokio::test]
async fn an_audit_reads_no_bytes_that_a_grant_names() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let since = Utc::now() - TimeDelta::hours(3);
        site.hold(b"held", since).await;
        let lost = site.place(UniqueId::at(since), b"lost").await;

        let reads = Reads::default();
        let object = case.blob_store().object_store().clone();
        let hooked = Arc::new(HookedStore::new(object, reads.clone()));
        let sink = Arc::new(Mutex::new(Vec::new()));
        run_passes(&Arc::new(BlobStore::new(hooked, None)), &site.store, sink).await;
        assert_eq!(*reads.0.lock().unwrap(), [lost]);
    })
    .await;
}

/// 1.14 takes a manifest without a body for lost, and deletes it.
#[tokio::test]
async fn a_missing_manifest_body_comes_back_from_the_record() {
    for_each_backend(async |case| {
        let site = Site::new(case).await;
        let (manifest, ..) = push_healthy_image(case, &site.namespace).await;
        let blob_store = case.blob_store();
        let body = blob_store.read(&manifest).await.unwrap();
        blob_store.delete_blob(&manifest).await.unwrap();

        let restored = format!(
            "write the body of manifest '{}@{manifest}' back to the blob store",
            site.namespace
        );
        assert_eq!(site.scrub().await, [restored]);
        assert_eq!(blob_store.read(&manifest).await.unwrap(), body);
        assert_eq!(site.scrub().await, Vec::<String>::new());
    })
    .await;
}

/// The collector asks the keys, and no longer the manifests, once it knows the
/// uses of a namespace.
#[tokio::test]
async fn a_recreated_record_tells_what_its_manifest_uses() {
    for_each_backend(async |case| {
        let site = Site::new(case).await;
        let namespace = &site.namespace;
        let (manifest, config, layer) = push_healthy_image(case, namespace).await;
        let object = site.store.object_store();
        let record = namespace.revision_record_path(&manifest);
        object.delete(&record).await.unwrap();
        for blob in [&config, &layer] {
            object
                .delete_prefix(&blob.use_namespace_dir(namespace))
                .await
                .unwrap();
        }

        site.scrub().await;

        let body = case.blob_store().read(&manifest).await.unwrap();
        let record = site.store.revision_record(namespace, &manifest).await;
        let inline = record.unwrap().unwrap().body.unwrap();
        assert_eq!(inline.as_bytes(), body);
        for blob in [&config, &layer] {
            let uses = site.store.uses(namespace, blob, Utc::now()).await.unwrap();
            assert_eq!(uses, Uses::Recorded);
        }
        assert_eq!(site.scrub().await, Vec::<String>::new());
    })
    .await;
}

#[tokio::test]
async fn a_stored_manifest_gets_its_missing_use_back() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let namespace = &site.namespace;
        let (manifest, config, _) = push_healthy_image(case, namespace).await;
        let object = site.store.object_store();
        let uses = config.use_namespace_dir(namespace);
        object.delete_prefix(&uses).await.unwrap();

        let recorded =
            format!("record that manifest '{namespace}@{manifest}' uses blob '{config}'");
        assert_eq!(site.scrub().await, [recorded]);
        let uses = site.store.uses(namespace, &config, Utc::now()).await;
        assert_eq!(uses.unwrap(), Uses::Recorded);
        assert_eq!(site.scrub().await, Vec::<String>::new());
    })
    .await;
}

/// Fails so many times when it is asked which layout the store uses.
struct NoAnswer(AtomicUsize);

#[async_trait]
impl StoreHook for NoAnswer {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        let asks = matches!(op, StoreOp::Get { key: LAYOUT_KEY });
        if asks && self.0.load(Ordering::SeqCst) > 0 {
            self.0.fetch_sub(1, Ordering::SeqCst);
            return Err(StorageError::Backend("no answer".to_string()));
        }
        Ok(())
    }
}

/// Without an answer, a run must not take the store for one of 1.14, which
/// knows nothing of the uses.
#[tokio::test]
async fn no_repair_goes_by_a_layout_that_the_store_did_not_tell() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let namespace = &site.namespace;
        let (manifest, config, _) = push_healthy_image(case, namespace).await;
        let object = site.store.object_store();
        let blob_store = case.blob_store();
        let store = |failures| {
            let hooked = HookedStore::new(object.clone(), NoAnswer(AtomicUsize::new(failures)));
            Arc::new(MetadataStore::new(Arc::new(hooked), site.store.settings))
        };
        let apply = async |action| {
            let executor = test_executor(blob_store.clone(), store(1));
            executor.apply(action).await.unwrap();
        };

        let uses = config.use_namespace_dir(namespace);
        object.delete_prefix(&uses).await.unwrap();
        let record = namespace.revision_record_path(&manifest);
        object.delete(&record).await.unwrap();
        apply(Action::RecreateLink {
            namespace: namespace.clone(),
            link: LinkKind::Digest(manifest.clone()),
            target: manifest.clone(),
        })
        .await;
        let uses = site.store.uses(namespace, &config, Utc::now()).await;
        assert_eq!(uses.unwrap(), Uses::Recorded);

        // The new record does not tell of the layout by itself.
        let sink = Arc::new(test_executor(blob_store.clone(), site.store.clone()));
        let validator = Validator::new(blob_store.clone(), store(usize::MAX), sink, false);
        let validated = validator
            .validate_revision_record(namespace, &manifest)
            .await;
        assert!(validated.is_err(), "it went by a layout nobody told");

        let link = LinkKind::ReferencedBy(manifest.clone());
        site.store
            .insert_reference(namespace, &config, &link)
            .await
            .unwrap();
        apply(Action::RemoveBlobIndexLink {
            namespace: namespace.clone(),
            blob: config.clone(),
            link: link.clone(),
        })
        .await;
        let links = site
            .store
            .read_blob_index_namespace(namespace, &config)
            .await
            .unwrap();
        assert!(links.contains(&link), "{links:?}");

        // The push of an index that names the manifest.
        let index = Digest::sha256_of_bytes(b"index");
        site.put_use(&manifest, &index, UniqueId::at(Utc::now()))
            .await;
        apply(Action::DeleteOrphanManifest {
            namespace: namespace.clone(),
            digest: manifest.clone(),
        })
        .await;
        let kept = object.exists(&record).await.unwrap();
        assert!(kept, "the manifest is gone, although an index names it");
    })
    .await;
}

/// The sweeper cannot tell how old it is.
#[tokio::test]
async fn an_unreadable_session_goes_and_its_bytes_follow() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let site = Site::new(case).await;
        let id = UniqueId::at(Utc::now() - TimeDelta::hours(3));
        site.place(id, b"unknown").await;
        let blob_store = case.blob_store();
        let blobs = blob_store.object_store();
        let session = BlobId::from(id).session_path();
        blobs.put(&session, Bytes::from_static(b"{")).await.unwrap();

        let deleted = format!("delete corrupt blob store object '{session}'");
        let said = site.scrub().await;
        assert!(said.contains(&deleted), "{said:?}");
        site.scrub().await;
        site.collect().await;

        let digest = Digest::sha256_of_bytes(b"unknown");
        let bytes = blob_store.size_at(&digest, Placement::Id(id.into())).await;
        assert!(
            matches!(bytes, Err(RegistryError::BlobUnknown)),
            "{bytes:?}"
        );
    })
    .await;
}
