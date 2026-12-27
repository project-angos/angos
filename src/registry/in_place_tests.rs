//! What a client gets from a store that uploads blobs in place, and what one
//! that does not is asked for.

use std::collections::HashMap;
use std::fmt::Debug;
use std::io::Cursor;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures_util::TryStreamExt;
use serde_json::json;
use tokio::io::{AsyncWriteExt, duplex, empty};
use tokio::join;
use tokio::time::{Instant, advance, pause, resume, sleep};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use angos_cache::Config as CacheConfig;
use angos_extension_service::{ListNamespacesRequest, PageRequest, RevisionSelection, SortOrder};
use angos_oci::request::{
    BlobMount, CompleteUploadRequest, DeleteBlobRequest, DeleteManifestRequest,
    DeleteUploadRequest, GetBlobRequest, GetManifestRequest, HeadBlobRequest, HeadManifestRequest,
    MountBlobRequest, PatchUploadRequest, PutManifestRequest, StartUploadRequest,
    StartUploadTarget,
};
use angos_oci::{Algorithm, Digest, MediaType, Namespace, Reference, Tag, UploadSessionId};
use angos_oci_service::{BlobGet, BlobWritten, ManifestGet, StartUpload, UploadSession};
use angos_storage::test_util::{HookedStore, MemoryStore, StoreHook, StoreOp};
use angos_storage::{Error as StorageError, ObjectStore};

use crate::command::scrub;
use crate::registry::blob::cache_blob;
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{
    BLOBS_ROOT, BlobId, DATA_ROOT, DigestExt, LAYOUT_KEY, OWN_ROOT, OwnEntry, Placement, REF_ROOT,
    ReclaimEntry, UP_ROOT, USE_ROOT, UniqueId, UseEntry, parse_holder_key,
};
use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
use crate::registry::metadata_store::uses::Uses;
use crate::registry::metadata_store::{LinkKind, MetadataStore};
use crate::registry::repository::Config;
use crate::registry::test_utils::{
    BlobLayout, EVERY_LAYOUT, FSRegistryTestCase, FixedPresigner, RegistryTestCase,
    create_test_registry, create_test_registry_recording_pulls, for_each_backend,
    for_each_backend_in, metadata_store_over, received, referrers_request,
    repository_with_replication, start_upload, stored, switch_to_in_place_blobs, test_job_store,
    upload_blob,
};
use crate::registry::{Error, Registry, RegistryConfig, Repository, RepositoryResolver};
use crate::test_fixtures::client::test_client_config;
use crate::test_fixtures::configuration::parse_config;

/// The part size of the S3 test case.
const PART: usize = 5 * 1024 * 1024;

fn repo(name: &str) -> Namespace {
    Namespace::try_new(&format!("test-repo/{name}")).unwrap()
}

async fn patch(
    registry: &Registry,
    namespace: &Namespace,
    session_id: &UploadSessionId,
    chunk: &[u8],
) -> Result<UploadSession, Error> {
    let request = PatchUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
        content_range: None,
        content_length: Some(chunk.len() as u64),
    };
    registry
        .handle_patch_upload(request, Cursor::new(chunk.to_vec()))
        .await
}

/// Close an upload with its last `chunk`.
async fn close(
    registry: &Registry,
    namespace: &Namespace,
    session_id: &UploadSessionId,
    digest: &Digest,
    chunk: &[u8],
) -> Result<BlobWritten, Error> {
    let request = CompleteUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
        digest: digest.clone(),
        content_range: None,
        content_length: Some(chunk.len() as u64),
    };
    registry
        .handle_complete_upload(None, request, Cursor::new(chunk.to_vec()))
        .await
}

async fn cancel(
    registry: &Registry,
    namespace: &Namespace,
    session_id: &UploadSessionId,
) -> Result<(), Error> {
    let request = DeleteUploadRequest {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
    };
    registry.handle_cancel_upload(request).await.map(|_| ())
}

async fn head(registry: &Registry, namespace: &Namespace, digest: &Digest) -> Result<u64, Error> {
    let request = HeadBlobRequest {
        namespace: namespace.clone(),
        digest: digest.clone(),
        accepted_types: Vec::new(),
    };
    Ok(registry.handle_head_blob(request).await?.size)
}

async fn redirected(registry: &Registry, namespace: &Namespace, digest: &Digest) -> bool {
    let request = GetBlobRequest {
        namespace: namespace.clone(),
        digest: digest.clone(),
        accepted_types: Vec::new(),
        range: None,
    };
    let served = registry
        .handle_get_blob(None, request, /* allow_redirect= */ true)
        .await
        .unwrap();
    matches!(served, BlobGet::Redirect { .. })
}

/// A manifest naming `child` in `field`.
fn naming(field: &str, child: &Digest) -> Vec<u8> {
    let named = json!({
        "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
        "digest": child,
        "size": 7,
    });
    let body = json!({"schemaVersion": 2, field: [named]});
    body.to_string().into_bytes()
}

async fn push(
    registry: &Registry,
    namespace: &Namespace,
    tag: &str,
    manifest: &[u8],
) -> Result<Digest, Error> {
    let request = PutManifestRequest {
        namespace: namespace.clone(),
        reference: Reference::Tag(Tag::try_new(tag).unwrap()),
        content_type: Some(MediaType::oci_manifest()),
        tags: Vec::new(),
        source_ts: None,
    };
    let pushed = registry
        .handle_put_manifest(None, request, Cursor::new(manifest.to_vec()))
        .await?;
    Ok(pushed.digest)
}

async fn pull(
    registry: &Registry,
    namespace: &Namespace,
    reference: &Reference,
) -> Result<ManifestGet, Error> {
    let request = GetManifestRequest {
        namespace: namespace.clone(),
        reference: reference.clone(),
        accepted_types: Vec::new(),
    };
    registry
        .handle_get_manifest(None, request, /* allow_redirect= */ true)
        .await
}

/// The size a `HEAD` tells, after a `GET` that gives `manifest` itself.
async fn check_pull(
    registry: &Registry,
    namespace: &Namespace,
    reference: &Reference,
    manifest: &[u8],
) {
    let served = pull(registry, namespace, reference).await.unwrap();
    let ManifestGet::Content { bytes, .. } = served else {
        panic!("{reference} is a redirect");
    };
    assert_eq!(bytes, manifest, "{reference}");
    let request = HeadManifestRequest {
        namespace: namespace.clone(),
        reference: reference.clone(),
        accepted_types: Vec::new(),
    };
    let told = registry.handle_head_manifest(None, request).await.unwrap();
    assert_eq!(told.length, manifest.len() as u64, "{reference}");
}

async fn delete_manifest(
    registry: &Registry,
    namespace: &Namespace,
    digest: &Digest,
) -> Result<(), Error> {
    let request = DeleteManifestRequest {
        namespace: namespace.clone(),
        reference: Reference::Digest(digest.clone()),
        source_ts: None,
    };
    registry
        .handle_delete_manifest(None, request)
        .await
        .map(|_| ())
}

async fn delete(registry: &Registry, namespace: &Namespace, digest: &Digest) -> Result<(), Error> {
    let request = DeleteBlobRequest {
        namespace: namespace.clone(),
        digest: digest.clone(),
    };
    registry.handle_delete_blob(request).await.map(|_| ())
}

/// Whether the blob is mounted, rather than to be uploaded, for a client that
/// may read every namespace.
async fn mount(
    registry: &Registry,
    target: &Namespace,
    from: Option<&Namespace>,
    digest: &Digest,
) -> Result<bool, Error> {
    let mount = BlobMount {
        digest: digest.clone(),
        from: from.cloned(),
    };
    let readable = registry.mount_source_candidates(&mount).await?;
    let request = MountBlobRequest {
        namespace: target.clone(),
        mount,
    };
    let source = readable.into_iter().next();
    let started = registry.handle_mount_blob(None, request, source).await?;
    Ok(matches!(started, StartUpload::Completed(_)))
}

async fn mounts(
    registry: &Registry,
    target: &Namespace,
    source: &Namespace,
    digest: &Digest,
) -> bool {
    mount(registry, target, Some(source), digest).await.unwrap()
}

/// Push a whole blob with a `POST` that names its digest.
async fn post_whole(registry: &Registry, namespace: &Namespace, content: &[u8]) -> StartUpload {
    let request = StartUploadRequest {
        namespace: namespace.clone(),
        digest_algorithm: None,
        target: Some(StartUploadTarget {
            digest: Digest::sha256_of_bytes(content),
            content_length: Some(content.len() as u64),
        }),
    };
    registry
        .handle_start_upload(None, request, Cursor::new(content.to_vec()))
        .await
        .unwrap()
}

async fn keys(object: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    object.list_in_order(prefix).try_collect().await.unwrap()
}

/// The grants of `digest`, whoever holds them.
async fn grants(store: &MetadataStore, digest: &Digest) -> Vec<Placement> {
    keys(store.object_store(), &digest.own_dir())
        .await
        .iter()
        .filter_map(|key| match parse_holder_key(key)? {
            (_, OwnEntry::Grant { placement, .. }) => Some(placement),
            _ => None,
        })
        .collect()
}

/// Notes every call to a store and makes it take the time `each`. With the clock
/// paused, the time a request takes then tells how many calls it waits for one
/// after the other.
#[derive(Clone, Default)]
struct Calls {
    made: Arc<Mutex<Vec<String>>>,
    each: Duration,
}

impl Calls {
    fn over(&self, object: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(HookedStore::new(object.clone(), self.clone()))
    }

    /// Those that `request` makes.
    async fn of<T>(&self, request: impl Future<Output = T>) -> (Vec<String>, T) {
        self.made.lock().unwrap().clear();
        let answer = request.await;
        (self.made.lock().unwrap().clone(), answer)
    }

    /// How many in a row `request` waits for, and which it makes.
    async fn in_a_row<T>(&self, request: impl Future<Output = T>) -> (u128, Vec<String>, T) {
        let started = Instant::now();
        let (calls, answer) = self.of(request).await;
        let row = started.elapsed().as_millis() / self.each.as_millis();
        (row, calls, answer)
    }
}

#[async_trait]
impl StoreHook for Calls {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        self.made.lock().unwrap().push(format!("{op:?}"));
        if !self.each.is_zero() {
            sleep(self.each).await;
        }
        Ok(())
    }
}

/// Fails the first write below its root.
struct FailsOnce {
    root: &'static str,
    failed: AtomicBool,
}

#[async_trait]
impl StoreHook for FailsOnce {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        let hit = op.writes() && op.target().is_some_and(|key| key.starts_with(self.root));
        if hit && !self.failed.swap(true, Ordering::SeqCst) {
            return Err(StorageError::Backend("cut off".to_string()));
        }
        Ok(())
    }
}

/// What a client waits for grows with the calls a request makes one after the
/// other. In memory, for the clock must stand still between them; what each
/// costs on S3 is the storage crate's to pin.
#[tokio::test(start_paused = true)]
async fn a_request_waits_for_few_calls_in_a_row() {
    let calls = Calls {
        each: Duration::from_millis(100),
        ..Calls::default()
    };
    let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
    let metadata_store = metadata_store_over(calls.over(&memory()));
    switch_to_in_place_blobs(&metadata_store).await;
    let blob_store = Arc::new(BlobStore::new(
        calls.over(&memory()),
        Some((Arc::new(FixedPresigner), Duration::from_secs(60))),
    ));
    let registry = &*create_test_registry(blob_store, metadata_store.clone());
    let (app, other) = (&repo("app"), &repo("other"));
    let content = b"a layer";
    let digest = &Digest::sha256_of_bytes(content);

    let (head_miss, asked, missed) = calls.in_a_row(head(registry, app, digest)).await;
    assert!(matches!(missed, Err(Error::BlobUnknown)), "{missed:?}");
    assert_eq!(head_miss, 2, "HEAD of a new blob: {asked:?}");
    let (post, _, session_id) = calls.in_a_row(Box::pin(start_upload(registry, app))).await;
    let (chunk, asked, patched) = calls
        .in_a_row(patch(registry, app, &session_id, content))
        .await;
    patched.unwrap();
    assert_eq!(chunk, 3, "PATCH: {asked:?}");
    let (put, asked, closed) = calls
        .in_a_row(Box::pin(close(registry, app, &session_id, digest, b"")))
        .await;
    closed.unwrap();
    assert_eq!(put, 4, "PUT: {asked:?}");
    assert_eq!(
        (post, post + chunk + put),
        (1, 8),
        "a push in three requests"
    );

    let (get, asked, redirected) = calls.in_a_row(redirected(registry, app, digest)).await;
    assert!(redirected);
    assert_eq!(get, 1, "GET: {asked:?}");
    let (head_hit, asked, size) = calls.in_a_row(head(registry, app, digest)).await;
    assert_eq!(size.unwrap(), content.len() as u64);
    assert_eq!(head_hit, 1, "HEAD: {asked:?}");
    let (mount, asked, mounted) = calls.in_a_row(mounts(registry, other, app, digest)).await;
    assert!(mounted);
    assert_eq!(mount, 6, "mount: {asked:?}");
    let source = digest.own_namespace_dir(app);
    let resolved = asked.iter().filter(|call| call.contains(&source));
    assert_eq!(
        resolved.count(),
        2,
        "before the pending key and after: {asked:?}"
    );
    // A grant without the job that looks after it waits for a scrub.
    let put = |key: &str| {
        let puts = |call: &String| call.starts_with("Put ") && call.contains(key);
        asked.iter().position(puts).unwrap()
    };
    assert!(put("_jobs/pending/") < put(".grant."), "{asked:?}");

    // What 1.14 answers after ten calls, the `POST` included.
    let another = &repo("another");
    let session_id = start_upload(registry, another).await;
    let (stored, asked, closed) = calls
        .in_a_row(Box::pin(close(
            registry,
            another,
            &session_id,
            digest,
            content,
        )))
        .await;
    closed.unwrap();
    assert_eq!(stored, 8, "PUT of a stored blob: {asked:?}");
}

/// The same of manifests, which cost no more calls than they did in the layout
/// of 1.14 where they are pulled. A pull is in the history once it is answered.
#[tokio::test(start_paused = true)]
async fn a_manifest_waits_for_few_calls_in_a_row() {
    for layout in EVERY_LAYOUT {
        let calls = Calls {
            each: Duration::from_millis(100),
            ..Calls::default()
        };
        let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
        let metadata_store = metadata_store_over(calls.over(&memory()));
        if *layout == BlobLayout::InPlace {
            switch_to_in_place_blobs(&metadata_store).await;
        }
        let blob_store = Arc::new(BlobStore::new(calls.over(&memory()), None));
        let registry = &*create_test_registry_recording_pulls(blob_store, metadata_store.clone());
        let app = &repo("app");
        let layers = [
            &upload_blob(registry, app, b"a layer").await,
            &upload_blob(registry, app, b"another").await,
        ];

        // The second one moves the tag, and has to look at what it held.
        for layer in layers {
            let manifest = &naming("layers", layer);
            let (waves, asked, pushed) = calls
                .in_a_row(Box::pin(push(registry, app, "latest", manifest)))
                .await;
            let digest = pushed.unwrap();
            if *layout == BlobLayout::InPlace {
                assert_eq!(waves, 4, "PUT: {asked:?}");
            }

            // The tag costs the call that resolves it.
            for (reference, expected) in [
                (Reference::Tag(Tag::try_new("latest").unwrap()), 3),
                (Reference::Digest(digest), 2),
            ] {
                let request = HeadManifestRequest {
                    namespace: app.clone(),
                    reference: reference.clone(),
                    accepted_types: Vec::new(),
                };
                let head = registry.handle_head_manifest(None, request);
                let (row, asked, told) = calls.in_a_row(head).await;
                assert_eq!(told.unwrap().length, manifest.len() as u64);
                assert_eq!(row, expected, "HEAD {reference}, {layout:?}: {asked:?}");

                let get = Box::pin(pull(registry, app, &reference));
                let (row, asked, served) = calls.in_a_row(get).await;
                assert!(
                    matches!(&served, Ok(ManifestGet::Content { bytes, .. }) if bytes == manifest),
                    "GET {reference}, {layout:?}: {served:?}"
                );
                assert_eq!(row, expected, "GET {reference}, {layout:?}: {asked:?}");
                assert!(
                    asked.iter().any(|call| call.starts_with("Put ")),
                    "no pull of {reference} is recorded: {asked:?}"
                );
            }
            if *layout == BlobLayout::InPlace {
                let digest = &Digest::sha256_of_bytes(manifest);
                let (row, asked, deleted) = calls
                    .in_a_row(Box::pin(delete_manifest(registry, app, digest)))
                    .await;
                deleted.unwrap();
                assert_eq!(row, 8, "DELETE: {asked:?}");
            }
        }
    }
}

/// The history decides what retention keeps, so what cannot be recorded is not
/// served.
#[tokio::test]
async fn a_pull_that_cannot_be_recorded_fails() {
    let layer = b"a layer";
    let manifest = &naming("layers", &Digest::sha256_of_bytes(layer));
    let by_digest = Reference::Digest(Digest::sha256_of_bytes(manifest));
    for reference in &[Reference::Tag(Tag::try_new("latest").unwrap()), by_digest] {
        for layout in EVERY_LAYOUT {
            let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
            let hook = FailsOnce {
                root: "v2/ns/test-repo/app!atime",
                failed: AtomicBool::new(false),
            };
            let metadata_store = metadata_store_over(Arc::new(HookedStore::new(memory(), hook)));
            if *layout == BlobLayout::InPlace {
                switch_to_in_place_blobs(&metadata_store).await;
            }
            let blob_store = Arc::new(BlobStore::new(memory(), None));
            let registry = &*create_test_registry_recording_pulls(blob_store, metadata_store);
            let app = &repo("app");
            upload_blob(registry, app, layer).await;
            push(registry, app, "latest", manifest).await.unwrap();

            let refused = pull(registry, app, reference).await;
            assert!(matches!(refused, Err(Error::Internal(_))), "{refused:?}");
            check_pull(registry, app, reference, manifest).await;
        }
    }
}

/// A tag can outlive its manifest, and asking for one that is gone is no pull.
#[tokio::test]
async fn a_pull_that_finds_no_manifest_is_not_recorded() {
    for_each_backend(async |case| {
        let store = case.metadata_store();
        let registry = &*create_test_registry_recording_pulls(case.blob_store(), store.clone());
        let app = &repo("app");
        let layer = &upload_blob(registry, app, b"a layer").await;
        let manifest = &naming("layers", layer);
        let digest = push(registry, app, "latest", manifest).await.unwrap();
        store.delete_revision(app, &digest).await.unwrap();

        for reference in [
            Reference::Tag(Tag::try_new("latest").unwrap()),
            Reference::Digest(digest),
        ] {
            let served = pull(registry, app, &reference).await;
            assert!(matches!(served, Err(Error::ManifestUnknown)), "{served:?}");
            let request = HeadManifestRequest {
                namespace: app.clone(),
                reference: reference.clone(),
                accepted_types: Vec::new(),
            };
            let told = registry.handle_head_manifest(None, request).await;
            assert!(matches!(told, Err(Error::ManifestUnknown)), "{told:?}");

            let link = LinkKind::from(&reference);
            let (pulls, _) = store.read_access_entries(app, &link, 0, 10).await.unwrap();
            assert!(pulls.is_empty(), "{reference}: {pulls:?}");
        }
    })
    .await;
}

/// The copy at the digest path is for 1.14, and may be missing for a moment.
#[tokio::test]
async fn a_manifest_is_read_from_its_record() {
    for_each_backend(async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let layer = &upload_blob(registry, app, b"a layer").await;
        let image = &naming("layers", layer);
        let digest = &push(registry, app, "latest", image).await.unwrap();
        // The fallback tag by which older clients list what refers to `layer`.
        let index = &naming("manifests", digest);
        let fallback = layer.referrers_fallback_tag();
        let parent = push(registry, app, fallback.as_ref(), index).await.unwrap();

        let store = &registry.metadata_store;
        let record = store.revision_record(app, digest).await.unwrap().unwrap();
        assert_eq!(record.body.unwrap().as_bytes(), image);
        assert_eq!(record.nonce.is_some(), store.known_switched());
        for (digest, body) in [(digest, image), (&parent, index)] {
            assert_eq!(registry.blob_store.read(digest).await.unwrap(), *body);
            registry.blob_store.delete_blob(digest).await.unwrap();
        }

        for reference in [
            Reference::Tag(Tag::try_new("latest").unwrap()),
            Reference::Digest(digest.clone()),
        ] {
            check_pull(registry, app, &reference, image).await;
        }
        let referrers = async |subject: &Digest| -> Vec<Digest> {
            let request = referrers_request(app, subject);
            let listed = registry.list_referrers(None, &request).await.unwrap();
            listed.items.into_iter().map(|one| one.digest).collect()
        };
        assert_eq!(referrers(layer).await, slice::from_ref(digest));
        // No referrer record tells of it, so its body has to.
        let size = registry
            .resolve_referrer_descriptor(app, &parent, digest.clone(), None)
            .await
            .map(|described| described.size);
        assert_eq!(size, Some(image.len() as u64));
        let selection = RevisionSelection::Digest(digest.clone());
        let listed = registry
            .handle_list_revisions(app, selection)
            .await
            .unwrap();
        let [entry] = listed.manifests.as_slice() else {
            panic!("{listed:?}");
        };
        let parents = entry.parents.iter().map(|parent| &parent.digest);
        assert_eq!(parents.collect::<Vec<_>>(), [&parent.to_string()]);

        let subject = json!({
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": digest,
            "size": image.len(),
        });
        let report = json!({"schemaVersion": 2, "layers": [], "subject": subject});
        let report = report.to_string().into_bytes();
        let report = &push(registry, app, "report", &report).await.unwrap();
        registry.blob_store.delete_blob(report).await.unwrap();
        assert_eq!(referrers(digest).await, slice::from_ref(report));
        delete_manifest(registry, app, report).await.unwrap();
        assert_eq!(referrers(digest).await, []);
        delete_manifest(registry, app, digest).await.unwrap();
        delete(registry, app, layer).await.unwrap();
    })
    .await;
}

/// A redirect only spares the server a body it has yet to read, and the client
/// must find it there.
#[tokio::test]
async fn only_a_manifest_stored_before_1_15_is_redirected_to() {
    let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
    let metadata_store = metadata_store_over(memory());
    let blob_store = Arc::new(BlobStore::new(
        memory(),
        Some((Arc::new(FixedPresigner), Duration::from_secs(60))),
    ));
    let registry = &*create_test_registry(blob_store, metadata_store.clone());
    let app = &repo("app");
    let layer = upload_blob(registry, app, b"a layer").await;
    let manifest = &naming("layers", &layer);
    let digest = &push(registry, app, "latest", manifest).await.unwrap();
    let by_digest = &Reference::Digest(digest.clone());
    check_pull(registry, app, by_digest, manifest).await;

    let mut record = metadata_store
        .revision_record(app, digest)
        .await
        .unwrap()
        .unwrap();
    record.body = None;
    metadata_store
        .overwrite_revision(app, digest, &record)
        .await
        .unwrap();
    let served = pull(registry, app, by_digest).await.unwrap();
    assert!(
        matches!(&served, ManifestGet::Redirect { location, .. } if location.contains(&digest.blob_path())),
        "{served:?}"
    );
    check_pull(
        registry,
        app,
        &Reference::Tag(Tag::try_new("latest").unwrap()),
        manifest,
    )
    .await;
}

/// JSON has to be UTF-8, but no parser insists on it where it does not look, and
/// 1.14 stored such a manifest. No record can hold it.
fn not_utf_8(subject: &Digest) -> Vec<u8> {
    let subject = json!({
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "digest": subject,
        "size": 7,
        "comment": "?",
    });
    let body = json!({"schemaVersion": 2, "layers": [], "subject": subject});
    let mut manifest = body.to_string().into_bytes();
    let ignored = manifest.iter().position(|byte| *byte == b'?').unwrap();
    manifest[ignored] = 0xff;
    manifest
}

/// A scrub of 1.14 deletes a body without references, and whoever finds a
/// record reads the body.
#[tokio::test]
async fn a_push_stores_first_what_the_rest_rests_on() {
    for (layout, root) in [
        (BlobLayout::Former, REF_ROOT),
        (BlobLayout::InPlace, BLOBS_ROOT),
    ] {
        let cut_off = || -> Arc<dyn ObjectStore> {
            let failed = AtomicBool::new(false);
            let memory = Arc::new(MemoryStore::default());
            Arc::new(HookedStore::new(memory, FailsOnce { root, failed }))
        };
        let store = metadata_store_over(cut_off());
        if layout == BlobLayout::InPlace {
            switch_to_in_place_blobs(&store).await;
        }
        let blob_store = Arc::new(BlobStore::new(cut_off(), None));
        let registry = &*create_test_registry(blob_store.clone(), store.clone());
        let app = &repo("app");

        let manifest = &not_utf_8(&Digest::sha256_of_bytes(b"an image"));
        let digest = &Digest::sha256_of_bytes(manifest);
        let pushed = push(registry, app, "latest", manifest).await;
        assert!(matches!(pushed, Err(Error::Internal(_))), "{pushed:?}");
        assert!(blob_store.size(digest).await.is_err(), "{layout:?}");
        let recorded = store.revision_exists(app, digest).await.unwrap();
        assert!(!recorded, "{layout:?}");
        push(registry, app, "latest", manifest).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_manifest_that_is_not_utf_8_is_served_as_it_was_pushed() {
    for layout in EVERY_LAYOUT {
        let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
        let metadata_store = metadata_store_over(memory());
        let switched = *layout == BlobLayout::InPlace;
        if switched {
            switch_to_in_place_blobs(&metadata_store).await;
        }
        let blob_store = Arc::new(BlobStore::new(memory(), None));
        let registry = &*create_test_registry(blob_store, metadata_store.clone());
        let app = &repo("app");
        let layer = upload_blob(registry, app, b"a layer").await;
        let manifest = not_utf_8(&layer);
        push(registry, app, "latest", &manifest).await.unwrap();
        check_pull(
            registry,
            app,
            &Reference::Tag(Tag::try_new("latest").unwrap()),
            &manifest,
        )
        .await;

        // A job may be about to delete the copy that an earlier push left.
        let digest = &Digest::sha256_of_bytes(&manifest);
        let reclaim = ReclaimEntry {
            nonce: UniqueId::generate(),
            placement: Placement::Digest,
        };
        metadata_store.put_reclaim(digest, &reclaim).await.unwrap();
        let started = Instant::now();
        let job = async {
            sleep(Duration::from_secs(2)).await;
            let shadow = registry.blob_store.object_store();
            shadow.delete(&digest.blob_path()).await.unwrap();
            metadata_store
                .delete_reclaim(digest, &reclaim)
                .await
                .unwrap();
        };
        if switched {
            let (pushed, ()) = join!(push(registry, app, "latest", &manifest), job);
            pushed.unwrap();
            assert!(started.elapsed() >= Duration::from_secs(2));
            check_pull(
                registry,
                app,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                &manifest,
            )
            .await;
        }
    }
}

/// Lets a request's time go by once, before the first listing of who holds a
/// blob.
struct SlowOnce {
    by: Duration,
    slowed: AtomicBool,
}

#[async_trait]
impl StoreHook for SlowOnce {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        let hit = !op.writes() && op.target().is_some_and(|key| key.starts_with(OWN_ROOT));
        if hit && !self.slowed.swap(true, Ordering::SeqCst) {
            sleep(self.by).await;
        }
        Ok(())
    }
}

/// The collector takes what a push wrote longer ago for a crash's leftovers.
#[tokio::test(start_paused = true)]
async fn a_push_that_outlasts_a_request_tells_again_what_it_uses() {
    let memory = Arc::new(MemoryStore::default());
    let seeds = metadata_store_over(memory.clone());
    switch_to_in_place_blobs(&seeds).await;
    let blob_store = Arc::new(BlobStore::new(Arc::new(MemoryStore::default()), None));
    let app = &repo("app");
    let seeding = create_test_registry(blob_store.clone(), seeds.clone());
    let layer = &upload_blob(&seeding, app, b"a layer").await;

    let window = seeds.settings.request_window().to_std().unwrap();
    let hook = SlowOnce {
        by: window + Duration::from_secs(1),
        slowed: AtomicBool::new(false),
    };
    let slow = metadata_store_over(Arc::new(HookedStore::new(memory, hook)));
    let registry = &*create_test_registry(blob_store, slow);
    let started = Utc::now();
    let manifest = &naming("layers", layer);
    let digest = &push(registry, app, "latest", manifest).await.unwrap();

    let record = seeds.revision_record(app, digest).await.unwrap().unwrap();
    let nonce = record.nonce.unwrap();
    assert!(nonce.created_at() - started > seeds.settings.request_window());
    let uses = keys(seeds.object_store(), &layer.use_namespace_dir(app)).await;
    let kept = UseEntry {
        manifest: digest.clone(),
        nonce,
    };
    assert_eq!(uses, [kept.to_string()]);
}

/// Once the record is gone, nothing but a job tells that its blobs lost a use.
#[tokio::test]
async fn a_manifest_delete_cut_off_leaves_its_job() {
    let object: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let seeds = metadata_store_over(object.clone());
    switch_to_in_place_blobs(&seeds).await;
    let blob_store = Arc::new(BlobStore::new(Arc::new(MemoryStore::default()), None));
    let seeding = &*create_test_registry(blob_store.clone(), seeds);
    let app = &repo("app");
    let layer = upload_blob(seeding, app, b"a layer").await;
    let manifest = naming("layers", &layer);
    let digest = &push(seeding, app, "latest", &manifest).await.unwrap();
    assert_eq!(keys(&object, "_jobs/pending/gc").await.len(), 0);

    let hook = FailsOnce {
        root: "v2/ns/test-repo/app!rev",
        failed: AtomicBool::new(false),
    };
    let metadata_store = metadata_store_over(Arc::new(HookedStore::new(object.clone(), hook)));
    let registry = &*create_test_registry(blob_store, metadata_store);
    let cut_off = delete_manifest(registry, app, digest).await;
    assert!(matches!(cut_off, Err(Error::Internal(_))), "{cut_off:?}");
    assert_eq!(keys(&object, "_jobs/pending/gc").await.len(), 1);
}

/// Whether `call` is about a key that a store keeping the former layout never
/// has. 1.14 would quarantine it.
fn of_the_new_layout(call: &str) -> bool {
    // No job of any queue is asked for here, those of the collector being new.
    let roots = [LAYOUT_KEY, OWN_ROOT, USE_ROOT, DATA_ROOT, UP_ROOT, "_jobs/"];
    roots.iter().any(|root| call.contains(root))
}

/// The option is off by default, and then a store must stay as 1.14 knows it:
/// nothing new is written, and nothing new is asked for but where the former
/// layout has no answer.
#[tokio::test]
async fn a_store_that_did_not_switch_never_sees_the_new_layout() {
    for_each_backend_in(&[BlobLayout::Former], async |case| {
        let calls = Calls::default();
        let metadata_store = metadata_store_over(calls.over(case.metadata_store().object_store()));
        let blobs = calls.over(case.blob_store().object_store());
        let registry = &*create_test_registry(
            Arc::new(BlobStore::new(blobs, None)),
            metadata_store.clone(),
        );
        // What it asks at most once a minute.
        assert!(!metadata_store.switched().await);
        let (app, other) = (&repo("app"), &repo("other"));
        let layer = [vec![1; PART], b"tail".to_vec()].concat();
        let digest = &Digest::sha256_of_bytes(&layer);

        let (asked, ()) = calls
            .of(async {
                let session_id = &start_upload(registry, app).await;
                patch(registry, app, session_id, &layer[..PART])
                    .await
                    .unwrap();
                let size = received(registry, app, session_id).await.unwrap();
                assert_eq!(size, PART as u64);
                close(registry, app, session_id, digest, b"tail")
                    .await
                    .unwrap();
                let size = head(registry, app, digest).await.unwrap();
                assert_eq!(size, layer.len() as u64);
                assert!(stored(registry, app, digest).await.unwrap() == layer);
                assert!(mounts(registry, other, app, digest).await);
                assert!(!mounts(registry, other, app, &Digest::sha256_of_bytes(b"none")).await);
                let abandoned = &start_upload(registry, app).await;
                patch(registry, app, abandoned, b"never closed")
                    .await
                    .unwrap();
                cancel(registry, app, abandoned).await.unwrap();
                let posted = post_whole(registry, app, b"in one request").await;
                assert!(matches!(posted, StartUpload::Completed(_)), "{posted:?}");
                let fetched = b"from an upstream";
                cache_blob(
                    &registry.collector,
                    other,
                    &Digest::sha256_of_bytes(fetched),
                    Box::new(Cursor::new(fetched)),
                    fetched.len() as u64,
                )
                .await
                .unwrap();
                let layer = &Digest::sha256_of_bytes(b"in one request");
                let manifest = &naming("layers", layer);
                let image = push(registry, app, "latest", manifest).await.unwrap();
                for reference in [
                    Reference::Tag(Tag::try_new("latest").unwrap()),
                    Reference::Digest(image.clone()),
                ] {
                    check_pull(registry, app, &reference, manifest).await;
                }
                delete_manifest(registry, app, &image).await.unwrap();
                delete(registry, app, digest).await.unwrap();
            })
            .await;
        assert!(asked.len() > 20, "{asked:?}");
        let new: Vec<_> = asked
            .iter()
            .filter(|call| of_the_new_layout(call))
            .collect();
        assert!(new.is_empty(), "{new:?}");

        let (asked, missed) = calls
            .of(async {
                [
                    head(registry, app, digest).await.map(|_| ()),
                    stored(registry, app, digest).await.map(|_| ()),
                    delete(registry, app, digest).await,
                ]
            })
            .await;
        for missed in missed {
            assert!(matches!(missed, Err(Error::BlobUnknown)), "{missed:?}");
        }
        let new: Vec<_> = asked
            .iter()
            .filter(|call| of_the_new_layout(call))
            .collect();
        assert_eq!(new.len(), 3, "each looks for a grant: {new:?}");
        assert!(new.iter().all(|call| call.starts_with("List ")), "{new:?}");

        let mut left = keys(case.blob_store().object_store(), "").await;
        left.extend(keys(case.metadata_store().object_store(), "").await);
        left.retain(|key| of_the_new_layout(key));
        assert!(left.is_empty(), "{left:?}");
    })
    .await;
}

#[track_caller]
fn assert_unknown<T: Debug>(answer: &Result<T, Error>) {
    assert!(
        matches!(answer, Err(Error::BlobUploadUnknown)),
        "{answer:?}"
    );
}

/// A client that lost the answer to its closing request asks again, with the
/// body it sent or without. Nothing else can be asked of the upload.
#[tokio::test]
async fn a_closing_request_can_be_repeated() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let layer = [vec![1; PART], vec![2; PART], b"tail".to_vec()].concat();
        let digest = &Digest::sha256_of_bytes(&layer);
        let session_id = &start_upload(registry, app).await;
        for chunk in layer[..2 * PART].chunks(PART) {
            patch(registry, app, session_id, chunk).await.unwrap();
        }
        for tail in [&b"tail"[..], b"tail", b""] {
            let closed = close(registry, app, session_id, digest, tail).await;
            assert_eq!(closed.unwrap().digest, *digest);
            assert!(stored(registry, app, digest).await.unwrap() == layer);
        }
        let grants = grants(&registry.metadata_store, digest).await;
        assert_eq!(grants.len(), 1, "{grants:?}");

        let other = &Digest::sha256_of_bytes(b"another");
        let closed = close(registry, app, session_id, other, b"tail").await;
        assert!(matches!(closed, Err(Error::DigestInvalid)), "{closed:?}");
        assert_unknown(&patch(registry, app, session_id, b"more").await);
        assert_unknown(&received(registry, app, session_id).await);
        // Not an error, but too late.
        cancel(registry, app, session_id).await.unwrap();
        assert!(stored(registry, app, digest).await.unwrap() == layer);

        // The first one may still be at work.
        let session_id = &start_upload(registry, app).await;
        patch(registry, app, session_id, LAYER).await.unwrap();
        let digest = &Digest::sha256_of_bytes(LAYER);
        let (first, again) = join!(
            close(registry, app, session_id, digest, b""),
            close(registry, app, session_id, digest, b""),
        );
        first.and(again).unwrap();
        assert_eq!(stored(registry, app, digest).await.unwrap(), LAYER);
    })
    .await;
}

/// Fails the first write that shows `at`, and every call after it.
#[derive(Clone)]
struct Dies {
    at: &'static str,
    dead: Arc<AtomicBool>,
}

#[async_trait]
impl StoreHook for Dies {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if op.writes() && format!("{op:?}").contains(self.at) {
            self.dead.store(true, Ordering::SeqCst);
        }
        if self.dead.load(Ordering::SeqCst) {
            return Err(StorageError::Backend("dead".to_string()));
        }
        Ok(())
    }
}

/// A body that the store has already is only read to check it, and what came in
/// chunks before the closing request told goes at once.
#[tokio::test]
async fn a_blob_the_store_has_is_not_kept_twice() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (app, content) = (&repo("app"), b"a layer");
        let digest = &upload_blob(case.registry(), app, content).await;
        let object = case.blob_store().object_store().clone();
        let copies = async || {
            let mut copies = 0;
            for root in [DATA_ROOT, UP_ROOT] {
                for key in keys(&object, root).await {
                    let held = object.get(&format!("{root}/{key}")).await.unwrap();
                    copies += usize::from(held == content);
                }
            }
            copies
        };
        let calls = Calls::default();
        let blob_store = Arc::new(BlobStore::new(calls.over(&object), None));
        let registry = &*create_test_registry(blob_store.clone(), case.metadata_store());

        for namespace in [app, &repo("other")] {
            let whole = &start_upload(registry, namespace).await;
            let wrong = close(registry, namespace, whole, digest, b"another").await;
            assert!(matches!(wrong, Err(Error::DigestInvalid)), "{wrong:?}");
            let (asked, closed) = calls
                .of(close(registry, namespace, whole, digest, content))
                .await;
            closed.unwrap();
            let mut on_data = asked.iter().filter(|call| call.contains(DATA_ROOT));
            assert!(on_data.all(|call| call.starts_with("Head ")), "{asked:?}");

            let chunked = &start_upload(registry, namespace).await;
            patch(registry, namespace, chunked, content).await.unwrap();
            assert_eq!(copies().await, 2);
            close(registry, namespace, chunked, digest, b"")
                .await
                .unwrap();
            assert_eq!(copies().await, 1);

            assert_eq!(stored(registry, namespace, digest).await.unwrap(), content);
            for session_id in [whole, chunked] {
                assert_unknown(&received(registry, namespace, session_id).await);
                // The answer to the first request was lost.
                close(registry, namespace, session_id, digest, b"")
                    .await
                    .unwrap();
            }
        }
        let open = blob_store.open_in_place_uploads().await.unwrap();
        assert!(open.is_empty(), "{open:?}");
    })
    .await;
}

/// A server that died while it looked whether the bytes can go is in the way of
/// everyone who would hold them, and for longer than a client tries.
#[tokio::test]
async fn an_upload_counts_on_no_bytes_that_may_go() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, store) = (case.registry(), &case.metadata_store());
        let (app, content) = (&repo("app"), b"a layer");
        let digest = &upload_blob(registry, &repo("other"), content).await;
        let placement = grants(store, digest).await[0];
        let nonce = UniqueId::generate();
        let reclaim = ReclaimEntry { nonce, placement };
        store.put_reclaim(digest, &reclaim).await.unwrap();

        let session_id = &start_upload(registry, app).await;
        close(registry, app, session_id, digest, content)
            .await
            .unwrap();
        let own = store.list_own(app, digest).await.unwrap().grants();
        assert_ne!(own[0].key.placement(), placement);
    })
    .await;
}

/// The server dies once it closed the upload and before the namespace holds the
/// bytes, when only the claim may tell what they are. The client sends the end
/// of its blob to another one again, or asks for the lost answer without.
#[tokio::test]
async fn a_closing_request_cut_off_before_its_grant_can_be_repeated() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        for (cut, at) in ["/session", "FinishUpload", ".grant."].iter().enumerate() {
            for (sent, end) in [("sent", ""), ("sent", "end"), ("", "end"), ("", "")] {
                for sent_again in [true, false] {
                    let context = format!("{at}, '{sent}' and '{end}', again: {sent_again}");
                    let app = &repo(&format!("cut{cut}/0{sent}{end}-{sent_again}"));
                    // Not the same blob twice, or a later one finds it stored.
                    let sent = sent.replace("sent", &context);
                    let end = end.replace("end", &context);
                    let whole = [&sent[..], &end].concat();
                    let digest = &Digest::sha256_of_bytes(&whole);
                    let session_id = &start_upload(case.registry(), app).await;
                    if !sent.is_empty() {
                        patch(case.registry(), app, session_id, sent.as_bytes())
                            .await
                            .unwrap();
                    }

                    let hook = Dies {
                        at,
                        dead: Arc::default(),
                    };
                    let dying = |object: &Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
                        Arc::new(HookedStore::new(object.clone(), hook.clone()))
                    };
                    let blob_store = BlobStore::new(dying(case.blob_store().object_store()), None);
                    let metadata_store =
                        metadata_store_over(dying(case.metadata_store().object_store()));
                    assert!(metadata_store.switched().await);
                    let server = &*create_test_registry(Arc::new(blob_store), metadata_store);
                    let closed = close(server, app, session_id, digest, end.as_bytes()).await;
                    assert!(
                        matches!(closed, Err(Error::Internal(_))),
                        "{context}: {closed:?}"
                    );

                    let registry = case.registry();
                    assert!(stored(registry, app, digest).await.is_err(), "{context}");
                    let end = if sent_again { &end[..] } else { "" };
                    close(registry, app, session_id, digest, end.as_bytes())
                        .await
                        .unwrap_or_else(|e| panic!("{context}: {e}"));
                    let stored = stored(registry, app, digest).await.unwrap();
                    assert_eq!(stored, whole.as_bytes(), "{context}");
                    // The empty blob comes again.
                    let metadata = registry.metadata_store.object_store();
                    metadata.delete_prefix(&digest.own_dir()).await.unwrap();
                }
            }
        }
    })
    .await;
}

/// Fails to put together what the requests of a staged upload wrote.
struct NeverCompletes;

#[async_trait]
impl StoreHook for NeverCompletes {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        match op {
            StoreOp::CompleteUpload { .. } => Err(StorageError::Backend("cut off".to_string())),
            _ => Ok(()),
        }
    }
}

/// The sweeper finds what a staged upload leaves by its new session. Without
/// the old one no request finishes it twice.
#[tokio::test]
async fn a_staged_upload_cut_off_at_its_end_is_the_sweepers() {
    for_each_backend_in(&[BlobLayout::Former], async |case| {
        let app = &repo("app");
        let session_id = &start_upload(case.registry(), app).await;
        patch(case.registry(), app, session_id, LAYER)
            .await
            .unwrap();
        switch_to_in_place_blobs(&case.metadata_store()).await;

        let object = case.blob_store().object_store().clone();
        let hooked = Arc::new(HookedStore::new(object.clone(), NeverCompletes));
        let blob_store = Arc::new(BlobStore::new(hooked, None));
        let registry = &*create_test_registry(blob_store, case.metadata_store());
        let digest = &Digest::sha256_of_bytes(LAYER);
        let closed = close(registry, app, session_id, digest, b"").await;
        assert!(matches!(closed, Err(Error::Internal(_))), "{closed:?}");
        let sessions = keys(&object, UP_ROOT).await;
        assert_eq!(sessions.len(), 1, "{sessions:?}");
        assert_unknown(&close(registry, app, session_id, digest, b"").await);
    })
    .await;
}

/// An upload that 1.14 began, or a process that had yet to learn of the switch,
/// ends as any other: its blob is where an in-place one is, and nothing staged
/// is left. A second one of the same blob takes the bytes of the first.
#[tokio::test]
async fn an_upload_open_when_the_store_switches_can_be_finished() {
    for_each_backend_in(&[BlobLayout::Former], async |case| {
        let (registry, app, other) = (case.registry(), &repo("app"), &repo("other"));
        let layer = [vec![1; PART], vec![2; PART], b"tail".to_vec()].concat();
        let digest = &Digest::sha256_of_bytes(&layer);
        let mut sessions = Vec::new();
        for namespace in [app, other] {
            let session_id = start_upload(registry, namespace).await;
            assert!(BlobId::try_from(&session_id).is_err());
            patch(registry, namespace, &session_id, &layer[..PART])
                .await
                .unwrap();
            sessions.push((namespace, session_id));
        }
        switch_to_in_place_blobs(&registry.metadata_store).await;

        for (namespace, session_id) in &sessions {
            patch(registry, namespace, session_id, &layer[PART..2 * PART])
                .await
                .unwrap();
            let size = received(registry, namespace, session_id).await.unwrap();
            assert_eq!(size, 2 * PART as u64);
            // The second request asks for the lost answer to the first.
            for tail in [&b"tail"[..], b""] {
                close(registry, namespace, session_id, digest, tail)
                    .await
                    .unwrap();
            }
            assert!(stored(registry, namespace, digest).await.unwrap() == layer);
            let unknown = &Digest::sha256_of_bytes(b"never uploaded");
            let closed = close(registry, namespace, session_id, unknown, b"").await;
            assert_unknown(&closed);
        }

        let grants = grants(&registry.metadata_store, digest).await;
        assert!(
            matches!(grants[..], [Placement::Id(a), Placement::Id(b)] if a == b),
            "{grants:?}"
        );
        // The second found the blob stored. The session of the first names what
        // it wrote until the sweeper comes.
        let left = keys(case.blob_store().object_store(), "").await;
        let below = |root: &str| left.iter().filter(|key| key.starts_with(root)).count();
        assert_eq!(
            (below(DATA_ROOT), below(UP_ROOT), left.len()),
            (1, 1, 2),
            "{left:?}"
        );
    })
    .await;
}

/// Its id is no secret, and what is idle for long the sweeper may be about to
/// take.
#[tokio::test]
async fn an_upload_is_for_its_namespace_and_not_for_ever() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let blob_store = case.blob_store();
        let content = b"a layer";
        let digest = &Digest::sha256_of_bytes(content);
        let session_id = &start_upload(registry, app).await;
        patch(registry, app, session_id, content).await.unwrap();
        let id = BlobId::try_from(session_id).unwrap();
        let refused = async |namespace: &Namespace| {
            assert_unknown(&received(registry, namespace, session_id).await);
            assert_unknown(&patch(registry, namespace, session_id, b"more").await);
            assert_unknown(&close(registry, namespace, session_id, digest, b"").await);
            assert_unknown(&cancel(registry, namespace, session_id).await);
        };
        refused(&repo("other")).await;

        let window = case.metadata_store().settings.request_window();
        let mut session = blob_store.in_place_session(id).await.unwrap().unwrap();
        for (idle, usable) in [(window + TimeDelta::minutes(1), false), (window / 2, true)] {
            session.last_activity = Utc::now() - idle;
            blob_store.put_in_place_session(id, &session).await.unwrap();
            if usable {
                close(registry, app, session_id, digest, b"").await.unwrap();
            } else {
                refused(app).await;
            }
        }
        assert_eq!(stored(registry, app, digest).await.unwrap(), content);

        // The session of one with no byte may not have reached the disk.
        let session_id = &start_upload(registry, app).await;
        let id = BlobId::try_from(session_id).unwrap();
        let object = blob_store.object_store();
        object.put(&id.session_path(), Bytes::new()).await.unwrap();
        assert_unknown(&received(registry, app, session_id).await);
    })
    .await;
}

#[tokio::test]
async fn a_cancelled_upload_leaves_no_bytes_and_takes_none() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let content = vec![7; PART + 1];
        let digest = &Digest::sha256_of_bytes(&content);
        let session_id = &start_upload(registry, app).await;
        patch(registry, app, session_id, &content).await.unwrap();

        cancel(registry, app, session_id).await.unwrap();
        cancel(registry, app, session_id).await.unwrap();
        let data = keys(case.blob_store().object_store(), DATA_ROOT).await;
        assert!(data.is_empty(), "{data:?}");
        let open = case.blob_store().open_in_place_uploads().await.unwrap();
        assert!(open.is_empty(), "{open:?}");
        assert_unknown(&received(registry, app, session_id).await);
        assert_unknown(&patch(registry, app, session_id, &content).await);
        assert_unknown(&close(registry, app, session_id, digest, b"").await);
    })
    .await;
}

/// Finished uploads stay for hours, and are many more than the open ones. The
/// key that tells them may be missing, and only the session is to be believed.
#[tokio::test]
async fn the_listings_read_the_sessions_of_open_uploads_alone() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let calls = Calls::default();
        let blob_store = BlobStore::new(calls.over(case.blob_store().object_store()), None);
        let registry = &*create_test_registry(Arc::new(blob_store), case.metadata_store());
        let app = &repo("app");
        for content in 0..20_u8 {
            upload_blob(registry, app, &[content]).await;
        }
        let open = start_upload(registry, app).await;

        let page = PageRequest::default();
        let listings = async || {
            let repositories = registry.handle_list_repositories(SortOrder::Asc, page, &|_| true);
            assert_eq!(repositories.await.unwrap().total, 1);
            let request = ListNamespacesRequest {
                repository: Namespace::try_new("test-repo").unwrap(),
                under: None,
                order: SortOrder::Asc,
                page,
            };
            let namespaces = registry.handle_list_namespaces(request, &|_| true).await;
            assert_eq!(namespaces.unwrap().namespaces[0].upload_count, Some(1));
            let uploads = registry.handle_list_uploads(app, page).await.unwrap();
            let ids = uploads.uploads.iter().map(|upload| &upload.session_id);
            assert!(ids.eq([&open]), "{:?}", uploads.uploads);
        };
        let reads = async || {
            let (asked, ()) = calls.of(listings()).await;
            asked.iter().filter(|call| call.starts_with("Get ")).count()
        };
        assert_eq!(reads().await, 3, "one of each listing");

        let object = case.blob_store().object_store().clone();
        for name in keys(&object, UP_ROOT).await {
            if name.ends_with("/closed") {
                object.delete(&format!("{UP_ROOT}/{name}")).await.unwrap();
            }
        }
        assert_eq!(reads().await, 3 * 21);
    })
    .await;
}

/// The write that has its session say so may be lost.
#[tokio::test]
async fn cancelling_a_finished_upload_is_no_error_and_leaves_its_bytes() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, blob_store) = (case.registry(), case.blob_store());
        let app = &repo("app");
        let session_id = &start_upload(registry, app).await;
        patch(registry, app, session_id, LAYER).await.unwrap();
        let id = BlobId::try_from(session_id).unwrap();
        let session = blob_store.in_place_session(id).await.unwrap().unwrap();
        let closed = blob_store.close_in_place(id, &session).await.unwrap();
        blob_store
            .finish_in_place(id, &session.progress, closed)
            .await
            .unwrap();

        cancel(registry, app, session_id).await.unwrap();
        let data = blob_store.object_store().get(&id.data_path()).await;
        assert_eq!(data.unwrap(), LAYER);
    })
    .await;
}

/// For up to a minute a process goes on in the former layout, while clients
/// come with what another one gave them.
#[tokio::test]
async fn a_process_that_missed_the_switch_learns_of_it_from_a_request() {
    for_each_backend_in(&[BlobLayout::Former], async |case| {
        let unaware = async || {
            let object = case.metadata_store().object_store().clone();
            let metadata_store = metadata_store_over(object);
            assert!(!metadata_store.switched().await);
            create_test_registry(case.blob_store(), metadata_store)
        };
        let reads = unaware().await;
        let asks = unaware().await;
        let deletes = unaware().await;
        let patches = unaware().await;
        let closes = unaware().await;
        let pushes = unaware().await;
        let pulls = unaware().await;
        switch_to_in_place_blobs(&case.metadata_store()).await;
        let (registry, app) = (case.registry(), &repo("app"));
        let content = b"a layer";
        let digest = &upload_blob(registry, app, content).await;
        let session_id = &start_upload(registry, app).await;

        assert_eq!(stored(&reads, app, digest).await.unwrap(), content);
        let size = head(&asks, app, digest).await.unwrap();
        assert_eq!(size, content.len() as u64);
        delete(&deletes, app, digest).await.unwrap();
        assert!(stored(registry, app, digest).await.is_err());
        patch(&patches, app, session_id, content).await.unwrap();
        close(&closes, app, session_id, digest, b"").await.unwrap();
        assert_eq!(stored(registry, app, digest).await.unwrap(), content);
        // Its manifest would else go without a use of the blob.
        let manifest = &naming("layers", digest);
        let image = push(&pushes, app, "latest", manifest).await.unwrap();
        let now = Utc::now() + case.metadata_store().settings.request_window() * 3;
        let uses = case.metadata_store().uses(app, digest, now).await;
        assert_eq!(uses.unwrap(), Uses::Recorded);
        check_pull(&pulls, app, &Reference::Digest(image), manifest).await;
        for registry in [reads, asks, deletes, patches, closes, pushes, pulls] {
            assert!(registry.metadata_store.known_switched());
        }
    })
    .await;
}

/// No request bounds how long an upstream takes, and the sweeper ends what is
/// idle.
#[tokio::test(start_paused = true)]
async fn a_slow_cache_fill_keeps_its_session_alive() {
    let calls = Calls::default();
    let metadata_store = metadata_store_over(Arc::new(MemoryStore::default()));
    switch_to_in_place_blobs(&metadata_store).await;
    let memory: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let blob_store = Arc::new(BlobStore::new(calls.over(&memory), None));
    let registry = &*create_test_registry(blob_store, metadata_store.clone());
    let app = &repo("app");
    let content = b"a layer";
    let digest = &Digest::sha256_of_bytes(content);

    let window = metadata_store.settings.request_window().to_std().unwrap();
    let (body, mut upstream) = duplex(1);
    let fetch = Box::pin(cache_blob(
        &registry.collector,
        app,
        digest,
        Box::new(body),
        content.len() as u64,
    ));
    let (asked, (cached, ())) = calls
        .of(async {
            join!(fetch, async {
                sleep(window * 3 + window / 4).await;
                upstream.write_all(content).await.unwrap();
            })
        })
        .await;
    cached.unwrap();
    let told = asked
        .iter()
        .filter(|call| call.starts_with("Put ") && call.contains("/session"));
    assert_eq!(told.count(), 1 + 6 + 1, "{asked:?}");
    assert_eq!(stored(registry, app, digest).await.unwrap(), content);
}

/// Nor does it bound what the store becomes meanwhile.
#[tokio::test]
async fn a_cache_fill_during_which_the_store_switches_ends_in_place() {
    for_each_backend_in(&[BlobLayout::Former], async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let content = b"a layer";
        let digest = &Digest::sha256_of_bytes(content);
        let (body, mut upstream) = duplex(1);
        let length = content.len() as u64;
        let fetch = cache_blob(&registry.collector, app, digest, Box::new(body), length);
        let (cached, ()) = join!(fetch, async {
            upstream.write_all(&content[..3]).await.unwrap();
            switch_to_in_place_blobs(&registry.metadata_store).await;
            upstream.write_all(&content[3..]).await.unwrap();
        });
        cached.unwrap();

        assert_eq!(stored(registry, app, digest).await.unwrap(), content);
        let grants = grants(&registry.metadata_store, digest).await;
        assert!(matches!(grants[..], [Placement::Id(_)]), "{grants:?}");
        let left = keys(case.blob_store().object_store(), "").await;
        assert_eq!(left.len(), 2, "its bytes and its session: {left:?}");
    })
    .await;
}

/// Nor how old the answer of the store gets by which it began.
#[tokio::test(start_paused = true)]
async fn a_cache_fill_that_outlasts_the_answer_of_the_store_keeps_nothing() {
    let silent = Silent::default();
    let memory: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let metadata = Arc::new(HookedStore::new(memory, silent.clone()));
    let blobs: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let blob_store = Arc::new(BlobStore::new(blobs.clone(), None));
    let registry = &*create_test_registry(blob_store, metadata_store_over(metadata));
    let (app, digest) = (&repo("app"), &Digest::sha256_of_bytes(LAYER));

    let (body, mut upstream) = duplex(1);
    let length = LAYER.len() as u64;
    let fetch = cache_blob(&registry.collector, app, digest, Box::new(body), length);
    let (cached, ()) = join!(fetch, async {
        upstream.write_all(&LAYER[..3]).await.unwrap();
        silent.on.store(true, Ordering::SeqCst);
        sleep(Duration::from_secs(5 * 60 + 1)).await;
        upstream.write_all(&LAYER[3..]).await.unwrap();
    });
    assert!(matches!(cached, Err(Error::Internal(_))), "{cached:?}");
    assert_eq!(keys(&blobs, "").await, Vec::<String>::new());
}

/// An upload is hashed as its session says, so a closing request that names
/// another algorithm cannot be answered, nor its body be taken back.
#[tokio::test]
async fn a_closing_request_of_another_algorithm_leaves_the_upload_as_it_was() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, app) = (case.registry(), &repo("app"));
        let content = b"a layer";
        let request = StartUploadRequest {
            namespace: app.clone(),
            digest_algorithm: Some(Algorithm::Sha512),
            target: None,
        };
        let started = registry.handle_start_upload(None, request, empty()).await;
        let Ok(StartUpload::Session(UploadSession { session_id, .. })) = started else {
            panic!("no session: {started:?}");
        };
        patch(registry, app, &session_id, &content[..3])
            .await
            .unwrap();

        let blobs = case.blob_store().object_store().clone();
        let before = keys(&blobs, "").await;
        let sha256 = &Digest::sha256_of_bytes(content);
        let refused = close(registry, app, &session_id, sha256, &content[3..]).await;
        assert!(matches!(refused, Err(Error::DigestInvalid)), "{refused:?}");
        assert_eq!(keys(&blobs, "").await, before);
        assert_eq!(received(registry, app, &session_id).await.unwrap(), 3);
        let sha512 = &Digest::from_bytes(Algorithm::Sha512, content);
        close(registry, app, &session_id, sha512, &content[3..])
            .await
            .unwrap();
        assert_eq!(stored(registry, app, sha512).await.unwrap(), content);
    })
    .await;
}

/// A registry whose `mirror` pulls through `upstream`, beside the hosted
/// `test-repo`.
async fn mirroring(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    upstream: &MockServer,
) -> Arc<Registry> {
    let config = Config {
        upstream: vec![test_client_config(upstream.uri())],
        ..Default::default()
    };
    let cache = CacheConfig::Memory.to_backend().unwrap();
    let mirror = Repository::try_new("mirror", &config, &cache, DEFAULT_MAX_MANIFEST_SIZE_BYTES)
        .await
        .unwrap();
    let hosted = repository_with_replication("test-repo", Vec::new());
    let repositories = HashMap::from([
        ("mirror".to_string(), mirror),
        ("test-repo".to_string(), hosted),
    ]);
    let resolver = RepositoryResolver::try_new(Arc::new(repositories)).unwrap();
    let config = RegistryConfig::new(test_job_store(&metadata_store));
    Registry::new(blob_store, metadata_store, Arc::new(resolver), config)
}

/// Have `upstream` answer a `GET` of what `name` is in its `app`.
async fn serve(upstream: &MockServer, name: &str, body: &[u8]) {
    let media_type = MediaType::oci_manifest();
    Mock::given(method("GET"))
        .and(path(format!("/v2/app/{name}")))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, media_type.as_ref()))
        .mount(upstream)
        .await;
}

/// A manifest that a mirror caches names what its upstream likes, which may be
/// a blob that only a private namespace has. The mirror does not get it for
/// that, whatever comes after.
#[tokio::test]
async fn a_mirror_gets_no_blob_from_a_manifest_that_names_it() {
    let case = FSRegistryTestCase::new();
    let store = case.metadata_store();
    let content = b"a private layer";
    let digest = &Digest::sha256_of_bytes(content);
    let upstream = MockServer::start().await;
    let one = naming("layers", digest);
    let two = [&one[..], b"\n"].concat();
    let cache = naming("manifests", digest);
    for (tag, manifest) in [("one", &one), ("two", &two), ("cache", &cache)] {
        serve(&upstream, &format!("manifests/{tag}"), manifest).await;
    }
    let registry = &*mirroring(case.blob_store(), store.clone(), &upstream).await;
    let (private, mirror) = (&repo("private"), &Namespace::try_new("mirror/app").unwrap());
    let check = async |when: &str| {
        let own = keys(store.object_store(), &digest.own_namespace_dir(mirror)).await;
        assert!(own.is_empty(), "{when}: {own:?}");
        let told = head(registry, mirror, digest).await;
        assert!(matches!(told, Err(Error::BlobUnknown)), "{when}: {told:?}");
        let served = stored(registry, mirror, digest).await;
        assert!(
            matches!(served, Err(Error::BlobUnknown)),
            "{when}: {served:?}"
        );
    };

    pull(
        registry,
        mirror,
        &Reference::Tag(Tag::try_new("one").unwrap()),
    )
    .await
    .unwrap();
    upload_blob(registry, private, content).await;
    assert!(store.has_backed_reference(mirror, digest).await.unwrap());
    check("before the switch").await;
    switch_to_in_place_blobs(&store).await;
    check("after the switch").await;
    for tag in ["two", "cache"] {
        pull(
            registry,
            mirror,
            &Reference::Tag(Tag::try_new(tag).unwrap()),
        )
        .await
        .unwrap();
        check(tag).await;
    }
    let request = StartUploadRequest {
        namespace: mirror.clone(),
        digest_algorithm: None,
        target: Some(StartUploadTarget {
            digest: digest.clone(),
            content_length: None,
        }),
    };
    let started = registry.handle_start_upload(None, request, empty()).await;
    assert!(
        matches!(started, Ok(StartUpload::Session(_))),
        "{started:?}"
    );
    check("an upload").await;

    let config = parse_config(&format!(
        r#"
        [blob_store.fs]
        root_dir = "{}"

        [metadata_store.fs]
        root_dir = "{}"

        [cache.memory]

        [server]
        bind_address = "0.0.0.0"

        [repository."test-repo"]

        [[repository.mirror.upstream]]
        url = "{}"
        "#,
        case.blob_root().display(),
        case.metadata_root().display(),
        upstream.uri(),
    ))
    .unwrap();
    let options = scrub::Options {
        dry_run: false,
        concurrency: 4,
        delete_unknown: false,
    };
    let mut scrub = scrub::Command::try_new(&options, &config).await.unwrap();
    scrub.run().await.unwrap();
    check("a scrub").await;
    let later = Utc::now() + store.settings.gc_window() * 10;
    registry
        .collector
        .evaluate(mirror, digest, later)
        .await
        .unwrap();
    check("the collector").await;
    assert_eq!(stored(registry, private, digest).await.unwrap(), content);
}

/// Can lose the answer to which layout it has, and counts what may change it.
#[derive(Clone, Default)]
struct Silent {
    on: Arc<AtomicBool>,
    writes: Arc<AtomicUsize>,
}

#[async_trait]
impl StoreHook for Silent {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        if op.writes() {
            self.writes.fetch_add(1, Ordering::SeqCst);
        }
        if self.on.load(Ordering::SeqCst) && op.target() == Some(LAYOUT_KEY) {
            return Err(StorageError::Backend("no answer".to_string()));
        }
        Ok(())
    }
}

const LAYER: &[u8] = b"a layer";
const UPSTREAM_LAYER: &[u8] = b"an upstream layer";

/// What each request answers that writes the former layout, or that tells a
/// client that a blob is there. `app` holds [`LAYER`] and a manifest naming it,
/// and the first bytes of it are in the session of `session_id`.
async fn answers_of_writers(
    registry: &Registry,
    app: &Namespace,
    session_id: &UploadSessionId,
) -> [(&'static str, Result<(), Error>); 11] {
    let layer = &Digest::sha256_of_bytes(LAYER);
    let manifest = &naming("layers", layer);
    let image = &Digest::sha256_of_bytes(manifest);
    let request = StartUploadRequest {
        namespace: app.clone(),
        digest_algorithm: None,
        target: None,
    };
    let started = registry.handle_start_upload(None, request, empty()).await;
    let request = StartUploadRequest {
        namespace: app.clone(),
        digest_algorithm: None,
        target: Some(StartUploadTarget {
            digest: layer.clone(),
            content_length: None,
        }),
    };
    let known = registry.handle_start_upload(None, request, empty()).await;
    let patched = patch(registry, app, session_id, b"more").await;
    let closed = close(registry, app, session_id, layer, &LAYER[3..]).await;
    let mounted = mount(registry, &repo("other"), Some(app), layer).await;
    let request = MountBlobRequest {
        namespace: repo("other"),
        mount: BlobMount {
            digest: layer.clone(),
            from: None,
        },
    };
    let granted = registry
        .handle_mount_blob(None, request, Some(app.clone()))
        .await;
    let pushed = push(registry, app, "new", manifest).await;
    let fetched = cache_blob(
        &registry.collector,
        &Namespace::try_new("mirror/app").unwrap(),
        &Digest::sha256_of_bytes(UPSTREAM_LAYER),
        Box::new(Cursor::new(UPSTREAM_LAYER)),
        UPSTREAM_LAYER.len() as u64,
    )
    .await;
    [
        ("POST", started.map(|_| ())),
        ("POST of a blob that is there", known.map(|_| ())),
        ("PATCH", patched.map(|_| ())),
        ("PUT", closed.map(|_| ())),
        ("mount", mounted.map(|_| ())),
        ("mount from a source that was found", granted.map(|_| ())),
        ("push", pushed.map(|_| ())),
        ("cache fill", fetched),
        ("HEAD", head(registry, app, layer).await.map(|_| ())),
        (
            "manifest DELETE",
            delete_manifest(registry, app, image).await,
        ),
        ("DELETE", delete(registry, app, layer).await),
    ]
}

/// The store may have switched since its last answer, and the collector waits
/// for no write of the former layout that rests on one older than five minutes.
/// Nobody who only pulls has to know.
#[tokio::test]
async fn a_store_that_does_not_say_its_layout_soon_takes_no_writes() {
    let silent = Silent::default();
    let memory = || -> Arc<dyn ObjectStore> {
        let memory = Arc::new(MemoryStore::default());
        Arc::new(HookedStore::new(memory, silent.clone()))
    };
    let (objects, blobs) = (memory(), Arc::new(BlobStore::new(memory(), None)));
    let store = metadata_store_over(objects.clone());
    let upstream = MockServer::start().await;
    let fetched = &Digest::sha256_of_bytes(UPSTREAM_LAYER);
    let mirrored = &naming("layers", fetched);
    let cached = Digest::sha256_of_bytes(mirrored);
    serve(&upstream, &format!("manifests/{cached}"), mirrored).await;
    serve(&upstream, &format!("blobs/{fetched}"), UPSTREAM_LAYER).await;
    let registry = &*mirroring(blobs.clone(), store.clone(), &upstream).await;
    let (app, other) = (&repo("app"), &repo("other"));
    let mirror = &Namespace::try_new("mirror/app").unwrap();
    let layer = &upload_blob(registry, app, LAYER).await;
    let manifest = &naming("layers", layer);
    push(registry, app, "latest", manifest).await.unwrap();
    let session_id = &start_upload(registry, app).await;
    patch(registry, app, session_id, &LAYER[..3]).await.unwrap();

    let refuses_writes = async |registry: &Registry| {
        let before = silent.writes.load(Ordering::SeqCst);
        for (request, answer) in answers_of_writers(registry, app, session_id).await {
            assert!(
                matches!(answer, Err(Error::Internal(_))),
                "{request}: {answer:?}"
            );
        }
        assert_eq!(silent.writes.load(Ordering::SeqCst), before);
    };
    let serves_pulls = async |registry: &Registry| {
        check_pull(
            registry,
            app,
            &Reference::Tag(Tag::try_new("latest").unwrap()),
            manifest,
        )
        .await;
        assert_eq!(stored(registry, app, layer).await.unwrap(), LAYER);
        let reference = Reference::Digest(cached.clone());
        let served = pull(registry, mirror, &reference).await.unwrap();
        assert!(
            matches!(&served, ManifestGet::Content { bytes, .. } if bytes == mirrored),
            "{served:?}"
        );
        let served = stored(registry, mirror, fetched).await;
        assert_eq!(served.unwrap(), UPSTREAM_LAYER);
    };
    let wait = async |time| {
        pause();
        advance(time).await;
        resume();
    };

    silent.on.store(true, Ordering::SeqCst);
    wait(Duration::from_secs(4 * 60 + 45)).await;
    upload_blob(registry, other, b"by an answer that stands").await;
    wait(Duration::from_secs(16)).await;
    refuses_writes(registry).await;
    serves_pulls(registry).await;
    // One that never had an answer.
    let started = &*mirroring(blobs, metadata_store_over(objects), &upstream).await;
    refuses_writes(started).await;
    serves_pulls(started).await;
    assert!(!store.revision_exists(mirror, &cached).await.unwrap());

    silent.on.store(false, Ordering::SeqCst);
    for registry in [registry, started] {
        assert!(mount(registry, other, Some(app), layer).await.unwrap());
        push(registry, app, "new", manifest).await.unwrap();
        serves_pulls(registry).await;
        assert!(store.revision_exists(mirror, &cached).await.unwrap());
    }
    close(registry, app, session_id, layer, &LAYER[3..])
        .await
        .unwrap();
}

/// The collector looks whether the bytes can go while the client still sends its
/// body, and takes its marker back, for another namespace holds them.
#[tokio::test]
async fn a_push_of_a_stored_blob_waits_for_a_look_of_the_collector() {
    for_each_backend_in(&[BlobLayout::InPlace], async |case| {
        let (registry, store) = (case.registry(), &case.metadata_store());
        let (app, content) = (&repo("app"), b"a layer");
        let digest = &upload_blob(registry, &repo("other"), content).await;
        let placement = grants(store, digest).await[0];
        let session_id = &start_upload(registry, app).await;
        let request = CompleteUploadRequest {
            namespace: app.clone(),
            session_id: session_id.clone(),
            digest: digest.clone(),
            content_range: None,
            content_length: Some(content.len() as u64),
        };
        let (body, mut client) = duplex(1024);
        let look = async {
            // The request has seen by then that the bytes are there.
            sleep(Duration::from_millis(500)).await;
            let nonce = UniqueId::generate();
            let reclaim = ReclaimEntry { nonce, placement };
            store.put_reclaim(digest, &reclaim).await.unwrap();
            client.write_all(content).await.unwrap();
            client.shutdown().await.unwrap();
            sleep(Duration::from_millis(300)).await;
            store.delete_reclaim(digest, &reclaim).await.unwrap();
        };

        let closing = registry.handle_complete_upload(None, request, body);
        let (closed, ()) = join!(closing, look);

        closed.unwrap();
        assert_eq!(stored(registry, app, digest).await.unwrap(), content);
        assert_eq!(grants(store, digest).await, [placement; 2]);
    })
    .await;
}

/// The key of the former layout tells that the namespace holds the blob. The
/// manifests that once named it may be many, and a client must not wait for them.
#[tokio::test(start_paused = true)]
async fn a_head_of_a_blob_from_before_the_switch_waits_for_no_manifest() {
    let calls = Calls {
        each: Duration::from_millis(100),
        ..Calls::default()
    };
    let memory = || -> Arc<dyn ObjectStore> { Arc::new(MemoryStore::default()) };
    let metadata_store = metadata_store_over(calls.over(&memory()));
    let blob_store = Arc::new(BlobStore::new(calls.over(&memory()), None));
    let registry = &*create_test_registry(blob_store, metadata_store.clone());
    let app = &repo("app");
    let layer = &upload_blob(registry, app, b"a layer").await;
    for number in 0..3_u8 {
        let link = LinkKind::ReferencedBy(Digest::sha256_of_bytes([number]));
        metadata_store
            .insert_reference(app, layer, &link)
            .await
            .unwrap();
    }
    switch_to_in_place_blobs(&metadata_store).await;

    let (row, asked, size) = calls.in_a_row(head(registry, app, layer)).await;
    assert_eq!(size.unwrap(), 7);
    assert_eq!(row, 3, "{asked:?}");
}
