use std::io::Cursor;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use tokio::time::sleep;
use tracing::subscriber::set_default;
use uuid::Uuid;

use angos_oci::request::{DeleteBlobRequest, PutManifestRequest};
use angos_oci::{Digest, Namespace, Reference, Tag};
use angos_storage::Error as StorageError;
use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};

use crate::command::maintenance::action::{ATIME_CONCURRENCY, Action, LOST_AND_FOUND_PREFIX};
use crate::command::maintenance::executor::ActionSink;
use crate::command::maintenance::test_helper::test_executor;
use crate::command::maintenance::walk;
use crate::command::scrub::validate::link::chunk_writes;
use crate::command::scrub::validate::{Pass, Validator};
use crate::jobs::Queue;
use crate::jobs::store::{JobEnvelope, LockKey, job_lock_key_index_path};
use crate::registry::Error as RegistryError;
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{DigestExt, NamespaceExt, REF_ROOT, TagEntryKind, atime_entry_name};
use crate::registry::metadata_store::access_time::ATIME_CHUNK_CAP;
use crate::registry::metadata_store::record::RevisionRecord;
use crate::registry::metadata_store::{
    AccessEntry, LinkKind, MetadataStore, PullHistoryConfig, Settings,
};
use crate::registry::test_utils::{
    RegistryTestCase, create_test_registry_with, for_each_former_backend as for_each_backend,
    fs_test_stack, media_type, put_blob_direct, put_manifest_direct, upload_blob,
};
use crate::test_fixtures::logging::LogCapture;

/// Run the three walk passes over the test case's stores with `sink`,
/// mirroring `Command::run`.
async fn run_passes(
    blob_store: &Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    sink: Arc<dyn ActionSink>,
) {
    run_passes_with(blob_store, metadata_store, sink, false).await;
}

/// `run_passes` with the `--delete-unknown` disposition made explicit.
async fn run_passes_with(
    blob_store: &Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    sink: Arc<dyn ActionSink>,
    delete_unknown: bool,
) -> Arc<Validator> {
    let validator = Arc::new(Validator::new(
        blob_store.clone(),
        metadata_store.clone(),
        sink,
        delete_unknown,
    ));

    let meta_objects = metadata_store.object_store();
    let passes = [
        (Pass::MetadataLinks, "", meta_objects),
        (Pass::MetadataReferences, REF_ROOT, meta_objects),
        (Pass::Blob, "", blob_store.object_store()),
    ];
    for (pass, prefix, objects) in passes {
        let validator = &validator;
        walk::for_each_key(objects, prefix, 4, |key| async move {
            validator.process(pass, &key).await;
        })
        .await
        .expect("walk pass");
    }
    validator
}

/// Full scrub with a real executor: repairs are applied.
async fn scrub_apply(test_case: &dyn RegistryTestCase) {
    let blob_store = test_case.blob_store();
    let metadata_store = test_case.metadata_store();
    let sink: Arc<dyn ActionSink> =
        Arc::new(test_executor(blob_store.clone(), metadata_store.clone()));
    run_passes(&blob_store, &metadata_store, sink).await;
}

/// Capture-only scrub: returns the actions a run would apply.
async fn scrub_capture(test_case: &dyn RegistryTestCase) -> Vec<Action> {
    let blob_store = test_case.blob_store();
    let metadata_store = test_case.metadata_store();
    let sink = Arc::new(Mutex::new(Vec::new()));
    run_passes(
        &blob_store,
        &metadata_store,
        sink.clone() as Arc<dyn ActionSink>,
    )
    .await;
    sink.lock().unwrap().drain(..).collect()
}

/// Push a healthy image (config and layer blobs, manifest, `v1` tag) through
/// the real write path, so every link, back-reference, and grant exists.
async fn push_healthy_image(
    test_case: &dyn RegistryTestCase,
    namespace: &Namespace,
) -> (Digest, Digest, Digest) {
    let registry = test_case.registry();
    let config_bytes = br#"{"healthy":true}"#;
    let layer_bytes = b"healthy-layer-bytes";
    let config_digest = upload_blob(registry, namespace, config_bytes).await;
    let layer_digest = upload_blob(registry, namespace, layer_bytes).await;

    let manifest = format!(
        r#"{{
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {{
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": "{config_digest}",
            "size": {}
        }},
        "layers": [{{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "{layer_digest}",
            "size": {}
        }}]
    }}"#,
        config_bytes.len(),
        layer_bytes.len(),
    );
    let response = put_manifest_direct(
        registry,
        namespace,
        &Reference::Tag(Tag::try_new("v1").unwrap()),
        Some(&media_type("application/vnd.oci.image.manifest.v1+json")),
        manifest.as_bytes(),
    )
    .await
    .expect("healthy push");
    (response.digest, config_digest, layer_digest)
}

/// A referrer lives as a record of its own, so its link check has to consult
/// the record, or every attestation is recreated on every run.
#[tokio::test]
async fn an_attested_image_emits_zero_actions() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/attested").unwrap();
        let (subject_digest, config_digest, layer_digest) =
            push_healthy_image(test_case, namespace).await;
        let blob_store = test_case.blob_store();
        let sizes = async |digest: &Digest| blob_store.read(digest).await.unwrap().len();
        let (subject_size, config_size, layer_size) = (
            sizes(&subject_digest).await,
            sizes(&config_digest).await,
            sizes(&layer_digest).await,
        );

        // An attestation is a manifest naming another as its `subject`, which
        // is what makes the write path record a referrer.
        let attestation = format!(
            r#"{{
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "artifactType": "application/vnd.dev.cosign.artifact.sig.v1+json",
        "config": {{
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": "{config_digest}",
            "size": {config_size}
        }},
        "layers": [{{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "{layer_digest}",
            "size": {layer_size}
        }}],
        "subject": {{
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": "{subject_digest}",
            "size": {subject_size}
        }}
    }}"#
        );
        let attestation_digest = put_manifest_direct(
            test_case.registry(),
            namespace,
            &Reference::Digest(Digest::sha256_of_bytes(attestation.as_bytes())),
            Some(&media_type("application/vnd.oci.image.manifest.v1+json")),
            attestation.as_bytes(),
        )
        .await
        .expect("attestation push")
        .digest;

        let metadata_store = test_case.metadata_store();
        metadata_store
            .object_store()
            .head(&namespace.referrer_record_path(&subject_digest, &attestation_digest))
            .await
            .expect("the push must record the referrer");

        let actions = scrub_capture(test_case).await;
        assert!(
            actions.is_empty(),
            "an attested image is healthy and must produce zero actions, got: {:?}",
            actions.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    })
    .await;
}

#[tokio::test]
async fn scrub_regrants_missing_per_referrer_entries() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/heal-links").unwrap();
        let (manifest_digest, config_digest, layer_digest) =
            push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        // Break the config and layer pins out-of-band.
        let entry = LinkKind::ReferencedBy(manifest_digest.clone());
        for digest in [&config_digest, &layer_digest] {
            metadata_store
                .remove_reference(namespace, digest, &entry)
                .await
                .unwrap();
        }

        scrub_apply(test_case).await;

        for digest in [&config_digest, &layer_digest] {
            let links = metadata_store
                .read_blob_index_namespace(namespace, digest)
                .await
                .unwrap();
            assert!(
                links.contains(&entry),
                "the per-referrer entry on '{digest}' must be re-granted"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn scrub_recreates_a_missing_revision_record_for_a_tag() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/heal-digest").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        let digest_link = LinkKind::Digest(manifest_digest.clone());
        metadata_store
            .object_store()
            .delete(&namespace.revision_record_path(&manifest_digest))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store
                .read_link(namespace, &digest_link)
                .await
                .is_ok(),
            "the tag's revision record must be recreated"
        );
    })
    .await;
}

#[tokio::test]
async fn tag_targeting_missing_blob_is_removed() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/dangling-tag").unwrap();
        let metadata_store = test_case.metadata_store();

        // A bare entry, with no reference key: scrub must heal the tag without
        // the index a digest delete finds tags through.
        let ghost_digest = Digest::sha256_of_bytes(b"never-uploaded");
        let key = namespace.tag_entry_path(
            &Tag::try_new("dangling").unwrap(),
            Utc::now(),
            TagEntryKind::Set,
            &ghost_digest,
        );
        metadata_store
            .object_store()
            .put(&key, Bytes::from_static(b"{}"))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store
                .read_link(namespace, &LinkKind::Tag(Tag::try_new("dangling").unwrap()))
                .await
                .is_err(),
            "a tag targeting missing bytes must be removed"
        );
    })
    .await;
}

/// With `allow_missing_manifest_references` the push path drops the
/// link and grant for a digest the namespace does not own, so it gains no
/// cross-namespace read access. Scrub re-derives child links from the manifest
/// body and must not hand back what the write path withheld.
#[tokio::test]
async fn withheld_cross_namespace_reference_is_not_regranted() {
    for_each_backend(async |test_case| {
        let owner = &Namespace::try_new("test-repo/withheld-owner").unwrap();
        let borrower = &Namespace::try_new("test-repo/withheld-borrower").unwrap();
        let blob_store = test_case.blob_store();
        let metadata_store = test_case.metadata_store();

        // `owner` uploads the layer and config; `borrower` never references
        // either, so it holds no grant on them.
        let (_, config_digest, layer_digest) = push_healthy_image(test_case, owner).await;

        // A permissive push into `borrower` naming the same digests: the pins
        // on them are withheld, the revision record is written.
        let permissive =
            create_test_registry_with(blob_store.clone(), metadata_store.clone(), false);
        let manifest = format!(
            r#"{{
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {{
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": "{config_digest}",
                "size": 16
            }},
            "layers": [{{
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": "{layer_digest}",
                "size": 19
            }}]
        }}"#
        );
        permissive
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: borrower.clone(),
                    reference: Reference::Tag(Tag::try_new("borrowed").unwrap()),
                    content_type: Some(media_type("application/vnd.oci.image.manifest.v1+json")),
                    tags: vec![],
                    source_ts: None,
                },
                Cursor::new(manifest.into_bytes()),
            )
            .await
            .expect("permissive push");

        for digest in [&layer_digest, &config_digest] {
            assert!(
                metadata_store
                    .read_blob_index_namespace(borrower, digest)
                    .await
                    .is_err(),
                "the permissive push must withhold the grant on '{digest}'"
            );
        }

        scrub_apply(test_case).await;

        for digest in [&layer_digest, &config_digest] {
            assert!(
                metadata_store
                    .read_blob_index_namespace(borrower, digest)
                    .await
                    .is_err(),
                "scrub granted '{borrower}' read access to '{digest}' that the push withheld"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn stale_reference_entry_is_removed() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/stale-entry").unwrap();
        let (_, _, layer_digest) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        // A `Layer` phantom would alias the healthy self-entry and assert
        // nothing, so the phantom names a tag instead.
        let phantom = LinkKind::Tag(Tag::try_new("phantom-tag").unwrap());
        metadata_store
            .insert_reference(namespace, &layer_digest, &phantom)
            .await
            .unwrap();

        scrub_apply(test_case).await;

        let links = metadata_store
            .read_blob_index_namespace(namespace, &layer_digest)
            .await
            .unwrap();
        assert!(
            !links.contains(&phantom),
            "a reference entry whose referring revision is gone must be removed"
        );
    })
    .await;
}

/// A dangling reference younger than the grace period may belong to a push
/// between its reference wave and its commit, so scrub must leave it alone.
#[tokio::test]
async fn young_dangling_ref_entry_is_kept() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/young-entry").unwrap();
        let (_, _, layer_digest) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        let phantom = LinkKind::Tag(Tag::try_new("phantom-tag").unwrap());
        metadata_store
            .insert_reference(namespace, &layer_digest, &phantom)
            .await
            .unwrap();

        // Same stores, but a scrub whose grace period is real.
        let graced = Arc::new(MetadataStore::new(
            metadata_store.object_store().clone(),
            Settings {
                gc_grace_secs: 300,
                ..Settings::default()
            },
        ));
        let blob_store = test_case.blob_store();
        let sink: Arc<dyn ActionSink> = Arc::new(test_executor(blob_store.clone(), graced.clone()));
        run_passes(&blob_store, &graced, sink).await;

        let links = metadata_store
            .read_blob_index_namespace(namespace, &layer_digest)
            .await
            .unwrap();
        assert!(
            links.contains(&phantom),
            "a dangling entry inside the grace period must be kept"
        );
    })
    .await;
}

/// Link repairs derived from a young revision (here: a removed per-referrer
/// entry) may race a push between its waves, so a graced scrub defers them.
#[tokio::test]
async fn young_revision_defers_link_repairs() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/young-revision").unwrap();
        let (manifest_digest, _, layer_digest) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        let entry = LinkKind::ReferencedBy(manifest_digest.clone());
        metadata_store
            .remove_reference(namespace, &layer_digest, &entry)
            .await
            .unwrap();

        let graced = Arc::new(MetadataStore::new(
            metadata_store.object_store().clone(),
            Settings {
                gc_grace_secs: 300,
                ..Settings::default()
            },
        ));
        let blob_store = test_case.blob_store();
        let sink = Arc::new(Mutex::new(Vec::new()));
        run_passes(&blob_store, &graced, sink.clone() as Arc<dyn ActionSink>).await;
        let deferred = sink.lock().unwrap().is_empty();
        assert!(
            deferred,
            "repairs on a revision inside the grace period must wait for the next run"
        );

        // The grace-0 store the fixture built repairs it immediately.
        scrub_apply(test_case).await;
        let links = metadata_store
            .read_blob_index_namespace(namespace, &layer_digest)
            .await
            .unwrap();
        assert!(
            links.contains(&entry),
            "the entry must be re-granted once the grace period is out of scope"
        );
    })
    .await;
}

/// A tag whose entry is inside the grace period can be observed mid-delete
/// (tombstone not yet landed, revision record already gone); a graced scrub
/// must not derive repairs from it.
#[tokio::test]
async fn young_tag_defers_target_repairs() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/young-tag").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        let record = namespace.revision_record_path(&manifest_digest);
        metadata_store.object_store().delete(&record).await.unwrap();

        let graced = Arc::new(MetadataStore::new(
            metadata_store.object_store().clone(),
            Settings {
                gc_grace_secs: 300,
                ..Settings::default()
            },
        ));
        let blob_store = test_case.blob_store();
        let sink = Arc::new(Mutex::new(Vec::new()));
        run_passes(&blob_store, &graced, sink.clone() as Arc<dyn ActionSink>).await;
        let deferred = sink.lock().unwrap().is_empty();
        assert!(
            deferred,
            "repairs behind a tag entry inside the grace period must wait"
        );
    })
    .await;
}

/// The run marker is the one key a writer and the collector both consult;
/// a scrub walk must never quarantine a live one.
#[tokio::test]
async fn a_live_gc_marker_survives_the_walk() {
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let digest = Digest::sha256_of_bytes(b"marker-covered blob");
        metadata_store
            .with_gc_claim(&digest, &digest, async |_| {
                scrub_apply(test_case).await;
                assert!(
                    metadata_store.gc_blocked(&[&digest]).await.unwrap(),
                    "the live run marker must survive a scrub walk"
                );
                Ok(())
            })
            .await
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn orphan_blob_is_reclaimed() {
    for_each_backend(async |test_case| {
        let blob_store = test_case.blob_store();

        let orphan = put_blob_direct(&blob_store, b"unreferenced-bytes").await;
        assert!(blob_store.size(&orphan).await.is_ok());

        scrub_apply(test_case).await;

        assert!(
            blob_store.size(&orphan).await.is_err(),
            "a blob with no index entries must be reclaimed"
        );
    })
    .await;
}

/// The reference walk removes a key whose manifest is gone, so that key is no
/// witness against reclaiming the blob in the same run.
#[tokio::test]
async fn a_blob_whose_only_reference_dangles_is_reclaimed_in_one_run() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/dangling-ref").unwrap();
        let blob_store = test_case.blob_store();
        let metadata_store = test_case.metadata_store();
        let blob = put_blob_direct(&blob_store, b"deleted-manifest-body").await;
        metadata_store
            .insert_reference(&namespace, &blob, &LinkKind::Digest(blob.clone()))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            blob_store.size(&blob).await.is_err(),
            "a blob whose only reference dangles must be reclaimed by one scrub"
        );
    })
    .await;
}

/// Blob GC reads one listing of the blob's reference directory, while the
/// reference walk reaches those same keys through a whole-store scan. When the
/// two disagree the listing must not win: a backend that drops a key from a
/// listing would otherwise reclaim the bytes of a referenced blob.
#[tokio::test]
async fn a_blob_the_reference_walk_saw_referenced_is_never_reclaimed() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/ref-witness").unwrap();
        let (_, _, layer_digest) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        let sink = Arc::new(Mutex::new(Vec::new()));
        let validator = Validator::new(
            test_case.blob_store(),
            metadata_store.clone(),
            sink.clone() as Arc<dyn ActionSink>,
            false,
        );

        let entry = LinkKind::Blob(layer_digest.clone());
        let ref_key = layer_digest.blob_ref_path(namespace, &entry);
        validator
            .validate_ref(&ref_key, &layer_digest, namespace, entry)
            .await
            .expect("the reference walk must read the layer's references");

        // The per-blob index read now finds nothing, as on a backend that
        // dropped this key from the listing behind it.
        metadata_store
            .object_store()
            .delete_prefix(&layer_digest.blob_ref_dir())
            .await
            .expect("reference removal");

        validator
            .validate_blob(&layer_digest)
            .await
            .expect("blob validation");

        let emitted = sink.lock().unwrap();
        assert!(
            !emitted
                .iter()
                .any(|action| matches!(action, Action::DeleteOrphanBlob(d) if d == &layer_digest)),
            "the shard walk saw references, so the bytes must not be reclaimed, got: {:?}",
            emitted.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    })
    .await;
}

#[tokio::test]
async fn orphan_referrer_record_is_deleted() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/orphan-referrer").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        // A referrer entry whose referrer manifest is not a current revision.
        let ghost_referrer = Digest::sha256_of_bytes(b"gone-referrer");
        let link = LinkKind::Referrer {
            subject: manifest_digest.clone(),
            referrer: ghost_referrer.clone(),
        };
        metadata_store
            .object_store()
            .put(
                &namespace.referrer_record_path(&manifest_digest, &ghost_referrer),
                Bytes::from_static(b"{}"),
            )
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store.read_link(namespace, &link).await.is_err(),
            "a referrer with no revision must be deleted"
        );
    })
    .await;
}

/// The catalog index key of a namespace that holds no revision or tag is
/// reaped, so an emptied namespace leaves the admin listings; the key of a
/// namespace with content is left alone.
#[tokio::test]
async fn catalog_index_key_of_an_emptied_namespace_is_reaped() {
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let emptied = &Namespace::try_new("test-repo/emptied").unwrap();
        let populated = &Namespace::try_new("test-repo/populated").unwrap();
        push_healthy_image(test_case, populated).await;
        // What a namespace looks like once its last manifest was deleted: the
        // index key its first push wrote, and nothing behind it.
        metadata_store
            .object_store()
            .put(&emptied.catalog_index_path(), Bytes::new())
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            !metadata_store
                .object_store()
                .exists(&emptied.catalog_index_path())
                .await
                .unwrap(),
            "an emptied namespace's catalog key must be reaped"
        );
        assert!(
            metadata_store
                .object_store()
                .exists(&populated.catalog_index_path())
                .await
                .unwrap(),
            "a namespace holding content must keep its catalog key"
        );
    })
    .await;
}

#[tokio::test]
async fn unknown_keys_are_quarantined_in_both_stores() {
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let blob_store = test_case.blob_store();

        let alien = "totally/alien/key";
        metadata_store
            .object_store()
            .put(alien, Bytes::from_static(b"metadata alien"))
            .await
            .unwrap();
        let blob_alien = "v2/blobs/sha256/aa/not-a-digest/data";
        blob_store
            .object_store()
            .put(blob_alien, Bytes::from_static(b"blob alien"))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store.object_store().get(alien).await.is_err(),
            "the alien metadata key must be moved"
        );
        assert_eq!(
            metadata_store
                .object_store()
                .get(&format!("{LOST_AND_FOUND_PREFIX}/{alien}"))
                .await
                .unwrap(),
            b"metadata alien"
        );
        assert!(blob_store.object_store().get(blob_alien).await.is_err());
        assert_eq!(
            blob_store
                .object_store()
                .get(&format!("{LOST_AND_FOUND_PREFIX}/{blob_alien}"))
                .await
                .unwrap(),
            b"blob alien"
        );

        // The quarantined copies are a known category, so a second run emits
        // nothing.
        let actions = scrub_capture(test_case).await;
        assert!(
            actions.is_empty(),
            "quarantined keys must not be re-processed, got: {:?}",
            actions.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    })
    .await;
}

/// An upload session record that does not parse is deleted, so the session
/// reads as broken and prune's upload sweep reaps it; a parseable one is a
/// live session and must be left alone.
#[tokio::test]
async fn an_unparseable_session_record_is_deleted() {
    for_each_backend(async |test_case| {
        let blob_store = test_case.blob_store();

        let corrupt = format!(
            "v2/repositories/test-repo/_uploads/{}/session.json",
            Uuid::new_v4()
        );
        blob_store
            .object_store()
            .put(&corrupt, Bytes::from_static(b"not a session record"))
            .await
            .unwrap();
        let live = format!(
            "v2/repositories/test-repo/_uploads/{}/session.json",
            Uuid::new_v4()
        );
        let record = format!(
            r#"{{"last_activity":"{}","committed_offset":0,"hash_state":""}}"#,
            Utc::now().to_rfc3339()
        );
        blob_store
            .object_store()
            .put(&live, Bytes::from(record))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            blob_store.object_store().get(&corrupt).await.is_err(),
            "an unparseable session record must be deleted"
        );
        assert!(
            blob_store.object_store().get(&live).await.is_ok(),
            "a live session record must survive the walk"
        );
    })
    .await;
}

/// An upload directory whose name is not a session id is no angos session, so
/// it reaches the unknown-key quarantine like any other unrecognized key.
#[tokio::test]
async fn an_upload_directory_that_is_not_a_session_is_quarantined() {
    for_each_backend(async |test_case| {
        let blob_store = test_case.blob_store();

        let stray = "v2/repositories/test-repo/_uploads/not-a-session/data";
        blob_store
            .object_store()
            .put(stray, Bytes::from_static(b"stray upload"))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            blob_store.object_store().get(stray).await.is_err(),
            "the stray upload directory must be moved"
        );
        assert_eq!(
            blob_store
                .object_store()
                .get(&format!("{LOST_AND_FOUND_PREFIX}/{stray}"))
                .await
                .unwrap(),
            b"stray upload"
        );
    })
    .await;
}

#[tokio::test]
async fn delete_unknown_removes_aliens_without_quarantining() {
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let blob_store = test_case.blob_store();

        let alien = "totally/alien/key";
        metadata_store
            .object_store()
            .put(alien, Bytes::from_static(b"metadata alien"))
            .await
            .unwrap();
        let blob_alien = "v2/blobs/sha256/aa/not-a-digest/data";
        blob_store
            .object_store()
            .put(blob_alien, Bytes::from_static(b"blob alien"))
            .await
            .unwrap();

        let sink: Arc<dyn ActionSink> =
            Arc::new(test_executor(blob_store.clone(), metadata_store.clone()));
        let validator = run_passes_with(&blob_store, &metadata_store, sink, true).await;

        let meta_objects = metadata_store.object_store();
        assert!(meta_objects.get(alien).await.is_err());
        assert!(
            meta_objects
                .get(&format!("{LOST_AND_FOUND_PREFIX}/{alien}"))
                .await
                .is_err(),
            "a deleted unknown key must not be quarantined"
        );
        assert!(blob_store.object_store().get(blob_alien).await.is_err());
        assert!(
            blob_store
                .object_store()
                .get(&format!("{LOST_AND_FOUND_PREFIX}/{blob_alien}"))
                .await
                .is_err(),
        );
        assert_eq!(
            validator.stats.quarantined.load(Ordering::Relaxed),
            2,
            "deleted unknowns still count in the unknown-key tally"
        );
    })
    .await;
}

/// Its image may still be repaired, so an operator must hear of it.
#[tokio::test]
async fn an_unreadable_manifest_is_reported_as_corrupt_and_kept() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/unreadable").unwrap();
        let (manifest, _, _) = push_healthy_image(test_case, &namespace).await;
        let (blob_store, metadata_store) = (test_case.blob_store(), test_case.metadata_store());
        let record = namespace.revision_record_path(&manifest);
        // As 1.14 stored it, the record does not hold the body.
        metadata_store
            .overwrite_revision(&namespace, &manifest, &RevisionRecord::default())
            .await
            .unwrap();
        for (store, key) in [
            (blob_store.object_store(), manifest.blob_path()),
            (metadata_store.object_store(), record.clone()),
        ] {
            let original = store.get(&key).await.unwrap();
            store.put(&key, Bytes::from_static(b"{")).await.unwrap();
            let logs = LogCapture::default();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(logs.clone())
                .finish();
            let guard = set_default(subscriber);
            scrub_apply(test_case).await;
            drop(guard);

            let logs = logs.contents();
            let mut reports = logs.lines().filter(|line| line.contains(&record));
            assert!(
                reports.any(|line| line.contains("corrupt stored data")),
                "{key}: {logs}"
            );
            assert_eq!(store.get(&key).await.unwrap(), b"{", "{key}");
            store.put(&key, Bytes::from(original)).await.unwrap();
        }
    })
    .await;
}

/// 1.14 takes a manifest without a body for lost, and deletes it.
#[tokio::test]
async fn a_missing_manifest_body_comes_back_from_the_record() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/no-body").unwrap();
        let (manifest, ..) = push_healthy_image(test_case, &namespace).await;
        let blob_store = test_case.blob_store();
        let body = blob_store.read(&manifest).await.unwrap();
        blob_store.delete_blob(&manifest).await.unwrap();

        scrub_apply(test_case).await;

        assert_eq!(blob_store.read(&manifest).await.unwrap(), body);
        let tag = LinkKind::Tag(Tag::try_new("v1").unwrap());
        let tagged = test_case.metadata_store().read_link(&namespace, &tag).await;
        assert_eq!(tagged.unwrap().target, manifest);
        let actions = scrub_capture(test_case).await;
        assert!(actions.is_empty(), "{actions:?}");
    })
    .await;
}

#[tokio::test]
async fn a_recreated_record_holds_its_manifest() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/no-record").unwrap();
        let (manifest, ..) = push_healthy_image(test_case, &namespace).await;
        let store = test_case.metadata_store();
        store.delete_revision(&namespace, &manifest).await.unwrap();

        scrub_apply(test_case).await;

        let body = test_case.blob_store().read(&manifest).await.unwrap();
        let record = store.revision_record(&namespace, &manifest).await;
        let inline = record.unwrap().unwrap().body.unwrap();
        assert_eq!(inline.as_bytes(), body);
        let actions = scrub_capture(test_case).await;
        assert!(actions.is_empty(), "{actions:?}");
    })
    .await;
}

#[tokio::test]
async fn corrupt_job_record_is_deleted_and_valid_one_kept() {
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let objects = metadata_store.object_store();

        let corrupt = "_jobs/pending/replication/0000000000000000-corrupt.json";
        objects
            .put(corrupt, Bytes::from_static(b"not an envelope"))
            .await
            .unwrap();

        let valid = "_jobs/pending/replication/0000000000000000-valid.json";
        let envelope =
            JobEnvelope::try_new(Queue::Replication, "replication.push", "lock", &json!({}))
                .unwrap();
        objects
            .put(valid, Bytes::from(serde_json::to_vec(&envelope).unwrap()))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            objects.get(corrupt).await.is_err(),
            "an unparseable job record must be deleted"
        );
        assert!(
            objects.get(valid).await.is_ok(),
            "a parseable job record must survive"
        );
    })
    .await;
}

/// An enqueue crashing between the index write and the pending write leaves a
/// dedup index pointing at nothing. Scrub reclaims it once past the grace
/// period, and never one whose pending job is present or merely in flight.
#[tokio::test]
async fn orphan_job_index_is_reclaimed_age_gated() {
    // The replication queue, so the test registry's in-process cache claim
    // loop does not drain the pending job out from under the walk.
    fn index_key(lock_key: &str) -> String {
        job_lock_key_index_path(
            "replication",
            &LockKey::try_new(lock_key).expect("lock key"),
        )
    }

    // Grace 0 (the shared fixtures): the orphan and the corrupt entry go.
    for_each_backend(async |test_case| {
        let metadata_store = test_case.metadata_store();
        let objects = metadata_store.object_store();

        let orphan = index_key("orphan");
        objects
            .put(
                &orphan,
                Bytes::from_static(br#"{"storage_key":"0000000000000000-vanished"}"#),
            )
            .await
            .unwrap();

        let live = index_key("live");
        objects
            .put(
                &live,
                Bytes::from_static(br#"{"storage_key":"0000000000000000-live"}"#),
            )
            .await
            .unwrap();
        let envelope =
            JobEnvelope::try_new(Queue::Replication, "replication.push", "live", &json!({}))
                .unwrap();
        objects
            .put(
                "_jobs/pending/replication/0000000000000000-live.json",
                Bytes::from(serde_json::to_vec(&envelope).unwrap()),
            )
            .await
            .unwrap();

        let corrupt = index_key("corrupt");
        objects
            .put(&corrupt, Bytes::from_static(b"not an index"))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            objects.head(&orphan).await.is_err(),
            "an orphan job index past the grace period must be reclaimed"
        );
        assert!(
            objects.head(&live).await.is_ok(),
            "a job index whose pending job exists must survive"
        );
        assert!(
            objects.head(&corrupt).await.is_err(),
            "an unparseable job index must be deleted"
        );
    })
    .await;

    // Default grace: the just-written orphan may be an enqueue mid-flight
    // between its two writes, so it is left alone.
    let stack = fs_test_stack();
    let objects = stack.metadata_store.object_store();
    let young = index_key("young");
    objects
        .put(
            &young,
            Bytes::from_static(br#"{"storage_key":"0000000000000000-vanished"}"#),
        )
        .await
        .unwrap();
    let sink: Arc<dyn ActionSink> = Arc::new(test_executor(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
    ));
    run_passes(&stack.blob_store, &stack.metadata_store, sink).await;
    assert!(
        objects.head(&young).await.is_ok(),
        "a graced scrub must leave a young orphan job index"
    );
}

#[tokio::test]
async fn orphan_namespaces_are_left_alone_and_invalid_names_reclaimed() {
    for_each_backend(async |test_case| {
        // `ghost/app` resolves to no configured repository: scrub must not
        // touch it (config-relative clearing is prune's job).
        let orphan = &Namespace::try_new("ghost/app").unwrap();
        push_healthy_image(test_case, orphan).await;
        let metadata_store = test_case.metadata_store();

        // An invalid-name namespace directory, by contrast, is structural
        // garbage no API can address; scrub reclaims it unconditionally.
        let invalid_key = "v2/repositories/UPPER-CASE/_manifests/tags/v1/current/link".to_string();
        metadata_store
            .object_store()
            .put(&invalid_key, Bytes::from_static(b"{}"))
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store
                .read_link(orphan, &LinkKind::Tag(Tag::try_new("v1").unwrap()))
                .await
                .is_ok(),
            "an orphan namespace must survive scrub"
        );
        assert!(
            metadata_store
                .object_store()
                .get(&invalid_key)
                .await
                .is_err(),
            "an invalid-name namespace directory must be reclaimed"
        );
    })
    .await;
}

#[tokio::test]
async fn convergence_second_run_emits_zero_actions() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/converge").unwrap();
        let (manifest_digest, config_digest, layer_digest) =
            push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        // Mixed corruption: a missing pin, a phantom index entry, and an
        // alien key.
        metadata_store
            .remove_reference(
                namespace,
                &config_digest,
                &LinkKind::ReferencedBy(manifest_digest.clone()),
            )
            .await
            .unwrap();
        metadata_store
            .insert_reference(
                namespace,
                &layer_digest,
                &LinkKind::ReferencedBy(Digest::sha256_of_bytes(b"phantom")),
            )
            .await
            .unwrap();
        metadata_store
            .object_store()
            .put("stray/object", Bytes::from_static(b"junk"))
            .await
            .unwrap();
        scrub_apply(test_case).await;

        let actions = scrub_capture(test_case).await;
        assert!(
            actions.is_empty(),
            "the second run must find nothing left to do, got: {:?}",
            actions.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    })
    .await;
}

/// A grant entry with no backing link is settled damage once the reverify
/// re-reads the same inconsistency.
#[tokio::test]
async fn dangling_grant_entry_is_removed() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/dangling-entry").unwrap();
        push_healthy_image(test_case, namespace).await;
        let blob_store = test_case.blob_store();
        let metadata_store = test_case.metadata_store();

        let dangling = Digest::sha256_of_bytes(b"dangling-layer");
        blob_store
            .object_store()
            .put(&dangling.blob_path(), Bytes::from_static(b"dangling-layer"))
            .await
            .unwrap();
        let phantom = LinkKind::ReferencedBy(dangling.clone());
        metadata_store
            .insert_reference(namespace, &dangling, &phantom)
            .await
            .unwrap();

        scrub_apply(test_case).await;

        assert!(
            metadata_store
                .read_blob_index_namespace(namespace, &dangling)
                .await
                .is_err(),
            "a grant entry with no backing link is settled damage and must be removed"
        );
    })
    .await;
}

/// Write one raw tag entry with the given author timestamp and body,
/// returning its full key.
async fn put_tag_entry(
    metadata_store: &Arc<MetadataStore>,
    namespace: &Namespace,
    tag: &Tag,
    ts_millis: i64,
    kind: TagEntryKind,
    digest: &Digest,
    body: &'static [u8],
) -> String {
    let ts = DateTime::from_timestamp_millis(ts_millis).unwrap();
    let key = namespace.tag_entry_path(tag, ts, kind, digest);
    metadata_store
        .object_store()
        .put(&key, Bytes::from_static(body))
        .await
        .unwrap();
    key
}

/// Three generations of one tag: the two superseded entries are demoted to
/// `!hist/`, resolution still returns the winner, and a second run finds
/// nothing left to do.
#[tokio::test]
async fn superseded_tag_entries_are_demoted_to_hist() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/demote").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();
        let tag = Tag::try_new("v1").unwrap();

        // The push tagged v1 at now; append two older generations.
        let old_a = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            1_000_000,
            TagEntryKind::Set,
            &manifest_digest,
            b"{}",
        )
        .await;
        let old_b = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            2_000_000,
            TagEntryKind::Set,
            &manifest_digest,
            b"{}",
        )
        .await;

        scrub_apply(test_case).await;

        let store = metadata_store.object_store();
        for old in [&old_a, &old_b] {
            assert!(
                store.head(old).await.is_err(),
                "superseded entry '{old}' must leave the tag prefix"
            );
            let name = old.rsplit_once('/').unwrap().1;
            let hist = namespace.tag_hist_path(&tag, name);
            assert!(
                store.head(&hist).await.is_ok(),
                "demoted entry must exist at '{hist}'"
            );
        }
        let resolved = metadata_store
            .read_link(namespace, &LinkKind::Tag(tag.clone()))
            .await
            .unwrap();
        assert_eq!(resolved.target, manifest_digest);

        let actions = scrub_capture(test_case).await;
        assert!(
            actions.is_empty(),
            "a second run must find nothing left to demote, got: {:?}",
            actions.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
    })
    .await;
}

/// A same-millisecond set+del pair is one complete winner group: neither
/// half is demoted, while a strictly older entry still is.
#[tokio::test]
async fn same_millisecond_tie_group_is_never_split() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/tie-group").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();
        let tag = Tag::try_new("tie").unwrap();

        let ts = 5_000_000;
        let set_key = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            ts,
            TagEntryKind::Set,
            &manifest_digest,
            b"{}",
        )
        .await;
        let del_key = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            ts,
            TagEntryKind::Deletion,
            &manifest_digest,
            b"{}",
        )
        .await;
        let older = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            ts - 10_000,
            TagEntryKind::Set,
            &manifest_digest,
            b"{}",
        )
        .await;

        scrub_apply(test_case).await;

        let store = metadata_store.object_store();
        assert!(
            store.head(&set_key).await.is_ok(),
            "the winner group's set entry must stay"
        );
        assert!(
            store.head(&del_key).await.is_ok(),
            "the winner group's del entry must stay"
        );
        assert!(
            store.head(&older).await.is_err(),
            "the strictly older entry must be demoted"
        );
    })
    .await;
}

/// A superseded entry whose key is younger than the grace period may be a
/// racing push's write, so a graced scrub must keep it.
#[tokio::test]
async fn young_superseded_entry_is_kept() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/young-demote").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();
        let tag = Tag::try_new("v1").unwrap();

        // Superseded by ordinal, but the key itself was written just now.
        let old_entry = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            1_000_000,
            TagEntryKind::Set,
            &manifest_digest,
            b"{}",
        )
        .await;

        // Same stores, but a scrub whose grace period is real.
        let graced = Arc::new(MetadataStore::new(
            metadata_store.object_store().clone(),
            Settings {
                gc_grace_secs: 300,
                ..Settings::default()
            },
        ));
        let blob_store = test_case.blob_store();
        let sink: Arc<dyn ActionSink> = Arc::new(test_executor(blob_store.clone(), graced.clone()));
        run_passes(&blob_store, &graced, sink).await;

        assert!(
            metadata_store.object_store().head(&old_entry).await.is_ok(),
            "a superseded entry inside the grace period must be kept"
        );
    })
    .await;
}

/// Demoted entries leave the `!tag/` prefix (so tag listings stop paging
/// past them) while the hist keys keep the original bodies.
#[tokio::test]
async fn demoted_entries_leave_the_listing_and_keep_their_bodies() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/demote-list").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();
        let tag = Tag::try_new("v1").unwrap();

        let body_a: &'static [u8] = br#"{"media_type":"application/vnd.gen.a"}"#;
        let body_b: &'static [u8] = br#"{"media_type":"application/vnd.gen.b"}"#;
        let old_a = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            1_000_000,
            TagEntryKind::Set,
            &manifest_digest,
            body_a,
        )
        .await;
        let old_b = put_tag_entry(
            &metadata_store,
            namespace,
            &tag,
            2_000_000,
            TagEntryKind::Set,
            &manifest_digest,
            body_b,
        )
        .await;

        scrub_apply(test_case).await;

        let tags = metadata_store
            .list_tags(namespace, 100, None)
            .await
            .unwrap();
        assert_eq!(
            tags.items.iter().filter(|t| t.as_ref() == "v1").count(),
            1,
            "the tag must list exactly once after demotion"
        );
        let dir = namespace.tag_entry_dir(&tag);
        let page = metadata_store
            .object_store()
            .list(&dir, 1000, None)
            .await
            .unwrap();
        assert_eq!(
            page.items.len(),
            1,
            "only the winner may remain under the tag prefix, got {:?}",
            page.items
        );

        for (old, body) in [(&old_a, body_a), (&old_b, body_b)] {
            let name = old.rsplit_once('/').unwrap().1;
            let stored = metadata_store
                .object_store()
                .get(&namespace.tag_hist_path(&tag, name))
                .await
                .unwrap();
            assert_eq!(
                stored.as_slice(),
                body,
                "the demoted body must be preserved verbatim"
            );
        }
    })
    .await;
}

/// A deleted tag leaves the `!tag/` prefix once its tombstone is past the
/// grace, so listings stop paging past it, and the history keeps the delete.
#[tokio::test]
async fn a_tombstone_past_the_grace_is_demoted() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/deleted-tag").unwrap();
        push_healthy_image(test_case, namespace).await;
        let tag = Tag::try_new("v1").unwrap();
        test_case
            .registry()
            .remove_manifest(None, None, namespace, &Reference::Tag(tag.clone()))
            .await
            .unwrap();
        let store = test_case.metadata_store().object_store().clone();
        let dir = namespace.tag_entry_dir(&tag);
        let tombstone = store
            .list(&dir, 1000, None)
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|name| name.contains(".del."))
            .unwrap();

        scrub_apply(test_case).await;

        let left = store.list(&dir, 1000, None).await.unwrap().items;
        assert!(
            left.is_empty(),
            "no entry may stay under the tag, got {left:?}"
        );
        assert!(
            store
                .head(&namespace.tag_hist_path(&tag, &tombstone))
                .await
                .is_ok(),
            "the history must keep the delete"
        );
    })
    .await;
}

/// A referenced blob is pinned by its per-referrer entry alone; serving,
/// `can_read`, and the blob delete gate run on records and reference keys.
#[tokio::test]
async fn a_tracked_reference_is_pinned_by_its_entry_alone() {
    for_each_backend(async |test_case| {
        let namespace = &Namespace::try_new("test-repo/no-link-files").unwrap();
        let (manifest_digest, _, layer_digest) = push_healthy_image(test_case, namespace).await;
        let metadata_store = test_case.metadata_store();

        // A pull still resolves, the blob stays readable, and the delete gate
        // still refuses, all off the reference entries alone.
        let registry = test_case.registry();
        let resolved = metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new("v1").unwrap()))
            .await
            .unwrap();
        assert_eq!(resolved.target, manifest_digest);
        test_case
            .blob_store()
            .read(&resolved.target)
            .await
            .expect("the manifest body must stay readable");
        assert!(
            metadata_store
                .can_read(namespace, &layer_digest)
                .await
                .unwrap(),
            "the layer must be readable through its per-referrer entry"
        );
        let refused = registry
            .handle_delete_blob(DeleteBlobRequest {
                namespace: namespace.clone(),
                digest: layer_digest.clone(),
            })
            .await;
        assert!(
            matches!(refused, Err(RegistryError::BlobReferenced)),
            "the delete gate must refuse a blob a manifest still references"
        );
    })
    .await;
}

/// Craft one access entry at `at` in `dir`, as a replica's stamp would land.
async fn put_atime_entry(
    store: &Arc<MetadataStore>,
    namespace: &Namespace,
    link: &LinkKind,
    client: &str,
    at: DateTime<Utc>,
) {
    let body = serde_json::to_vec(&AccessEntry {
        client: client.to_string(),
        client_ip: None,
        method: None,
        at,
    })
    .expect("entry body");
    store
        .object_store()
        .put(
            &namespace.atime_entry_path(link, at, client).unwrap(),
            Bytes::from(body),
        )
        .await
        .expect("entry put");
}

#[tokio::test]
async fn the_atime_collector_keeps_the_newest_and_prunes_old_superseded_entries() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime").unwrap();
        let (manifest_digest, _, _) = push_healthy_image(test_case, &namespace).await;
        let metadata_store = test_case.metadata_store();
        let tag = Tag::try_new("v1").unwrap();
        let now = Utc::now();

        // Tag side: a newest entry, a superseded one inside the audit window,
        // and a superseded one past it.
        let tag_link = LinkKind::Tag(tag.clone());
        let dir = namespace.tag_atime_entry_dir(&tag);
        put_atime_entry(&metadata_store, &namespace, &tag_link, "alice", now).await;
        put_atime_entry(
            &metadata_store,
            &namespace,
            &tag_link,
            "bob",
            now - Duration::minutes(10),
        )
        .await;
        put_atime_entry(
            &metadata_store,
            &namespace,
            &tag_link,
            "carol",
            now - Duration::hours(2),
        )
        .await;

        // Revision side: an ancient newest entry alone stays forever.
        let rev_dir = namespace.revision_atime_entry_dir(&manifest_digest);
        put_atime_entry(
            &metadata_store,
            &namespace,
            &LinkKind::Digest(manifest_digest.clone()),
            "alice",
            now - Duration::days(30),
        )
        .await;

        scrub_apply(test_case).await;

        let page = metadata_store
            .object_store()
            .list(&dir, 10, None)
            .await
            .unwrap();
        assert_eq!(
            page.items.len(),
            2,
            "the newest entry and the young superseded one stay; the one past the window goes"
        );
        let (history, _) = metadata_store
            .read_access_entries(&namespace, &tag_link, 0, 10)
            .await
            .unwrap();
        let clients: Vec<&str> = history.iter().map(|entry| entry.client.as_str()).collect();
        assert_eq!(
            clients,
            ["alice", "bob", "carol"],
            "the entry past the window is packed, not lost"
        );
        let rev_page = metadata_store
            .object_store()
            .list(&rev_dir, 10, None)
            .await
            .unwrap();
        assert_eq!(
            rev_page.items.len(),
            1,
            "the newest entry always stays, however old"
        );
    })
    .await;
}

#[tokio::test]
async fn an_undecodable_atime_entry_is_deleted() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime-corrupt").unwrap();
        push_healthy_image(test_case, &namespace).await;
        let metadata_store = test_case.metadata_store();
        let dir = namespace.tag_atime_entry_dir(&Tag::try_new("v1").unwrap());
        let now = Utc::now();

        let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
        metadata_store
            .object_store()
            .put(
                &namespace
                    .atime_entry_path(&tag_link, now, "mallory")
                    .unwrap(),
                Bytes::from_static(b"not json"),
            )
            .await
            .unwrap();
        put_atime_entry(
            &metadata_store,
            &namespace,
            &tag_link,
            "alice",
            now - Duration::hours(5),
        )
        .await;

        scrub_apply(test_case).await;

        let page = metadata_store
            .object_store()
            .list(&dir, 10, None)
            .await
            .unwrap();
        assert_eq!(
            page.items.len(),
            1,
            "the undecodable entry goes; the surviving decodable one is the kept newest"
        );
        let corrupt = namespace
            .atime_entry_path(&tag_link, now, "mallory")
            .unwrap();
        let surviving = format!("{dir}/{}", page.items[0]);
        assert_ne!(
            surviving, corrupt,
            "the corrupt entry must be the one deleted"
        );
    })
    .await;
}

/// The metadata store over `test_case`'s objects with `pull_history`.
fn with_history(
    test_case: &dyn RegistryTestCase,
    pull_history: PullHistoryConfig,
) -> Arc<MetadataStore> {
    Arc::new(MetadataStore::new(
        test_case.metadata_store().object_store().clone(),
        Settings {
            pull_history,
            ..Settings::default()
        },
    ))
}

async fn scrub_with(test_case: &dyn RegistryTestCase, store: &Arc<MetadataStore>) {
    let blob_store = test_case.blob_store();
    let sink: Arc<dyn ActionSink> = Arc::new(test_executor(blob_store.clone(), store.clone()));
    run_passes(&blob_store, store, sink).await;
}

/// A count gate alone packs everything past the newest `compact_after_pulls` into one
/// chunk, and a leftover of a pack whose retire never landed is dropped rather
/// than packed twice.
#[tokio::test]
async fn the_count_gate_packs_the_tail_into_one_chunk_once() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime-count").unwrap();
        push_healthy_image(test_case, &namespace).await;
        let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
        let store = with_history(
            test_case,
            PullHistoryConfig {
                compact_after_pulls: NonZeroU32::new(2),
                ..PullHistoryConfig::default()
            },
        );
        let dir = namespace.atime_dir(&tag_link).unwrap();
        let compacted = namespace.atime_compacted_dir(&tag_link).unwrap();
        let now = Utc::now();
        let pulls = ["alice", "bob", "carol", "dave", "erin"];
        for (minutes, client) in (0..).zip(pulls) {
            put_atime_entry(
                &store,
                &namespace,
                &tag_link,
                client,
                now - Duration::minutes(minutes),
            )
            .await;
        }

        scrub_with(test_case, &store).await;
        let live = store.object_store().list(&dir, 10, None).await.unwrap();
        assert_eq!(live.items.len(), 2, "only the newest two entries stay live");
        let chunks = store
            .object_store()
            .list(&compacted, 10, None)
            .await
            .unwrap();
        assert_eq!(chunks.items.len(), 1, "one run packs one chunk");

        // A packed entry reappears, as if its retire had not landed.
        put_atime_entry(
            &store,
            &namespace,
            &tag_link,
            "dave",
            now - Duration::minutes(3),
        )
        .await;
        scrub_with(test_case, &store).await;

        let (history, more) = store
            .read_access_entries(&namespace, &tag_link, 0, 10)
            .await
            .unwrap();
        let clients: Vec<&str> = history.iter().map(|entry| entry.client.as_str()).collect();
        assert_eq!(
            clients, pulls,
            "the history reads as one timeline, no duplicate"
        );
        assert!(!more);
        let (page, more) = store
            .read_access_entries(&namespace, &tag_link, 1, 2)
            .await
            .unwrap();
        let clients: Vec<&str> = page.iter().map(|entry| entry.client.as_str()).collect();
        assert_eq!(
            clients,
            ["bob", "carol"],
            "a page spans live entries and chunks"
        );
        assert!(more);
    })
    .await;
}

/// An access entry body for `client` at `at`.
fn access_entry(client: &str, at: DateTime<Utc>) -> AccessEntry {
    AccessEntry {
        client: client.to_string(),
        client_ip: None,
        method: None,
        at,
    }
}

/// Plant one compacted chunk of `pulls`, newest first, named after its
/// newest.
async fn put_chunk(
    store: &Arc<MetadataStore>,
    namespace: &Namespace,
    link: &LinkKind,
    pulls: &[(&str, DateTime<Utc>)],
) {
    let entries: Vec<AccessEntry> = pulls
        .iter()
        .map(|(client, at)| access_entry(client, *at))
        .collect();
    let (client, at) = pulls[0];
    store
        .object_store()
        .put(
            &format!(
                "{}/{}",
                namespace.atime_compacted_dir(link).unwrap(),
                atime_entry_name(at, client)
            ),
            Bytes::from(serde_json::to_vec(&entries).unwrap()),
        )
        .await
        .unwrap();
}

/// The clients of `link`'s first ten recorded pulls, newest first.
async fn pull_clients(
    store: &Arc<MetadataStore>,
    namespace: &Namespace,
    link: &LinkKind,
) -> Vec<String> {
    let (history, _) = store
        .read_access_entries(namespace, link, 0, 10)
        .await
        .unwrap();
    history.into_iter().map(|entry| entry.client).collect()
}

/// Chunks past the history age or limit go, and a chunk straddling either
/// keeps only its fitting entries.
#[tokio::test]
async fn chunks_are_trimmed_to_the_history_age_and_limit() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime-expiry").unwrap();
        push_healthy_image(test_case, &namespace).await;
        let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
        let store = test_case.metadata_store();
        let now = Utc::now();
        let days = |days| now - Duration::days(days);
        put_atime_entry(&store, &namespace, &tag_link, "new", days(3)).await;
        put_chunk(
            &store,
            &namespace,
            &tag_link,
            &[("old", days(4)), ("new", days(39))],
        )
        .await;
        put_chunk(
            &store,
            &namespace,
            &tag_link,
            &[("old", days(40)), ("new", days(399))],
        )
        .await;
        put_chunk(&store, &namespace, &tag_link, &[("old", days(400))]).await;
        let compacted = namespace.atime_compacted_dir(&tag_link).unwrap();

        let aged = with_history(
            test_case,
            PullHistoryConfig {
                max_age_secs: Some(365 * 86400),
                ..PullHistoryConfig::default()
            },
        );
        scrub_with(test_case, &aged).await;
        let chunks = aged
            .object_store()
            .list(&compacted, 10, None)
            .await
            .unwrap();
        assert_eq!(chunks.items.len(), 2, "the year-old chunk goes");
        assert_eq!(
            pull_clients(&aged, &namespace, &tag_link).await,
            ["new", "old", "new", "old"],
            "the 40-day chunk sheds its 399-day pull"
        );

        let capped = with_history(
            test_case,
            PullHistoryConfig {
                max_pulls: NonZeroU32::new(2).unwrap(),
                ..PullHistoryConfig::default()
            },
        );
        scrub_with(test_case, &capped).await;
        let chunks = capped
            .object_store()
            .list(&compacted, 10, None)
            .await
            .unwrap();
        assert_eq!(chunks.items.len(), 1, "the chunk past the limit goes");
        assert_eq!(
            pull_clients(&capped, &namespace, &tag_link).await,
            ["new", "old"],
            "the newest chunk is cut to the limit"
        );
    })
    .await;
}

/// Each run merges what it packs into the newest chunk while it has room,
/// instead of adding a chunk per run.
#[tokio::test]
async fn successive_runs_merge_into_the_newest_chunk() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime-merge").unwrap();
        push_healthy_image(test_case, &namespace).await;
        let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
        let store = with_history(
            test_case,
            PullHistoryConfig {
                compact_after_secs: Some(0),
                ..PullHistoryConfig::default()
            },
        );
        let compacted = namespace.atime_compacted_dir(&tag_link).unwrap();
        let now = Utc::now();
        let minutes = |minutes| now - Duration::minutes(minutes);

        for (client, at) in [("carol", minutes(3)), ("bob", minutes(2))] {
            put_atime_entry(&store, &namespace, &tag_link, client, at).await;
        }
        scrub_with(test_case, &store).await;
        put_atime_entry(&store, &namespace, &tag_link, "alice", minutes(1)).await;
        scrub_with(test_case, &store).await;

        let chunks = store
            .object_store()
            .list(&compacted, 10, None)
            .await
            .unwrap();
        assert_eq!(
            chunks.items.len(),
            1,
            "the second run merged into the first chunk"
        );
        assert_eq!(
            pull_clients(&store, &namespace, &tag_link).await,
            ["alice", "bob", "carol"]
        );
    })
    .await;
}

/// A merge whose retires did not land leaves its source chunk and packed
/// entries behind: reads skip them, and the next scrub retires them.
#[tokio::test]
async fn a_stale_merge_source_is_skipped_then_retired() {
    for_each_backend(async |test_case| {
        let namespace = Namespace::try_new("test-repo/atime-stale").unwrap();
        push_healthy_image(test_case, &namespace).await;
        let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
        let store = test_case.metadata_store();
        let now = Utc::now();
        let minutes = |minutes| now - Duration::minutes(minutes);
        put_atime_entry(&store, &namespace, &tag_link, "newest", now).await;
        // The merged chunk, its stale source, and a packed entry still live.
        put_chunk(
            &store,
            &namespace,
            &tag_link,
            &[("a", minutes(1)), ("b", minutes(2)), ("c", minutes(3))],
        )
        .await;
        put_chunk(
            &store,
            &namespace,
            &tag_link,
            &[("b", minutes(2)), ("c", minutes(3))],
        )
        .await;
        put_atime_entry(&store, &namespace, &tag_link, "a", minutes(1)).await;

        let expected = ["newest", "a", "b", "c"];
        assert_eq!(pull_clients(&store, &namespace, &tag_link).await, expected);
        scrub_with(test_case, &store).await;

        let compacted = namespace.atime_compacted_dir(&tag_link).unwrap();
        let chunks = store
            .object_store()
            .list(&compacted, 10, None)
            .await
            .unwrap();
        assert_eq!(chunks.items.len(), 1, "the stale source is retired");
        let dir = namespace.atime_dir(&tag_link).unwrap();
        let live = store.object_store().list(&dir, 10, None).await.unwrap();
        assert_eq!(live.items.len(), 1, "the packed leftover is retired");
        assert_eq!(pull_clients(&store, &namespace, &tag_link).await, expected);
    })
    .await;
}

/// Packed entries split into full chunks with the remainder in the newest,
/// written oldest first and each named after its newest entry.
#[test]
fn chunk_writes_fill_every_chunk_but_the_newest() {
    let now = Utc::now();
    let entries: Vec<AccessEntry> = (0..2500)
        .map(|second| access_entry("alice", now - Duration::seconds(second)))
        .collect();

    let writes = chunk_writes("dir", &entries).unwrap();

    let chunks: Vec<(String, Vec<AccessEntry>)> = writes
        .into_iter()
        .map(|(key, body)| (key, serde_json::from_slice(&body).unwrap()))
        .collect();
    let sizes: Vec<usize> = chunks.iter().map(|(_, chunk)| chunk.len()).collect();
    assert_eq!(sizes, [ATIME_CHUNK_CAP, ATIME_CHUNK_CAP, 500]);
    for (key, chunk) in &chunks {
        assert_eq!(
            *key,
            format!("dir/{}", atime_entry_name(chunk[0].at, &chunk[0].client))
        );
    }
    assert!(
        chunks.windows(2).all(|pair| pair[0].0 > pair[1].0),
        "the oldest chunk comes first"
    );
}

/// Records the peak overlapping reads and deletes under `dir`, holding each
/// one open long enough for a whole batch to pile up.
struct PeakAtimeOps {
    dir: String,
    in_flight: AtomicUsize,
    gets: Arc<AtomicUsize>,
    deletes: Arc<AtomicUsize>,
}

#[async_trait]
impl StoreHook for PeakAtimeOps {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        let peak = match op {
            StoreOp::Get { key } if key.starts_with(&self.dir) => &self.gets,
            StoreOp::Delete { key } if key.starts_with(&self.dir) => &self.deletes,
            _ => return Ok(()),
        };
        let overlapping = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(overlapping, Ordering::SeqCst);
        sleep(StdDuration::from_millis(20)).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn atime_reads_and_retires_overlap_within_the_fixed_fan_out() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("test-repo/atime-fanout").unwrap();
    let tag_link = LinkKind::Tag(Tag::try_new("v1").unwrap());
    let now = Utc::now();
    for minutes in 0..ATIME_CONCURRENCY * 3 {
        put_atime_entry(
            &stack.metadata_store,
            &namespace,
            &tag_link,
            &format!("client-{minutes}"),
            now - Duration::minutes(i64::try_from(minutes).unwrap()),
        )
        .await;
    }
    let (gets, deletes) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let hook = PeakAtimeOps {
        dir: namespace.atime_dir(&tag_link).unwrap(),
        in_flight: AtomicUsize::new(0),
        gets: gets.clone(),
        deletes: deletes.clone(),
    };
    let store = Arc::new(MetadataStore::new(
        Arc::new(HookedStore::new(
            stack.metadata_store.object_store().clone(),
            hook,
        )),
        Settings {
            pull_history: PullHistoryConfig {
                compact_after_pulls: NonZeroU32::new(1),
                ..PullHistoryConfig::default()
            },
            ..Settings::default()
        },
    ));
    let sink = Arc::new(test_executor(stack.blob_store.clone(), store.clone()));
    Validator::new(stack.blob_store.clone(), store, sink, false)
        .collect_atime_entries(&namespace, &tag_link)
        .await
        .unwrap();

    for (kind, peak) in [("read", gets), ("retire", deletes)] {
        let peak = peak.load(Ordering::SeqCst);
        assert!(
            peak > 1 && peak <= ATIME_CONCURRENCY,
            "{kind}s must overlap within the fixed fan-out, got {peak}"
        );
    }
}
