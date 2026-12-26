use std::io::Cursor;

use chrono::{Duration, Utc};
use futures_util::TryStreamExt;
use tokio::io::AsyncReadExt;

use angos_oci::{Algorithm, Digest, Namespace, UploadSessionId};
use angos_storage::test_util::frame;

use super::*;
use crate::command::maintenance::action::LOST_AND_FOUND_PREFIX;
use crate::registry::Error;
use crate::registry::keys::{BlobId, DigestExt, NamespaceExt, UniqueId};
use crate::registry::test_utils::{
    BlobLayout, FSRegistryTestCase, RegistryTestCase, for_each_backend, for_each_backend_in,
};

/// Open a session in `namespace` and write `content` to it, hashed under
/// `algorithm`, without completing it.
async fn stage(
    store: &BlobStore,
    namespace: &Namespace,
    session_id: &UploadSessionId,
    content: &[u8],
    algorithm: Algorithm,
) {
    store
        .create_upload(namespace, session_id, None)
        .await
        .unwrap();
    store
        .write_upload(
            namespace,
            session_id,
            store.read_session(namespace, session_id).await.unwrap(),
            Box::new(Cursor::new(content.to_vec())),
            Some(content.len() as u64),
            algorithm,
        )
        .await
        .unwrap();
}

/// Seed `content` at its canonical blob path by driving the whole upload
/// workflow, as production does.
async fn seed_blob(store: &BlobStore, content: &[u8], algorithm: Algorithm) -> Digest {
    let namespace = Namespace::try_new("test/setup").unwrap();
    let session_id = UploadSessionId::generate();
    stage(store, &namespace, &session_id, content, algorithm).await;
    let expected = Digest::from_bytes(algorithm, content);
    store
        .complete_upload(
            &namespace,
            &session_id,
            &expected,
            content.len() as u64,
            Placement::Digest,
        )
        .await
        .unwrap();
    expected
}

#[tokio::test]
async fn stream_uploads() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let namespace = &Namespace::try_new("test-repo").unwrap();

        let upload_ids: Vec<UploadSessionId> =
            (0..3).map(|_| UploadSessionId::generate()).collect();
        for id in &upload_ids {
            let content = format!("Content for upload {id}");
            stage(store, namespace, id, content.as_bytes(), Algorithm::Sha256).await;
        }

        let uploads: Vec<UploadSessionId> =
            store.stream_uploads(namespace).try_collect().await.unwrap();
        assert_eq!(uploads.len(), upload_ids.len());
        for id in &upload_ids {
            assert!(uploads.contains(id));
        }

        let upload_to_complete = &upload_ids[0];
        let completed_digest =
            Digest::sha256_of_bytes(format!("Content for upload {upload_to_complete}").as_bytes());
        store
            .complete_upload(
                namespace,
                upload_to_complete,
                &completed_digest,
                format!("Content for upload {upload_to_complete}").len() as u64,
                Placement::Digest,
            )
            .await
            .unwrap();

        let uploads_after_complete: Vec<UploadSessionId> =
            store.stream_uploads(namespace).try_collect().await.unwrap();
        assert_eq!(uploads_after_complete.len(), upload_ids.len() - 1);
        assert!(!uploads_after_complete.contains(upload_to_complete));
    })
    .await;
}

/// A directory naming no session is scrub's to quarantine, so the sweep that
/// reaps live sessions must not report it as one.
#[tokio::test]
async fn stream_uploads_skips_a_non_session_name() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let namespace = &Namespace::try_new("test-raw-upload").unwrap();
        let session = UploadSessionId::generate();
        store
            .create_upload(namespace, &session, None)
            .await
            .unwrap();

        let stray = "v2/repositories/test-raw-upload/_uploads/not-a-session/startedat";
        store
            .object_store()
            .put(stray, Bytes::from_static(b"2026-01-01T00:00:00Z"))
            .await
            .unwrap();

        let uploads: Vec<UploadSessionId> =
            store.stream_uploads(namespace).try_collect().await.unwrap();
        assert_eq!(
            uploads,
            vec![session],
            "only the opened session may be reported"
        );
    })
    .await;
}

/// Blobs of the two algorithms live under separate prefixes; the walk must
/// cross the boundary and surface each exactly once.
#[tokio::test]
async fn stream_blobs_across_algorithms() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let mut expected = Vec::new();
        for algorithm in [Algorithm::Sha256, Algorithm::Sha512] {
            for content in [b"alpha".as_slice(), b"beta".as_slice()] {
                expected.push(seed_blob(store, content, algorithm).await);
            }
        }

        let walked: Vec<Digest> = store.stream_blobs().try_collect().await.unwrap();
        assert_eq!(walked.len(), expected.len());
        for digest in &expected {
            assert!(walked.contains(digest), "missed {digest}");
        }
    })
    .await;
}

#[tokio::test]
async fn blob_reads() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let test_content = b"offset blob reader content here";
        let digest = seed_blob(store, test_content, Algorithm::Sha256).await;

        assert_eq!(store.read(&digest).await.unwrap(), test_content);
        assert_eq!(
            store.size(&digest).await.unwrap(),
            test_content.len() as u64
        );
        for offset in [None, Some(10)] {
            let (mut reader, size) = store
                .reader_at(&digest, Placement::Digest, None, offset)
                .await
                .unwrap();
            assert_eq!(
                size,
                test_content.len() as u64,
                "the full size, from {offset:?}"
            );
            let mut buffer = Vec::new();
            reader.read_to_end(&mut buffer).await.unwrap();
            let skipped = usize::try_from(offset.unwrap_or(0)).unwrap();
            assert_eq!(buffer, &test_content[skipped..]);
        }
    })
    .await;
}

/// The session marker is consumed before the multipart-complete, so a re-run
/// fails rather than re-finalizing, which on S3 would overwrite the promoted
/// blob with an empty object.
#[tokio::test]
async fn upload_operations() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let namespace = &Namespace::try_new("test-namespace").unwrap();
        let session_id = UploadSessionId::generate();
        let test_content = b"Test upload content";
        let digest = Digest::sha256_of_bytes(test_content);
        let len = test_content.len() as u64;
        stage(
            store,
            namespace,
            &session_id,
            test_content,
            Algorithm::Sha256,
        )
        .await;

        let summary = store.upload_summary(namespace, &session_id).await.unwrap();
        assert_eq!(summary.size, len);
        assert!(Utc::now().signed_duration_since(summary.started_at) < Duration::hours(1));

        store
            .complete_upload(namespace, &session_id, &digest, len, Placement::Digest)
            .await
            .unwrap();
        assert_eq!(store.read(&digest).await.unwrap(), test_content);
        assert!(store.upload_summary(namespace, &session_id).await.is_err());

        let rerun = store
            .complete_upload(namespace, &session_id, &digest, len, Placement::Digest)
            .await;
        assert!(
            matches!(rerun, Err(Error::BlobUploadUnknown)),
            "re-run of a completed session must fail: {rerun:?}"
        );
        assert_eq!(
            store.read(&digest).await.unwrap(),
            test_content,
            "blob must stay intact after a rejected re-run"
        );
    })
    .await;
}

/// Two independent uploads of the same bytes both complete, the second
/// promoting onto the already-present path, and both sessions are swept.
#[tokio::test]
async fn repeated_promotion_converges() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let content = b"idempotent promotion content";
        let first = seed_blob(store, content, Algorithm::Sha256).await;
        let second = seed_blob(store, content, Algorithm::Sha256).await;

        assert_eq!(first, second, "identical content must map to one blob");
        assert_eq!(store.read(&first).await.unwrap(), content);

        let namespace = Namespace::try_new("test/setup").unwrap();
        let uploads: Vec<UploadSessionId> = store
            .stream_uploads(&namespace)
            .try_collect()
            .await
            .unwrap();
        assert!(
            uploads.is_empty(),
            "promoted sessions must be swept: {uploads:?}"
        );
    })
    .await;
}

/// A chunked upload keeps its whole state in one `session.json`, the
/// checkpoint resumes across chunks, and completion leaves nothing behind. The
/// keys are the same on both backends, so FS alone checks them.
#[tokio::test]
async fn session_state_is_one_json_record() {
    let tc = FSRegistryTestCase::new();
    let store = tc.blob_store();
    let store = store.as_ref();
    let namespace = &Namespace::try_new("session-single-record").unwrap();
    let session_id = &UploadSessionId::generate();
    store
        .create_upload(namespace, session_id, None)
        .await
        .unwrap();

    for chunk in ["one", "two", "three", "four"] {
        store
            .append_upload(
                namespace,
                session_id,
                store.read_session(namespace, session_id).await.unwrap(),
                Box::new(Cursor::new(chunk.as_bytes().to_vec())),
                Some(chunk.len() as u64),
            )
            .await
            .unwrap();
    }

    let container = format!("{}/", namespace.upload_container_path(session_id));
    let keys = store
        .object
        .list(&container, 100, None)
        .await
        .unwrap()
        .items;
    assert_eq!(
        keys.iter().filter(|k| k.contains("session.json")).count(),
        1,
        "exactly one session record expected, got: {keys:?}"
    );
    // The whole body's digest verifying at completion is what proves the
    // checkpoint resumed across chunks.
    let content = b"onetwothreefour";
    let digest = Digest::sha256_of_bytes(content);
    store
        .complete_upload(
            namespace,
            session_id,
            &digest,
            content.len() as u64,
            Placement::Digest,
        )
        .await
        .unwrap();
    assert_eq!(store.read(&digest).await.unwrap(), content);
    let leftover = store
        .object
        .list(&container, 100, None)
        .await
        .unwrap()
        .items;
    assert!(
        leftover.is_empty(),
        "completion must leave no session keys: {leftover:?}"
    );
}

/// A scrub of 1.14 does not know the claims of the chunks and moves them away
/// while the upload is open.
#[tokio::test]
async fn an_upload_finishes_without_the_claims_of_its_chunks() {
    for_each_backend_in(&[BlobLayout::Former], async |tc| {
        let store = tc.blob_store();
        let namespace = &Namespace::try_new("test/claims").unwrap();
        let session_id = &UploadSessionId::generate();
        let created = store.create_upload(namespace, session_id, None).await;
        let mut record = created.unwrap();
        let claims = format!("{}/chunk", namespace.upload_container_path(session_id));
        let mut content = Vec::new();
        for chunk in [&b"one"[..], b"two", b"three"] {
            let body = Box::new(Cursor::new(chunk.to_vec()));
            store
                .append_upload(namespace, session_id, record, body, None)
                .await
                .unwrap();
            let claim = format!("{claims}/{}", content.len());
            store
                .object
                .move_object(&claim, &format!("{LOST_AND_FOUND_PREFIX}/{claim}"))
                .await
                .unwrap();
            content.extend_from_slice(chunk);
            record = store.read_session(namespace, session_id).await.unwrap();
        }

        let digest = Digest::sha256_of_bytes(&content);
        store
            .complete_upload(
                namespace,
                session_id,
                &digest,
                content.len() as u64,
                Placement::Digest,
            )
            .await
            .unwrap();
        assert_eq!(store.read(&digest).await.unwrap(), content);
    })
    .await;
}

#[tokio::test]
async fn a_truncated_blob_reads_as_unknown() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let digest = Digest::sha256_of_bytes(b"blob content");
        store
            .object_store()
            .put(&digest.blob_path(), Bytes::new())
            .await
            .unwrap();

        assert!(matches!(store.size(&digest).await, Err(Error::BlobUnknown)));
        assert!(matches!(store.read(&digest).await, Err(Error::BlobUnknown)));
        assert!(matches!(
            store
                .reader_at(&digest, Placement::Digest, None, None)
                .await,
            Err(Error::BlobUnknown)
        ));
    })
    .await;
}

#[tokio::test]
async fn the_empty_blob_reads_as_present() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let digest = seed_blob(&store, b"", Algorithm::Sha256).await;

        assert_eq!(store.size(&digest).await.unwrap(), 0);
        let content = store.read(&digest).await.unwrap();
        assert!(content.is_empty(), "{content:?}");
    })
    .await;
}

/// Clients name some of the digests read whole, so a layer named where a
/// manifest belongs is refused instead of buffered.
#[tokio::test]
async fn read_refuses_a_blob_larger_than_a_manifest() {
    for_each_backend(async |tc| {
        let store = BlobStore::new(tc.blob_store().object_store().clone(), None)
            .with_max_manifest_size_bytes(4);
        let at_limit = seed_blob(&store, b"four", Algorithm::Sha256).await;
        let over_limit = seed_blob(&store, b"five!", Algorithm::Sha256).await;

        assert_eq!(store.read(&at_limit).await.unwrap(), b"four");
        let refused = store.read(&over_limit).await;
        assert!(
            matches!(refused, Err(Error::ManifestBodyTooLarge { limit: 4 })),
            "{refused:?}"
        );
    })
    .await;
}

/// An append that fails after durably writing bytes leaves the staging object
/// longer than the checkpoint records, and the resume that follows hashes only
/// its own bytes, so the digest matches while the stored bytes do not.
#[tokio::test]
async fn complete_upload_rejects_size_divergence() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let tail = b"orphaned tail".to_vec();
        let namespace = Namespace::try_new("test/divergence").unwrap();
        let session_id = UploadSessionId::generate();
        let content = b"hashed prefix";
        stage(store, &namespace, &session_id, content, Algorithm::Sha256).await;

        // A tail the session never hashed.
        let upload_key = namespace.upload_path(&session_id);
        store
            .object
            .write_upload(&upload_key, frame(&tail), Some(tail.len() as u64))
            .await
            .unwrap();

        let digest = Digest::sha256_of_bytes(content);
        let result = store
            .complete_upload(
                &namespace,
                &session_id,
                &digest,
                content.len() as u64,
                Placement::Digest,
            )
            .await;

        assert!(
            matches!(result, Err(Error::DigestInvalid)),
            "a staged object longer than the hashed size must not be promoted: {result:?}"
        );
        assert!(
            matches!(store.read(&digest).await, Err(Error::BlobUnknown)),
            "the diverged bytes must never reach the canonical blob path"
        );
    })
    .await;
}

/// A write that durably stores bytes it never checkpoints leaves the staging
/// object longer than the session hashed. The next append must catch the
/// surplus and fail the session closed, never carry it to the promoting PUT.
#[tokio::test]
async fn append_fails_closed_on_size_divergence() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let store = store.as_ref();
        let namespace = &Namespace::try_new("test/append-divergence").unwrap();
        let session_id = &UploadSessionId::generate();
        store
            .create_upload(namespace, session_id, None)
            .await
            .unwrap();
        store
            .append_upload(
                namespace,
                session_id,
                store.read_session(namespace, session_id).await.unwrap(),
                Box::new(Cursor::new(b"hashed prefix".to_vec())),
                Some(13),
            )
            .await
            .unwrap();

        // A tail the session never hashed, planted straight into the staging object.
        let upload_key = namespace.upload_path(session_id);
        store
            .object
            .write_upload(&upload_key, frame(b"orphaned tail"), Some(13))
            .await
            .unwrap();

        let outcome = store
            .append_upload(
                namespace,
                session_id,
                store.read_session(namespace, session_id).await.unwrap(),
                Box::new(Cursor::new(b"more".to_vec())),
                Some(4),
            )
            .await
            .map(|_| ());
        assert!(
            matches!(outcome, Err(Error::DigestInvalid)),
            "an append over an orphaned tail must fail closed: {outcome:?}"
        );
        assert!(
            matches!(
                store.upload_summary(namespace, session_id).await,
                Err(Error::BlobUploadUnknown)
            ),
            "the failed session must be gone"
        );
    })
    .await;
}

/// A failed append may leave more bytes than the upload wrote.
#[tokio::test]
async fn a_placed_blob_reads_at_its_recorded_size() {
    for_each_backend(async |tc| {
        let store = tc.blob_store();
        let digest = Digest::sha256_of_bytes(b"layer");
        let placement = Placement::Id(BlobId::from(UniqueId::generate()));
        store
            .object_store()
            .put(&placement.path(&digest), Bytes::from_static(b"layer, junk"))
            .await
            .unwrap();

        for (start, expected) in [(None, "layer"), (Some(2), "yer")] {
            let (mut reader, size) = store
                .reader_at(&digest, placement, Some(5), start)
                .await
                .unwrap();
            let mut body = String::new();
            reader.read_to_string(&mut body).await.unwrap();
            assert_eq!((body.as_str(), size), (expected, 5));
        }
        let missing = store.reader_at(&digest, placement, Some(12), None).await;
        let missing = missing.err();
        assert!(matches!(missing, Some(Error::BlobUnknown)), "{missing:?}");

        store.delete_at(&digest, placement).await.unwrap();
        let size = store.size_at(&digest, placement).await;
        assert!(matches!(size, Err(Error::BlobUnknown)), "{size:?}");
    })
    .await;
}
