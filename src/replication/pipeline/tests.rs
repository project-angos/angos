use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Utc};
use regex::Regex;
use serde_json::{Value, json};
use tokio::join;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use angos_oci::constants::{DOCKER_MANIFEST_LIST_MEDIA_TYPE, DOCKER_MANIFEST_MEDIA_TYPE};
use angos_oci::header::{DOCKER_CONTENT_DIGEST, OCI_SUBJECT, X_ANGOS_SOURCE_TIMESTAMP};
use angos_oci::response::REPLICATION_SUPERSEDED_CODE;
use angos_oci::{
    Digest, Manifest, Namespace, OCI_INDEX_MEDIA_TYPE, OCI_MANIFEST_MEDIA_TYPE, Reference, Tag,
};
use angos_oci_client::UploadSession;

use crate::metrics_provider;
use crate::registry::blob_store::BlobStore;
use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
use crate::registry::metadata_store::{LinkKind, MetadataStore};
use crate::registry::test_utils::{
    EVERY_LAYOUT, FsTestStack, create_test_registry, downstream_client, fs_test_stack,
    fs_test_stack_in, media_type, put_blob_direct, put_manifest_direct, seed_manifest,
    test_downstream,
};
use crate::replication::pipeline::{
    MAX_INDEX_DEPTH, PushContext, PushOutcome, delete_manifest, push_blobs, push_manifest,
    push_one_blob, upload_into_session,
};
use crate::replication::{Error, ReplicationDownstream};
use crate::test_fixtures::mocks::{mount_blob_upload_accepted, mount_blobs_present};

const NAMESPACE: &str = "nginx";

/// The origin timestamp the fixtures stamp; the header carries its
/// `to_rfc3339` rendering.
const SOURCE_TS: &str = "2026-06-03T00:00:00Z";

fn instant(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339)
        .expect("fixture timestamp must be RFC 3339")
        .with_timezone(&Utc)
}

/// The modal test `PushContext`: same-namespace downstream, no source
/// timestamp.
fn push_context<'a>(
    downstream: &'a ReplicationDownstream,
    blob_store: &'a BlobStore,
    metadata_store: &'a MetadataStore,
    namespace: &'a Namespace,
) -> PushContext<'a> {
    PushContext {
        downstream,
        blob_store,
        metadata_store,
        namespace,
        downstream_namespace: namespace,
        source_ts: None,
        index_depth: 0,
    }
}

/// Mounts the plain happy-path manifest PUT: 201 echoing `digest` in
/// `Docker-Content-Digest`, expected exactly once.
async fn mount_manifest_put(
    server: &MockServer,
    namespace: &str,
    reference: &str,
    digest: &Digest,
) {
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{namespace}/manifests/{reference}")))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, digest.to_string().as_str()),
        )
        .expect(1)
        .mount(server)
        .await;
}

/// An OCI-1.0 downstream (no `OCI-Subject` on the PUT) gets the merged fallback
/// index, the same document the Referrers API serves: the descriptor carries the
/// referrer's annotations and, absent an `artifactType`, its config `mediaType`.
/// The fallback PUT is timestamp-less, since a stamped set merge could come back
/// superseded and drop the just-merged descriptor.
#[tokio::test]
async fn referrers_fallback_merges_a_timestamp_less_index_on_an_oci_1_0_downstream() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        // No top-level `artifactType`, so the config's type stands in for it.
        "config": {
            "mediaType": "application/vnd.example.sbom.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [],
        "annotations": { "org.opencontainers.image.created": "2026-01-01T00:00:00Z" },
        "subject": {
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "digest": subject.to_string(),
            "size": 13,
        },
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    mount_blob_upload_accepted(&mock_server, NAMESPACE, &[&config]).await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .and(header(
            X_ANGOS_SOURCE_TIMESTAMP,
            instant(SOURCE_TS).to_rfc3339(),
        ))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, manifest_digest.to_string().as_str()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    let fallback_tag = subject.referrers_fallback_tag();
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    let referrer_digest = Digest::sha256_of_bytes(&manifest_bytes);
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(move |request: &Request| {
            assert!(
                !request.headers.contains_key(X_ANGOS_SOURCE_TIMESTAMP),
                "the fallback-index PUT must be timestamp-less"
            );
            let index: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(index["mediaType"], OCI_INDEX_MEDIA_TYPE);
            let manifests = index["manifests"].as_array().unwrap();
            assert_eq!(manifests.len(), 1, "exactly one referrer descriptor");
            let descriptor = &manifests[0];
            assert_eq!(descriptor["digest"], referrer_digest.to_string());
            assert_eq!(
                descriptor["artifactType"], "application/vnd.example.sbom.v1+json",
                "artifactType must fall back to the config mediaType"
            );
            assert_eq!(
                descriptor["annotations"]["org.opencontainers.image.created"],
                "2026-01-01T00:00:00Z"
            );
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, referrer_digest.to_string().as_str())
        })
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = PushContext {
        source_ts: Some(instant(SOURCE_TS)),
        ..push_context(&downstream, &blob_store, &metadata_store, &namespace)
    };
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .unwrap();

    drop(mock_server);
}

#[tokio::test]
async fn referrers_fallback_propagates_transient_get_error_without_clobbering() {
    // Treating a transient GET failure as "tag absent" would PUT an index
    // built from an empty base and drop the subject's sibling referrers.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [],
        "subject": {
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": subject.to_string(),
            "size": 13,
        },
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    mount_blob_upload_accepted(&mock_server, NAMESPACE, &[&config]).await;

    // No `OCI-Subject` response => OCI-1.0 => fallback runs.
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    // The fallback index GET fails with 500; the merge PUT must not run.
    let fallback_tag = subject.referrers_fallback_tag();
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(201))
        .expect(0)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let result = push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await;

    assert!(
        result.is_err(),
        "a transient fallback-index GET error must fail the push so the job retries, got: {result:?}"
    );

    drop(mock_server);
}

#[tokio::test]
async fn referrers_fallback_errors_on_unparseable_index_without_clobbering() {
    // Treating an unusable 200 body as an empty base would rebuild the index
    // from empty and drop the subject's existing sibling referrers.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let (manifest_bytes, _) = referrer_manifest(&subject);
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    // No `OCI-Subject` response => OCI-1.0 => fallback runs.
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    // The fallback GET returns a 200 whose JSON body has no `manifests`
    // array; the merge PUT must not run.
    let fallback_tag = subject.referrers_fallback_tag();
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, manifest_digest.to_string().as_str())
                .set_body_json(json!({
                    "schemaVersion": 2,
                    "mediaType": OCI_INDEX_MEDIA_TYPE,
                })),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(201))
        .expect(0)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let result = push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await;

    assert!(
        result.is_err(),
        "a malformed fallback index must fail the push so it is not overwritten, got: {result:?}"
    );

    drop(mock_server);
}

#[tokio::test]
async fn concurrent_same_subject_referrers_merge_without_lost_update() {
    // Without the per-subject lock both merges read the same base index and one
    // descriptor vanishes from the final PUT.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let referrer = |name: &str| {
        json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "layers": [],
            "annotations": { "org.example.ref": name },
            "subject": {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": subject.to_string(),
                "size": 13,
            },
        })
    };
    let bytes_a = serde_json::to_vec(&referrer("a")).unwrap();
    let bytes_b = serde_json::to_vec(&referrer("b")).unwrap();
    let digest_a = put_blob_direct(&blob_store, &bytes_a).await;
    let digest_b = put_blob_direct(&blob_store, &bytes_b).await;

    // No `OCI-Subject` response => OCI-1.0 => the fallback runs.
    for (tag, digest) in [("v1", &digest_a), ("v2", &digest_b)] {
        mount_manifest_put(&mock_server, NAMESPACE, tag, digest).await;
    }

    // A stateful fallback endpoint: GET serves what the last PUT stored, so
    // the second merge sees the first descriptor only if the merges serialized.
    let fallback_tag = subject.referrers_fallback_tag();
    let stored: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let get_stored = stored.clone();
    let get_digest = subject.to_string();
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(move |_: &Request| {
            let manifests = get_stored.lock().unwrap();
            if manifests.is_empty() {
                ResponseTemplate::new(404)
            } else {
                ResponseTemplate::new(200)
                    .insert_header(DOCKER_CONTENT_DIGEST, get_digest.as_str())
                    .set_body_json(json!({
                        "schemaVersion": 2,
                        "mediaType": OCI_INDEX_MEDIA_TYPE,
                        "manifests": manifests.clone(),
                    }))
            }
        })
        .mount(&mock_server)
        .await;
    let put_stored = stored.clone();
    let put_digest = subject.to_string();
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(move |request: &Request| {
            let index: Value = serde_json::from_slice(&request.body).unwrap();
            *put_stored.lock().unwrap() = index["manifests"].as_array().unwrap().clone();
            ResponseTemplate::new(201).insert_header(DOCKER_CONTENT_DIGEST, put_digest.as_str())
        })
        .expect(2)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let (v1, v2) = (Tag::try_new("v1").unwrap(), Tag::try_new("v2").unwrap());
    let (a, b) = join!(
        push_manifest(&ctx, &digest_a, Some(&v1), bytes_a),
        push_manifest(&ctx, &digest_b, Some(&v2), bytes_b),
    );
    a.unwrap();
    b.unwrap();

    let merged: Vec<String> = stored
        .lock()
        .unwrap()
        .iter()
        .map(|m| m["digest"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        merged.len(),
        2,
        "both referrer descriptors must survive the merge, got: {merged:?}"
    );
    assert!(merged.contains(&digest_a.to_string()));
    assert!(merged.contains(&digest_b.to_string()));
    drop(mock_server);
}

#[tokio::test]
async fn no_referrers_fallback_when_downstream_indexes_subject() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let (manifest_bytes, _) = referrer_manifest(&subject);
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    // PUT echoes back `OCI-Subject` => OCI-1.1 downstream => no fallback.
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, manifest_digest.to_string().as_str())
                .insert_header(OCI_SUBJECT, subject.to_string().as_str()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    // Any fallback-tag PUT would 404 (no mock) and surface as an error.
    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .unwrap();

    drop(mock_server);
}

#[tokio::test]
async fn root_index_children_push_concurrently() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let mut manifests = Vec::new();
    for i in 0..4 {
        let child = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "layers": [],
            "annotations": { "idx": i.to_string() },
        }))
        .unwrap();
        let child_digest = put_blob_direct(&blob_store, &child).await;
        Mock::given(method("PUT"))
            .and(path(format!("/v2/{NAMESPACE}/manifests/{child_digest}")))
            .respond_with(ResponseTemplate::new(201).set_delay(StdDuration::from_millis(500)))
            .expect(1)
            .mount(&mock_server)
            .await;
        manifests.push(json!({
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": child_digest.to_string(),
            "size": child.len(),
        }));
    }
    let index = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": manifests,
    }))
    .unwrap();
    let index_digest = put_blob_direct(&blob_store, &index).await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let started = Instant::now();
    push_manifest(
        &ctx,
        &index_digest,
        Some(&Tag::try_new("v1").unwrap()),
        index,
    )
    .await
    .unwrap();

    // One at a time, the four 500 ms child PUTs take at least two seconds.
    assert!(
        started.elapsed() < StdDuration::from_millis(1500),
        "the root index's children must push concurrently, took {:?}",
        started.elapsed()
    );
    drop(mock_server);
}

/// A manifest named by several indexes, or several times by one, is pushed
/// once per job: repeats would otherwise multiply at every nesting level.
#[tokio::test]
async fn a_manifest_named_many_times_is_pushed_once() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let leaf = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "layers": [],
    }))
    .unwrap();
    let leaf_digest = put_blob_direct(&blob_store, &leaf).await;
    // Two sibling indexes, each naming the leaf five times, then a root naming
    // each sibling five times.
    let index = |label: &str, digest: &Digest, size: usize| {
        let child = json!({
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": digest.to_string(),
            "size": size,
        });
        serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": vec![child; 5],
            "annotations": { "label": label },
        }))
        .unwrap()
    };
    let (a, b) = (
        index("a", &leaf_digest, leaf.len()),
        index("b", &leaf_digest, leaf.len()),
    );
    let (a_digest, b_digest) = (
        put_blob_direct(&blob_store, &a).await,
        put_blob_direct(&blob_store, &b).await,
    );
    let mut children = vec![
        json!({ "mediaType": "application/vnd.oci.image.index.v1+json", "digest": a_digest.to_string(), "size": a.len() });
        5
    ];
    children.extend(vec![
        json!({ "mediaType": "application/vnd.oci.image.index.v1+json", "digest": b_digest.to_string(), "size": b.len() });
        5
    ]);
    let root = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": children,
    }))
    .unwrap();
    let root_digest = put_blob_direct(&blob_store, &root).await;

    for reference in [&leaf_digest, &a_digest, &b_digest] {
        Mock::given(method("PUT"))
            .and(path(format!("/v2/{NAMESPACE}/manifests/{reference}")))
            .respond_with(ResponseTemplate::new(201))
            .expect(1)
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(&ctx, &root_digest, Some(&Tag::try_new("v1").unwrap()), root)
        .await
        .unwrap();

    let puts: Vec<String> = mock_server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.method.as_str() == "PUT")
        .map(|r| r.url.path().to_string())
        .collect();
    let at = |reference: &str| puts.iter().position(|p| p.ends_with(reference));
    let leaf_at = at(&leaf_digest.to_string());
    assert!(leaf_at < at(&a_digest.to_string()) && leaf_at < at(&b_digest.to_string()));
    assert_eq!(at("/manifests/v1"), Some(puts.len() - 1));
    drop(mock_server);
}

#[tokio::test]
async fn push_blob_mounts_cross_repo_when_sibling_namespace_holds_it() {
    // A sibling namespace already referencing the blobs becomes the mount `from`.
    const SIBLING: &str = "nginx/base";

    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let layer = put_blob_direct(&blob_store, b"layer-bytes").await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": layer.to_string(),
            "size": 11,
        }],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    // Record the sibling's ownership so a mount `from` exists.
    for blob in [&config, &layer] {
        metadata_store
            .insert_reference(
                &Namespace::try_new(SIBLING).unwrap(),
                blob,
                &LinkKind::Blob((*blob).clone()),
            )
            .await
            .unwrap();
    }

    // Both blobs missing in the target namespace => mount attempt.
    for blob in [&config, &layer] {
        Mock::given(method("HEAD"))
            .and(path(format!("/v2/{NAMESPACE}/blobs/{blob}")))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;
    }
    // No upload PUT mock is mounted, so a fall-back transfer would 404
    // and fail the push, proving the bytes were never streamed.
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .and(query_param("from", SIBLING))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header("Location", format!("/v2/{NAMESPACE}/blobs/mounted")),
        )
        .expect(2)
        .mount(&mock_server)
        .await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("both blobs must mount cross-repo and the manifest must push");

    drop(mock_server);
}

/// The mount hint is the first replicated namespace of the pushing repository
/// holding the blob, past the foreign ones sorting before it; without one the
/// blob uploads in full, and no foreign name is on the wire either way.
#[tokio::test]
async fn push_blob_offers_only_a_replicated_namespace_of_its_repository() {
    const FOREIGN: [&str; 3] = ["alpha/secret", "nginx-secret/app", "zebra"];

    for (sibling, target, filter, offered) in [
        (None, None, None, None),
        (None, Some("mirror"), None, None),
        (Some("nginx/base"), None, None, Some("nginx/base")),
        (Some("nginx"), None, None, Some("nginx")),
        (
            Some("nginx/base"),
            Some("mirror"),
            None,
            Some("mirror/base"),
        ),
        (Some("nginx/base"), None, Some("app$"), None),
        (
            Some("nginx/base"),
            None,
            Some("^nginx/"),
            Some("nginx/base"),
        ),
    ] {
        let mock_server = MockServer::start().await;
        let FsTestStack {
            dir: _dir,
            metadata_store,
            blob_store,
        } = fs_test_stack();
        let namespace = Namespace::try_new("nginx/app").unwrap();
        let blob = put_blob_direct(&blob_store, b"shared layer").await;
        for holder in FOREIGN.into_iter().chain(sibling).chain(["nginx/app"]) {
            metadata_store
                .grant(&Namespace::try_new(holder).unwrap(), &blob)
                .await
                .unwrap();
        }

        Mock::given(method("HEAD"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .respond_with(|request: &Request| {
                let mounted = request.url.query_pairs().any(|(key, _)| key == "from");
                ResponseTemplate::new(if mounted { 201 } else { 202 })
                    .insert_header("Location", "/session")
            })
            .mount(&mock_server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/session"))
            .respond_with(ResponseTemplate::new(201))
            .expect(u64::from(offered.is_none()))
            .mount(&mock_server)
            .await;

        let downstream = ReplicationDownstream {
            target_namespace: target.map(|target| Namespace::try_new(target).unwrap()),
            namespace_filter: filter
                .map(|filter| Regex::new(filter).unwrap())
                .into_iter()
                .collect(),
            ..test_downstream("test".to_string(), downstream_client(&mock_server.uri()))
        };
        let downstream_namespace = downstream.remote(&namespace).unwrap();
        let ctx = PushContext {
            downstream_namespace: &downstream_namespace,
            ..push_context(&downstream, &blob_store, &metadata_store, &namespace)
        };
        push_one_blob(&ctx, &blob).await.unwrap();

        let requests = mock_server.received_requests().await.unwrap();
        let hints: Vec<String> = requests
            .iter()
            .flat_map(|request| request.url.query_pairs())
            .filter(|(key, _)| key == "from")
            .map(|(_, from)| from.into_owned())
            .collect();
        assert_eq!(
            hints,
            Vec::from_iter(offered),
            "sibling {sibling:?}, target {target:?}, filter {filter:?}"
        );
        drop(mock_server);
    }
}

#[tokio::test]
async fn push_blob_falls_back_to_upload_when_mount_is_rejected() {
    const SIBLING: &str = "nginx/base";

    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    metadata_store
        .insert_reference(
            &Namespace::try_new(SIBLING).unwrap(),
            &config,
            &LinkKind::Blob(config.clone()),
        )
        .await
        .unwrap();

    // Blob missing in the target => mount attempt.
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/{config}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;
    // Reject the mount POST (it carries `from`) with 403 and open a session
    // for the plain fall-back POST; `.expect(2)` asserts both happen.
    let session = format!("/v2/{NAMESPACE}/blobs/uploads/s");
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .respond_with(move |req: &Request| {
            if req.url.query_pairs().any(|(k, _)| k == "from") {
                ResponseTemplate::new(403)
            } else {
                ResponseTemplate::new(202).insert_header("Location", session.as_str())
            }
        })
        .expect(2)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/s")))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("a rejected mount must fall back to a normal upload");

    drop(mock_server);
}

/// An OCI error envelope body with the given `code`.
fn oci_error_body(code: &str) -> Value {
    json!({ "errors": [{ "code": code, "message": "rejected" }] })
}

#[tokio::test]
async fn repeated_layer_digest_uploads_the_blob_once() {
    // Without dedup both entries HEAD-miss concurrently and both upload;
    // every mock is pinned to `.expect(1)`.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let layer = put_blob_direct(&blob_store, b"twice-listed layer").await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "layers": [
            { "mediaType": "application/vnd.oci.image.layer.v1.tar", "digest": layer.to_string(), "size": 18 },
            { "mediaType": "application/vnd.oci.image.layer.v1.tar", "digest": layer.to_string(), "size": 18 },
        ],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    mount_blob_upload_accepted(&mock_server, NAMESPACE, &[&layer]).await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("a manifest repeating a layer digest must push it once");

    drop(mock_server);
}

#[tokio::test]
async fn converged_tag_push_skips_the_blob_sweep_but_puts_the_manifest() {
    // The converged probe runs before child recursion and the blob sweep, so
    // a tag push of a manifest the downstream holds costs one manifest HEAD
    // and one manifest PUT, which carries the push time: zero blob HEADs,
    // zero uploads.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let layer_a = put_blob_direct(&blob_store, b"layer-a-bytes").await;
    let layer_b = put_blob_direct(&blob_store, b"layer-b-bytes").await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar",
                "digest": layer_a.to_string(),
                "size": 13,
            },
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar",
                "digest": layer_b.to_string(),
                "size": 13,
            },
        ],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    // Without the standard `Accept` types a content-negotiating downstream may
    // answer with a converted representation whose digest never matches.
    let digest_str = manifest_digest.to_string();
    let body_len = manifest_bytes.len();
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(move |request: &Request| {
            let accepts: Vec<&str> = request
                .headers
                .get_all("accept")
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect();
            for expected in [
                OCI_MANIFEST_MEDIA_TYPE,
                OCI_INDEX_MEDIA_TYPE,
                DOCKER_MANIFEST_MEDIA_TYPE,
                DOCKER_MANIFEST_LIST_MEDIA_TYPE,
            ] {
                assert!(
                    accepts.contains(&expected),
                    "manifest probe must accept '{expected}', got: {accepts:?}"
                );
            }
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, digest_str.as_str())
                .insert_header("Content-Length", body_len.to_string().as_str())
        })
        .expect(1)
        .mount(&mock_server)
        .await;
    for blob in [&config, &layer_a, &layer_b] {
        Mock::given(method("HEAD"))
            .and(path(format!("/v2/{NAMESPACE}/blobs/{blob}")))
            .respond_with(ResponseTemplate::new(404))
            .expect(0)
            .mount(&mock_server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .respond_with(ResponseTemplate::new(202))
        .expect(0)
        .mount(&mock_server)
        .await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let outcome = push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("a converged manifest must skip the blob sweep");
    assert_eq!(
        outcome,
        PushOutcome::Converged,
        "a digest-matching HEAD before the blob sweep must converge"
    );
    drop(mock_server);
}

#[tokio::test]
async fn converged_child_skips_its_own_put_inside_index_recursion() {
    // Each recursed child runs its own converged HEAD-skip: a child the
    // downstream already holds is not re-PUT while the index still lands.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let child = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "layers": [],
    });
    let child_bytes = serde_json::to_vec(&child).unwrap();
    let child_digest = put_blob_direct(&blob_store, &child_bytes).await;
    let index = json!({
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [{
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "digest": child_digest.to_string(),
            "size": child_bytes.len(),
        }],
    });
    let index_bytes = serde_json::to_vec(&index).unwrap();
    let index_digest = put_blob_direct(&blob_store, &index_bytes).await;

    // The index probe misses (404), the child probe hits (converged).
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{child_digest}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, child_digest.to_string().as_str())
                .insert_header("Content-Length", child_bytes.len().to_string().as_str()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{child_digest}")))
        .respond_with(ResponseTemplate::new(201))
        .expect(0)
        .mount(&mock_server)
        .await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &index_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let outcome = push_manifest(
        &ctx,
        &index_digest,
        Some(&Tag::try_new("v1").unwrap()),
        index_bytes,
    )
    .await
    .expect("a converged child must skip its PUT while the index still lands");
    assert_eq!(outcome, PushOutcome::Pushed);
    drop(mock_server);
}

#[tokio::test]
async fn blob_head_503_fails_the_push_without_upload_attempt() {
    // A transient blob-probe failure must fail the push so the job
    // retries; treating it as absent would start a pointless full upload.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/{config}")))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .respond_with(ResponseTemplate::new(202))
        .expect(0)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(201))
        .expect(0)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let result = push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await;

    assert!(
        result.is_err(),
        "a 503 blob HEAD must fail the push (retryable), got: {result:?}"
    );
    drop(mock_server);
}

#[tokio::test]
async fn failed_patch_cancels_the_upload_session() {
    // An upload failure must best-effort DELETE the open session exactly
    // once and still propagate the original upload error.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let config = put_blob_direct(&blob_store, br#"{"c":1}"#).await;
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": config.to_string(),
            "size": 7,
        },
        "layers": [],
    });
    let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/{config}")))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .respond_with(
            ResponseTemplate::new(202)
                .insert_header("Location", format!("/v2/{NAMESPACE}/blobs/uploads/s")),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/s")))
        .respond_with(ResponseTemplate::new(500))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/s")))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(201))
        .expect(0)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let result = push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await;

    assert!(
        result.is_err(),
        "the original upload failure must propagate past the session cancel, got: {result:?}"
    );
    drop(mock_server);
}

#[tokio::test]
async fn converged_subject_manifest_still_pushes_referrers_fallback() {
    // A prior attempt's primary PUT can land while its fallback PUT fails;
    // a blanket converged-skip would then never retry the fallback,
    // stranding the referrer.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let subject = put_blob_direct(&blob_store, b"subject-bytes").await;
    let (manifest_bytes, _) = referrer_manifest(&subject);
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    // The HEAD reports the converged state, but a subject-bearing manifest
    // bypasses the skip, so this mock carries no `.expect()`.
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, manifest_digest.to_string().as_str())
                .insert_header("Content-Length", manifest_bytes.len().to_string().as_str()),
        )
        .mount(&mock_server)
        .await;

    // The re-issued primary PUT returns no `OCI-Subject` (OCI-1.0 downstream).
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let fallback_tag = subject.referrers_fallback_tag();
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("a converged subject-bearing manifest must re-push the referrers fallback");

    drop(mock_server);
}

#[tokio::test]
async fn push_manifest_puts_when_downstream_holds_a_different_digest() {
    // The PUT must still run so receiver-side LWW can arbitrate the divergence.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();
    let manifest_bytes = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "layers": [],
    }))
    .unwrap();
    let manifest_digest = put_blob_direct(&blob_store, &manifest_bytes).await;

    let other_digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, other_digest)
                .insert_header("Content-Length", "2"),
        )
        .mount(&mock_server)
        .await;
    mount_manifest_put(&mock_server, NAMESPACE, "v1", &manifest_digest).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &manifest_digest,
        Some(&Tag::try_new("v1").unwrap()),
        manifest_bytes,
    )
    .await
    .expect("a divergent downstream digest must still PUT");

    drop(mock_server);
}

#[tokio::test]
async fn push_index_recovers_typeless_child_content_type_from_link() {
    // A body may omit `mediaType`; without recovering it from the revision
    // link the PUT carries no `Content-Type` and the receiver rejects it 400.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let child = json!({ "schemaVersion": 2, "layers": [] });
    let child_bytes = serde_json::to_vec(&child).unwrap();
    let child_digest = put_blob_direct(&blob_store, &child_bytes).await;
    let index = json!({
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [{
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "digest": child_digest.to_string(),
            "size": child_bytes.len(),
        }],
    });
    let index_bytes = serde_json::to_vec(&index).unwrap();
    let index_digest = put_blob_direct(&blob_store, &index_bytes).await;

    // Seed only the child's revision link with its stored media type.
    metadata_store
        .put_revision(
            &Namespace::try_new(NAMESPACE).unwrap(),
            &child_digest.clone(),
            Some(media_type(OCI_MANIFEST_MEDIA_TYPE)),
            None,
            None,
        )
        .await
        .unwrap();

    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{child_digest}")))
        .and(header("Content-Type", OCI_MANIFEST_MEDIA_TYPE))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, child_digest.to_string().as_str()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .and(header("Content-Type", OCI_INDEX_MEDIA_TYPE))
        .respond_with(
            ResponseTemplate::new(201)
                .insert_header(DOCKER_CONTENT_DIGEST, index_digest.to_string().as_str()),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    push_manifest(
        &ctx,
        &index_digest,
        Some(&Tag::try_new("v1").unwrap()),
        index_bytes,
    )
    .await
    .expect("a typeless child must recover its Content-Type and the index must land");

    drop(mock_server);
}

/// The registry cache of `BuildKit` is an index of layers, which no retry makes
/// manifests; an image among them is read from its record.
#[tokio::test]
async fn an_index_replicates_its_manifests_and_never_a_layer() {
    metrics_provider::initialize_metrics();
    for layout in EVERY_LAYOUT {
        let mock_server = MockServer::start().await;
        let stack = fs_test_stack_in(*layout).await;
        let (blob_store, metadata_store) = (&stack.blob_store, &stack.metadata_store);
        let namespace = Namespace::try_new(NAMESPACE).unwrap();
        let (image, config, layer) = seed_manifest(blob_store, metadata_store, &namespace).await;
        let registry = create_test_registry(blob_store.clone(), metadata_store.clone());
        let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
        let ctx = push_context(&downstream, blob_store, metadata_store, &namespace);
        let tag = Tag::try_new("v2").unwrap();
        let index = async |child: &Digest| {
            let body = json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [{
                    "mediaType": OCI_MANIFEST_MEDIA_TYPE,
                    "digest": child,
                    "size": 1,
                }],
            });
            let body = body.to_string().into_bytes();
            let reference = Reference::Tag(tag.clone());
            let put = put_manifest_direct(&registry, &namespace, &reference, None, &body)
                .await
                .unwrap();
            (put.digest, body)
        };

        mount_blobs_present(&mock_server, NAMESPACE, &[&config, &layer]).await;
        mount_manifest_put(&mock_server, NAMESPACE, &image.to_string(), &image).await;
        let (digest, body) = index(&image).await;
        // Only 1.14 needs this copy of the manifest: its record holds the body.
        blob_store.delete_blob(&image).await.unwrap();
        mount_manifest_put(&mock_server, NAMESPACE, tag.as_ref(), &digest).await;
        push_manifest(&ctx, &digest, Some(&tag), body)
            .await
            .unwrap();

        let (digest, body) = index(&layer).await;
        let refused = push_manifest(&ctx, &digest, None, body).await;
        assert!(
            matches!(refused, Err(Error::InvalidManifest(_))),
            "{refused:?}"
        );
    }
}

/// A body that can never parse is terminal: reporting it as `Internal` would
/// have the queue retry the same bytes until the budget dies.
#[tokio::test]
async fn push_manifest_rejects_invalid_content_as_terminal() {
    metrics_provider::initialize_metrics();
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();
    // The rejection precedes every HTTP call, so the downstream is unroutable
    // on purpose: a dialled request surfaces as `Client`, failing the assert.
    let downstream = test_downstream("test".to_string(), downstream_client("http://127.0.0.1:1"));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);

    let unparseable = b"not json".to_vec();
    let stored = put_blob_direct(&blob_store, &unparseable).await;
    let error = push_manifest(
        &ctx,
        &stored,
        Some(&Tag::try_new("v1").unwrap()),
        unparseable,
    )
    .await
    .expect_err("an unparseable body must fail the push");
    assert!(
        matches!(error, Error::InvalidManifest(_)),
        "an unparseable body must be terminal, got: {error:?}"
    );
}

#[tokio::test]
async fn delete_manifest_stamps_header_and_distinguishes_superseded() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .and(header(
            X_ANGOS_SOURCE_TIMESTAMP,
            instant(SOURCE_TS).to_rfc3339(),
        ))
        .respond_with(
            ResponseTemplate::new(409).set_body_json(oci_error_body(REPLICATION_SUPERSEDED_CODE)),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Tag(Tag::try_new("v1").unwrap()),
        None,
        Some(instant(SOURCE_TS)),
    )
    .await
    .expect("an LWW-superseded delete-409 must be treated as success");

    drop(mock_server);
}

#[tokio::test]
async fn delete_manifest_of_absent_target_is_converged_not_pushed() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/gone")))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&mock_server)
        .await;

    let outcome = delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Tag(Tag::try_new("gone").unwrap()),
        None,
        None,
    )
    .await
    .expect("an already-absent delete must succeed");
    assert_eq!(
        outcome,
        PushOutcome::Converged,
        "an already-absent delete is a converged no-op, not an applied delete"
    );
    drop(mock_server);
}

#[tokio::test]
async fn delete_manifest_of_unsupported_downstream_is_unsupported_not_error() {
    // A downstream rejecting tag deletion with 405 must complete the job as
    // Unsupported, not error and dead-letter one job per deletion event.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(405))
        .mount(&mock_server)
        .await;

    let outcome = delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Tag(Tag::try_new("v1").unwrap()),
        None,
        None,
    )
    .await
    .expect("a 405 tag delete must complete, not error");
    assert_eq!(outcome, PushOutcome::Unsupported);
    drop(mock_server);
}

#[tokio::test]
async fn delete_manifest_propagates_non_superseded_409_as_error() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/v1")))
        .respond_with(ResponseTemplate::new(409).set_body_json(oci_error_body("CONFLICT")))
        .expect(1)
        .mount(&mock_server)
        .await;

    let result = delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Tag(Tag::try_new("v1").unwrap()),
        None,
        None,
    )
    .await;
    assert!(
        result.is_err(),
        "a non-superseded delete-409 must propagate as an error"
    );

    drop(mock_server);
}

#[tokio::test]
async fn upload_into_session_cancels_when_local_blob_read_fails() {
    // The session is already open; a missing local blob must cancel it, not
    // strand it on the downstream.
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let absent = Digest::sha256_of_bytes(b"never-written-locally");
    let session = UploadSession {
        url: format!("{}/v2/{NAMESPACE}/blobs/uploads/sess-1", mock_server.uri()),
        auth: None,
    };
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/sess-1")))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);
    let result = upload_into_session(&ctx, &absent, &session).await;
    assert!(result.is_err(), "a missing local blob must fail the upload");

    // .expect(1) on the DELETE verifies the session was cancelled.
    drop(mock_server);
}

/// A referrer manifest with a subject; returns `(body bytes, digest)`.
fn referrer_manifest(subject: &Digest) -> (Vec<u8>, Digest) {
    let body = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "subject": { "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": subject.to_string(), "size": 2 },
            "layers": [],
        }))
        .unwrap();
    let digest = Digest::sha256_of_bytes(&body);
    (body, digest)
}

#[tokio::test]
async fn deleting_last_referrer_removes_the_fallback_tag() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    let subject = Digest::sha256_of_bytes(b"the-subject");
    let (referrer_body, referrer) = referrer_manifest(&subject);
    let fallback_tag = subject.referrers_fallback_tag();

    // The downstream still holds the referrer, so the delete can read its
    // subject before removing it.
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, referrer.to_string().as_str())
                .set_body_bytes(referrer_body),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(ResponseTemplate::new(202))
        .mount(&mock_server)
        .await;
    // The fallback index lists only this referrer.
    let index = json!({
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [{ "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": referrer.to_string(), "size": 2 }],
    });
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(
                    DOCKER_CONTENT_DIGEST,
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .set_body_json(index),
        )
        .mount(&mock_server)
        .await;
    // Emptied: the fallback tag itself must be deleted (expect verifies it ran).
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(202))
        .expect(1)
        .mount(&mock_server)
        .await;

    let outcome = delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Digest(referrer.clone()),
        None,
        None,
    )
    .await
    .expect("the digest delete must succeed");
    assert_eq!(outcome, PushOutcome::Pushed);

    drop(mock_server);
}

#[tokio::test]
async fn deleting_a_referrer_keeps_its_siblings_in_the_fallback_index() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    let subject = Digest::sha256_of_bytes(b"shared-subject");
    let (referrer_body, referrer) = referrer_manifest(&subject);
    let sibling = Digest::sha256_of_bytes(b"sibling-referrer");
    let fallback_tag = subject.referrers_fallback_tag();

    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(DOCKER_CONTENT_DIGEST, referrer.to_string().as_str())
                .set_body_bytes(referrer_body),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(ResponseTemplate::new(202))
        .mount(&mock_server)
        .await;
    let index = json!({
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [
            { "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": referrer.to_string(), "size": 2 },
            { "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": sibling.to_string(), "size": 3 },
        ],
    });
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(
                    DOCKER_CONTENT_DIGEST,
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .set_body_json(index),
        )
        .mount(&mock_server)
        .await;
    // Sibling remains, so the index is re-PUT (not deleted).
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Digest(referrer.clone()),
        None,
        None,
    )
    .await
    .expect("the digest delete must succeed");

    // The re-PUT index keeps the sibling and drops the deleted referrer.
    let put_body = mock_server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .find(|r| r.method.as_str() == "PUT" && r.url.path().ends_with(fallback_tag.as_ref()))
        .map(|r| r.body)
        .expect("the fallback index must be re-PUT");
    let index: Value = serde_json::from_slice(&put_body).expect("the re-PUT index must be JSON");
    let manifests = index["manifests"].as_array().cloned().unwrap_or_default();
    let digests: Vec<String> = manifests
        .iter()
        .filter_map(|m| m["digest"].as_str().map(str::to_string))
        .collect();
    assert_eq!(
        digests,
        vec![sibling.to_string()],
        "only the sibling must remain"
    );

    drop(mock_server);
}

/// The retry case: the first attempt's DELETE already landed, so only the
/// subject carried in the payload can still name the stale descriptor.
#[tokio::test]
async fn a_retried_delete_prunes_the_fallback_index_from_the_carried_subject() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;

    let subject = Digest::sha256_of_bytes(b"retried-subject");
    let (_, referrer) = referrer_manifest(&subject);
    let fallback_tag = subject.referrers_fallback_tag();

    // Carrying the subject spares this round-trip, which could only ever 404.
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(ResponseTemplate::new(404))
        .expect(0)
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{referrer}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;
    let index = json!({
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [{ "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": referrer.to_string(), "size": 2 }],
    });
    Mock::given(method("GET"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header(
                    DOCKER_CONTENT_DIGEST,
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .set_body_json(index),
        )
        .mount(&mock_server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/v2/{NAMESPACE}/manifests/{fallback_tag}")))
        .respond_with(ResponseTemplate::new(202))
        .expect(1)
        .mount(&mock_server)
        .await;

    delete_manifest(
        &downstream_client(&mock_server.uri()),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Namespace::try_new(NAMESPACE).unwrap(),
        &Reference::Digest(referrer.clone()),
        Some(&subject),
        None,
    )
    .await
    .expect("an already-absent delete must succeed");

    // .expect(1) on the fallback DELETE verifies the stale descriptor was pruned.
    drop(mock_server);
}

/// A dropped upload future never reaches its own cancel, so a sibling killed
/// mid-transfer would leave its session open on the downstream until GC.
#[tokio::test]
async fn a_failing_blob_lets_its_siblings_finish_their_upload() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let failing = put_blob_direct(&blob_store, b"fails").await;
    let sibling = put_blob_direct(&blob_store, b"transfers").await;

    // The probe fails outright, so this blob errors before it opens a session.
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/{failing}")))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock_server)
        .await;
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/{sibling}")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/")))
        .respond_with(
            ResponseTemplate::new(202)
                .insert_header("Location", format!("/v2/{NAMESPACE}/blobs/uploads/s1")),
        )
        .mount(&mock_server)
        .await;
    // Slow enough that the sibling is still mid-upload when the other blob fails.
    Mock::given(method("PUT"))
        .and(path(format!("/v2/{NAMESPACE}/blobs/uploads/s1")))
        .respond_with(ResponseTemplate::new(201).set_delay(StdDuration::from_millis(300)))
        .expect(1)
        .mount(&mock_server)
        .await;

    let body = json!({
        "schemaVersion": 2,
        "config": { "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": failing.to_string(), "size": 5 },
        "layers": [
            { "mediaType": OCI_MANIFEST_MEDIA_TYPE, "digest": sibling.to_string(), "size": 9 },
        ],
    });
    let manifest = Manifest::from_slice(body.to_string().as_bytes()).unwrap();
    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);

    push_blobs(&ctx, &manifest)
        .await
        .expect_err("a failing blob must fail the sweep");

    // .expect(1) on the PUT verifies the sibling finished instead of being dropped.
    drop(mock_server);
}

/// A manifest PUT only checks that an index child's bytes exist, never that
/// they parse, so a child may name a layer of any size. Reading it whole to
/// discover that is the memory exhaustion, so the size is asked first.
#[tokio::test]
async fn an_index_child_over_the_manifest_limit_is_refused_before_it_is_read() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    let oversized = vec![b'x'; DEFAULT_MAX_MANIFEST_SIZE_BYTES + 1];
    let child_digest = put_blob_direct(&blob_store, &oversized).await;

    let index = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [{
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": child_digest.to_string(),
            "size": oversized.len(),
        }],
    });
    let index_bytes = serde_json::to_vec(&index).unwrap();
    let index_digest = put_blob_direct(&blob_store, &index_bytes).await;

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);

    let error = push_manifest(
        &ctx,
        &index_digest,
        Some(&Tag::try_new("v1").unwrap()),
        index_bytes,
    )
    .await
    .expect_err("an oversized index child must not be buffered");
    assert!(
        matches!(&error, Error::InvalidManifest(msg) if msg.contains("over the")),
        "the child must be refused as an invalid manifest, got: {error:?}"
    );
}

/// Each nesting level holds its manifest body while the level below pushes, so
/// a chain of indexes each naming the next is memory an authenticated pusher
/// controls. Content addressing rules out a true cycle, leaving depth.
#[tokio::test]
async fn an_index_chain_deeper_than_the_cap_is_refused() {
    metrics_provider::initialize_metrics();
    let mock_server = MockServer::start().await;
    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();

    // Innermost is a plain manifest; wrap it in one index per level.
    let leaf = json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "layers": [],
    });
    let leaf_bytes = serde_json::to_vec(&leaf).unwrap();
    let mut digest = put_blob_direct(&blob_store, &leaf_bytes).await;
    let mut bytes = leaf_bytes;

    for _ in 0..=MAX_INDEX_DEPTH {
        let index = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [{
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": digest.to_string(),
                "size": bytes.len(),
            }],
        });
        bytes = serde_json::to_vec(&index).unwrap();
        digest = put_blob_direct(&blob_store, &bytes).await;
    }

    let downstream = test_downstream("test".to_string(), downstream_client(&mock_server.uri()));
    let namespace = Namespace::try_new(NAMESPACE).unwrap();
    let ctx = push_context(&downstream, &blob_store, &metadata_store, &namespace);

    let error = push_manifest(&ctx, &digest, Some(&Tag::try_new("v1").unwrap()), bytes)
        .await
        .expect_err("a chain past the cap must not be followed");
    assert!(
        matches!(&error, Error::InvalidManifest(msg) if msg.contains("nests deeper")),
        "the chain must be refused as an invalid manifest, got: {error:?}"
    );
}
