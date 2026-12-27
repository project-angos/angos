//! S3 backend tests, against a live rustfs at `ANGOS_TEST_S3_ENDPOINT`
//! (default `http://127.0.0.1:9000`) unless they mock it.

use std::io::Error as IoError;
use std::mem;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use angos_s3_client::test_util::{integration_config, mock_config, test_endpoint};
use angos_s3_client::{
    Backend as S3Backend, BackendConfig as S3Config, Error as S3Error, UploadedPart,
};
use bytes::Bytes;
use bytesize::ByteSize;
use futures_util::future::{join_all, ready};
use futures_util::{FutureExt, StreamExt, TryStreamExt, stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio::{join, select, spawn, try_join};
use uuid::Uuid;
use wiremock::matchers::{header_exists, method, path_regex, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use super::{
    MAX_PART_SIZE, MIN_PART_SIZE, PART_BUFFERS, PartPlan, next_part_number,
    plan_known_length_parts, staged_key,
};
use crate::claim::proof;
use crate::s3::Backend;
use crate::test_util::frame;
use crate::tests::{
    InPlaceUpload, in_place_upload_goes_on_after_a_death,
    in_place_upload_is_finished_after_a_death, interrupted, object_store_conformance,
};
use crate::{ByteStream, Error, ObjectStore, PresignedStore, UploadProgress};

fn backend() -> Backend {
    backend_with(false, ByteSize::mib(5).as_u64())
}

fn backend_with(uniform_parts: bool, part_size: u64) -> Backend {
    backend_at(test_endpoint(), uniform_parts, part_size)
}

fn backend_at(endpoint: String, uniform_parts: bool, part_size: u64) -> Backend {
    let config = S3Config {
        endpoint,
        multipart_copy_threshold: ByteSize::mib(5),
        multipart_copy_chunk_size: ByteSize::mib(5),
        multipart_part_size: ByteSize(part_size),
        ..integration_config(format!("storage-s3-tests/{}", Uuid::new_v4()))
    };
    let client = Arc::new(S3Backend::try_new(&config).expect("s3 client"));
    Backend::builder(client)
        .part_size(part_size)
        .uniform_parts(uniform_parts)
        .build()
}

object_store_conformance!((backend(), ()));

/// Over a page of children sharing a first character forces the re-split; the
/// boundary-named `v` dir and `v0` object pin the range edges (`v0` has no
/// same-named dir, as rustfs drops such a prefix). Compared against a serial
/// listing, since rustfs's `ListObjectsV2` can omit existing keys.
#[tokio::test]
async fn list_all_children_partitions_skewed_names_completely() {
    let store = backend();

    let mut dirs: Vec<String> = (0..1100).map(|i| format!("v{i:04}")).collect();
    dirs.extend(["v", "va", "va-x", "va.y", "vaz"].map(str::to_string));
    stream::iter(dirs.iter().cloned().map(|name| {
        let store = store.clone();
        async move {
            store
                .put(&format!("skew/{name}/leaf"), Bytes::from_static(b"x"))
                .await
                .unwrap();
        }
    }))
    .buffer_unordered(64)
    .collect::<Vec<_>>()
    .await;
    store
        .put("skew/v0", Bytes::from_static(b"o"))
        .await
        .unwrap();

    let children = store.list_all_children("skew").await.unwrap();
    let mut sub_prefixes = children.sub_prefixes;
    let mut objects = children.objects;
    let (mut plain_prefixes, mut plain_objects) = plain_list_children(&store, "skew").await;
    sub_prefixes.sort();
    objects.sort();
    plain_prefixes.sort();
    plain_objects.sort();
    assert_eq!(sub_prefixes, plain_prefixes);
    assert_eq!(objects, plain_objects);

    assert!(
        plain_prefixes.len() > 1000,
        "the fixture must exceed one page, got {}",
        plain_prefixes.len()
    );
    assert_eq!(plain_objects, ["v0"]);
}

async fn plain_list_children(store: &Backend, prefix: &str) -> (Vec<String>, Vec<String>) {
    let mut sub_prefixes = Vec::new();
    let mut objects = Vec::new();
    let mut token = None;
    loop {
        let page = store
            .list_children(prefix, 1000, token, None)
            .await
            .unwrap();
        sub_prefixes.extend(page.sub_prefixes);
        objects.extend(page.objects);
        match page.next_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    (sub_prefixes, objects)
}

/// The flat fan-out matches a serial listing (not the put set, see above), with
/// boundary-named keys and keys in the open end ranges.
#[tokio::test]
async fn list_all_matches_a_plain_serial_list() {
    let store = backend();

    let mut keys: Vec<String> = (0..1100).map(|i| format!("data/{i:04}/blob")).collect();
    keys.extend(
        [
            "0", "0z", "9", "A", "Z", "_", "a", "m", "m0", "z", "zz", "~edge",
        ]
        .map(str::to_string),
    );
    stream::iter(keys.iter().map(|key| {
        let store = store.clone();
        let key = format!("flat/{key}");
        async move { store.put(&key, Bytes::from_static(b"x")).await.unwrap() }
    }))
    .buffer_unordered(64)
    .collect::<Vec<_>>()
    .await;

    let mut plain: Vec<String> = store.list_in_order("flat").try_collect().await.unwrap();
    let mut scanned: Vec<String> = store.list_all("flat").try_collect().await.unwrap();
    plain.sort();
    scanned.sort();
    assert_eq!(scanned, plain);
}

async fn committed_part_sizes(store: &Backend, key: &str) -> Vec<u64> {
    let uploads = store
        .client
        .list_multipart_uploads(key, None, None)
        .await
        .unwrap()
        .uploads;
    match uploads.into_iter().find(|u| u.key == key) {
        Some(u) => store
            .client
            .list_parts(key, &u.upload_id)
            .await
            .unwrap()
            .iter()
            .map(|p| p.size)
            .collect(),
        None => Vec::new(),
    }
}

async fn has_open_multipart(store: &Backend, key: &str) -> bool {
    let uploads = store
        .client
        .list_multipart_uploads(key, None, None)
        .await
        .unwrap()
        .uploads;
    uploads.into_iter().any(|u| u.key == key)
}

#[tokio::test]
async fn upload_uniform_round_trip() {
    let store = backend_with(true, 5 * 1024 * 1024);
    let key = format!("up/uniform/{}/data", Uuid::new_v4());

    let chunks: Vec<Vec<u8>> = vec![
        vec![0x41; 2 * 1024 * 1024],
        vec![0x42; 4 * 1024 * 1024],
        vec![0x43; 6 * 1024 * 1024],
    ];
    let mut total = 0u64;
    for chunk in &chunks {
        let len = chunk.len() as u64;
        total = store
            .write_upload(&key, frame(chunk), Some(len))
            .await
            .unwrap();
    }
    let expected_total: u64 = chunks.iter().map(|c| c.len() as u64).sum();
    assert_eq!(total, expected_total);
    store.complete_upload(&key).await.unwrap();
    let assembled = store.get(&key).await.unwrap();
    assert_eq!(assembled.len() as u64, expected_total);
    let mut expected = Vec::with_capacity(assembled.len());
    for chunk in &chunks {
        expected.extend_from_slice(chunk);
    }
    assert_eq!(assembled, expected);
}

/// A chunked (`None`) upload, as `docker push` sends, flushes parts of the
/// configured `part_size` and stages the tail.
#[tokio::test]
async fn upload_unknown_length_emits_part_size_parts() {
    const PART: u64 = 10 * 1024 * 1024;
    let store = backend_with(false, PART);
    let key = format!("up/chunked-partsize/{}/data", Uuid::new_v4());
    // Two 10 MiB parts and a 3 MiB remainder.
    let data: Vec<u8> = (0..23 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();

    let total = store.write_upload(&key, frame(&data), None).await.unwrap();
    assert_eq!(total, data.len() as u64);
    assert_eq!(
        committed_part_sizes(&store, &key).await,
        vec![PART, PART],
        "chunked uploads flush part_size parts, not 5 MiB parts"
    );
    store.complete_upload(&key).await.unwrap();
    assert_eq!(store.get(&key).await.unwrap(), data);
}

/// A write reads its body only while it holds a part buffer, whether it drains
/// a chunked body or restages a known-length one.
#[tokio::test]
async fn upload_reads_its_body_under_a_part_buffer() {
    let store = backend();
    for len in [None, Some(4)] {
        let key = format!("up/part-buffer/{}/data", Uuid::new_v4());
        let buffers = store.part_buffers.clone();
        let body: ByteStream = Box::pin(stream::once(async move {
            assert_eq!(
                buffers.available_permits(),
                PART_BUFFERS - 1,
                "a {len:?} write must hold one part buffer while it reads"
            );
            Ok(Bytes::from_static(b"body"))
        }));
        store.write_upload(&key, body, len).await.unwrap();
    }
}

/// The closing `PUT` copies or streams the staged remainder rather than
/// loading it, so it needs no part buffer, with or without a multipart.
#[tokio::test]
async fn complete_upload_takes_no_part_buffer() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    for size in [3, MIN_PART_SIZE + 3] {
        let key = format!("up/complete-buffer/{}/data", Uuid::new_v4());
        let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        store
            .write_upload(&key, frame(&data), Some(size))
            .await
            .unwrap();

        let all_buffers = store
            .part_buffers
            .clone()
            .acquire_many_owned(u32::try_from(PART_BUFFERS).unwrap())
            .await
            .unwrap();
        timeout(Duration::from_secs(30), store.complete_upload(&key))
            .await
            .expect("completing must not wait for a part buffer")
            .unwrap();
        drop(all_buffers);
        assert_eq!(store.get(&key).await.unwrap(), data);
    }
}

#[tokio::test]
async fn upload_uniform_mixed_known_then_chunked_stays_uniform() {
    const PART: u64 = 10 * 1024 * 1024;
    let store = backend_with(true, PART);
    let key = format!("up/uniform-mixed/{}/data", Uuid::new_v4());
    let first: Vec<u8> = (0..PART).map(|i| (i % 251) as u8).collect();
    let second: Vec<u8> = (0..23 * 1024 * 1024u32).map(|i| (i % 241) as u8).collect();

    let first_len = first.len() as u64;
    store
        .write_upload(&key, frame(&first), Some(first_len))
        .await
        .unwrap();
    let total = store
        .write_upload(&key, frame(&second), None)
        .await
        .unwrap();
    assert_eq!(total, (first.len() + second.len()) as u64);

    let sizes = committed_part_sizes(&store, &key).await;
    assert!(
        sizes.iter().all(|&s| s == PART),
        "mixing a known-length and a chunked PATCH must keep all non-final parts at part_size, got {sizes:?}"
    );

    store.complete_upload(&key).await.unwrap();
    let mut expected = first;
    expected.extend_from_slice(&second);
    assert_eq!(store.get(&key).await.unwrap(), expected);
}

/// The staged tail of a known-length write folds into the chunked one.
#[tokio::test]
async fn upload_nonuniform_known_then_chunked_round_trips() {
    const PART: u64 = 10 * 1024 * 1024;
    let store = backend_with(false, PART);
    let key = format!("up/nonuniform-cross/{}/data", Uuid::new_v4());
    let first: Vec<u8> = (0..7 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let second: Vec<u8> = (0..13 * 1024 * 1024u32).map(|i| (i % 241) as u8).collect();

    let first_len = first.len() as u64;
    store
        .write_upload(&key, frame(&first), Some(first_len))
        .await
        .unwrap();
    let total = store
        .write_upload(&key, frame(&second), None)
        .await
        .unwrap();
    assert_eq!(total, (first.len() + second.len()) as u64);

    store.complete_upload(&key).await.unwrap();
    let mut expected = first;
    expected.extend_from_slice(&second);
    assert_eq!(store.get(&key).await.unwrap(), expected);
}

#[tokio::test]
async fn upload_unknown_length_small_chunked_body_round_trips() {
    const PART: u64 = 10 * 1024 * 1024;
    let store = backend_with(false, PART);
    let key = format!("up/chunked-small/{}/data", Uuid::new_v4());
    let data: Vec<u8> = (0..1024 * 1024u32).map(|i| (i % 251) as u8).collect();

    let total = store.write_upload(&key, frame(&data), None).await.unwrap();
    assert_eq!(total, data.len() as u64);
    assert!(
        !has_open_multipart(&store, &key).await,
        "a sub-floor chunked body must not open a main multipart upload"
    );
    assert_eq!(
        store
            .client
            .head_object(&staged_key(&key, 0))
            .await
            .unwrap()
            .size,
        data.len() as u64,
        "the body must be staged directly at the committed offset"
    );

    store.complete_upload(&key).await.unwrap();
    assert_eq!(store.get(&key).await.unwrap(), data);
}

#[tokio::test]
async fn upload_unknown_length_resumes_across_writes() {
    let store = backend_with(true, 5 * 1024 * 1024);
    let key = format!("up/chunked-resume/{}/data", Uuid::new_v4());
    let first: Vec<u8> = vec![0x41; 7 * 1024 * 1024]; // 1 part + 2 MiB staged
    let second: Vec<u8> = vec![0x42; 6 * 1024 * 1024]; // combined 8 MiB staged -> 1 part + 3 MiB

    store.write_upload(&key, frame(&first), None).await.unwrap();
    let total = store
        .write_upload(&key, frame(&second), None)
        .await
        .unwrap();
    assert_eq!(total, (first.len() + second.len()) as u64);
    store.complete_upload(&key).await.unwrap();

    let mut expected = first.clone();
    expected.extend_from_slice(&second);
    assert_eq!(store.get(&key).await.unwrap(), expected);
}

/// Non-uniform mode flushes at the configured `part_size`, not the 5 MiB floor.
#[tokio::test]
async fn upload_nonuniform_flushes_at_configured_part_size_not_min() {
    const PART_SIZE: u64 = 8 * 1024 * 1024;
    let store = backend_with(false, PART_SIZE);
    let key = format!("up/nonuniform-cfg/{}/data", Uuid::new_v4());

    let first: Vec<u8> = (0..6 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let first_len = first.len() as u64;
    let total = store
        .write_upload(&key, frame(&first), Some(first_len))
        .await
        .unwrap();
    assert_eq!(
        total, first_len,
        "total tracks staged bytes below the threshold"
    );

    assert_eq!(
        committed_part_sizes(&store, &key).await.len(),
        0,
        "6 MiB < 8 MiB part_size: no part may be emitted yet"
    );
    assert_eq!(
        store
            .client
            .head_object(&staged_key(&key, 0))
            .await
            .unwrap()
            .size,
        first_len,
        "all bytes must remain staged below the configured threshold"
    );
    assert!(
        !has_open_multipart(&store, &key).await,
        "no multipart upload should open before the first flush"
    );

    let second: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let second_len = second.len() as u64;
    store
        .write_upload(&key, frame(&second), Some(second_len))
        .await
        .unwrap();

    assert_eq!(
        committed_part_sizes(&store, &key).await.len(),
        1,
        "crossing part_size must emit exactly one part"
    );
    assert!(
        has_open_multipart(&store, &key).await,
        "a multipart upload must now be open"
    );

    store.complete_upload(&key).await.unwrap();
    let assembled = store.get(&key).await.unwrap();
    let mut expected = first;
    expected.extend_from_slice(&second);
    assert_eq!(assembled, expected);
}

#[tokio::test]
async fn upload_abort_removes_orphans_and_staged() {
    let store = backend();
    let prefix = format!("up/abort/{}", Uuid::new_v4());
    let key = format!("{prefix}/data");

    store.client.create_multipart_upload(&key).await.unwrap();
    store.client.create_multipart_upload(&key).await.unwrap();
    store
        .client
        .put_object(&staged_key(&key, 0), Bytes::from_static(b"leftover"))
        .await
        .unwrap();

    store.abort_upload(&key).await.unwrap();

    let remaining = store
        .client
        .list_multipart_uploads(&key, None, None)
        .await
        .unwrap()
        .uploads;
    assert!(remaining.iter().all(|u| u.key != key));
    assert!(
        matches!(
            store
                .client
                .head_object(&staged_key(&key, 0))
                .await
                .unwrap_err(),
            S3Error::NotFound(_)
        ),
        "staged remainder must be deleted by abort"
    );
    store.delete_prefix(&prefix).await.unwrap();
}

#[tokio::test]
async fn presign_get_returns_a_url() {
    let store = backend();
    let url = store
        .presign_get("blob/x", Duration::from_mins(1), None)
        .await
        .unwrap();
    assert!(
        url.contains("blob/x") && url.contains("X-Amz-Signature"),
        "expected a SigV4 presigned URL, got: {url}",
    );
}

/// Two prune runs sharing a bucket race to abort the same upload.
#[tokio::test]
async fn abort_upload_tolerates_an_upload_a_peer_already_aborted() {
    let server = MockServer::start().await;
    let key = "blob/pending";
    let config = S3Config {
        key_prefix: "abort-race".to_string(),
        ..mock_config(server.uri())
    };

    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <ListMultipartUploadsResult>
              <IsTruncated>false</IsTruncated>
              <Upload>
                <Key>{}/{key}</Key>
                <UploadId>upload-1</UploadId>
                <Initiated>2026-01-01T00:00:00Z</Initiated>
              </Upload>
            </ListMultipartUploadsResult>"#,
            config.key_prefix
        )))
        .mount(&server)
        .await;

    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(404).set_body_string(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <Error><Code>NoSuchUpload</Code></Error>"#,
        ))
        .mount(&server)
        .await;

    let client = Arc::new(S3Backend::try_new(&config).expect("s3 client"));
    let backend = Backend::builder(client).build();

    backend
        .abort_upload(key)
        .await
        .expect("an upload a peer already aborted must count as aborted");
}

#[test]
fn known_length_parts_stay_within_the_s3_part_bounds() {
    let cases = [
        // (uniform, part_size, available)
        (false, MIN_PART_SIZE, 1024),
        (false, MIN_PART_SIZE, MIN_PART_SIZE),
        (false, MIN_PART_SIZE, MAX_PART_SIZE),
        (false, MIN_PART_SIZE, MAX_PART_SIZE + 1),
        (false, MIN_PART_SIZE, 100 * 1024 * 1024 * 1024),
        (true, MIN_PART_SIZE, 100 * 1024 * 1024 * 1024),
    ];

    for (uniform, part_size, available) in cases {
        let PartPlan {
            count,
            emit_size,
            restaged,
        } = plan_known_length_parts(uniform, part_size, available);
        assert_eq!(
            count * emit_size + restaged,
            available,
            "{uniform}/{part_size}/{available} must account for every byte"
        );
        if count > 0 {
            assert!(
                (MIN_PART_SIZE..=MAX_PART_SIZE).contains(&emit_size),
                "{uniform}/{part_size}/{available} emitted a {emit_size}-byte part"
            );
        }
    }
}

/// The remainder is buffered in memory, so it must stay small.
#[test]
fn splitting_a_huge_append_leaves_a_small_remainder() {
    let PartPlan {
        count, restaged, ..
    } = plan_known_length_parts(false, MIN_PART_SIZE, 100 * 1024 * 1024 * 1024);
    assert!(
        restaged < count,
        "restaging {restaged} bytes defeats the point of splitting"
    );
}

#[test]
fn part_size_below_the_s3_floor_is_raised_to_it() {
    let client = Arc::new(
        S3Backend::try_new(&mock_config("http://127.0.0.1:1".to_owned())).expect("s3 client"),
    );
    let backend = Backend::builder(client).part_size(1024).build();

    let plan = plan_known_length_parts(true, backend.part_size, MIN_PART_SIZE * 3);
    assert_eq!(plan.emit_size, MIN_PART_SIZE);
}

/// Without this guard the 10,001st part streams in full before S3 refuses it.
#[test]
fn part_number_past_the_s3_limit_is_refused() {
    let part = |n: u32| UploadedPart {
        part_number: n,
        e_tag: String::new(),
        size: MIN_PART_SIZE,
    };
    let mut parts: Vec<UploadedPart> = (1..=9_999).map(part).collect();

    assert_eq!(
        next_part_number(&parts).expect("10,000th part fits"),
        10_000
    );

    parts.push(part(10_000));
    let error = next_part_number(&parts).expect_err("the 10,001st part must be refused");
    assert!(error.to_string().contains("10000"), "got: {error}");
}

/// The request bounds on the bare name, and the directory child of that name
/// is dropped rather than re-emitted forever.
#[tokio::test]
async fn list_children_bounds_on_the_bare_name_and_drops_the_named_child() {
    let server = MockServer::start().await;
    let config = S3Config {
        key_prefix: "kp".to_string(),
        ..mock_config(server.uri())
    };

    Mock::given(method("GET"))
        // Not `kp/sa/v1/`: that skips `v1.2`, which sorts before it.
        .and(query_param("start-after", "kp/sa/v1"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult>
              <IsTruncated>false</IsTruncated>
              <CommonPrefixes><Prefix>kp/sa/v1/</Prefix></CommonPrefixes>
              <CommonPrefixes><Prefix>kp/sa/v1.2/</Prefix></CommonPrefixes>
              <Contents><Key>kp/sa/v2</Key></Contents>
            </ListBucketResult>"#,
        ))
        .expect(1)
        .mount(&server)
        .await;

    let client = Arc::new(S3Backend::try_new(&config).expect("s3 client"));
    let page = Backend::builder(client)
        .build()
        .list_children("sa", 10, None, Some("v1".to_string()))
        .await
        .expect("listing must succeed");

    assert_eq!(
        page.sub_prefixes,
        vec!["v1.2".to_string()],
        "the directory named by start_after must not be re-emitted"
    );
    assert_eq!(page.objects, vec!["v2".to_string()]);
}

const MIB: usize = 1024 * 1024;

/// `size` bytes, different at each offset for each `seed`.
fn bytes(size: usize, seed: usize) -> Vec<u8> {
    (0..=250).cycle().skip(seed).take(size).collect()
}

/// Sits between a [`Backend`] and the live S3, noting every request but the
/// proofs that a holder lives which a slow machine makes due.
struct Recorder {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    /// The request whose next answer turns into another status once S3 applied
    /// it.
    losing: Arc<Mutex<Option<(String, u16)>>>,
}

impl Recorder {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let recorder = Self {
            address: listener.local_addr().unwrap(),
            requests: Arc::default(),
            losing: Arc::default(),
        };
        let requests = recorder.requests.clone();
        let losing = recorder.losing.clone();
        let proved = Arc::default();
        spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let endpoint = test_endpoint();
                let server = TcpStream::connect(endpoint.strip_prefix("http://").unwrap())
                    .await
                    .unwrap();
                let (from_client, mut to_client) = client.into_split();
                let (mut from_server, to_server) = server.into_split();
                let current = Arc::new(Mutex::new(String::new()));
                let sent = record(
                    from_client,
                    to_server,
                    requests.clone(),
                    current.clone(),
                    Arc::clone(&proved),
                );
                let losing = losing.clone();
                let answered = async move {
                    let mut buf = vec![0; 64 * 1024];
                    loop {
                        let read = from_server.read(&mut buf).await?;
                        let lost = losing
                            .lock()
                            .unwrap()
                            .take_if(|(losing, _)| *losing == *current.lock().unwrap());
                        if let Some((_, status)) = &lost {
                            let answer =
                                format!("HTTP/1.1 {status} Lost\r\ncontent-length: 0\r\n\r\n");
                            to_client.write_all(answer.as_bytes()).await?;
                        } else {
                            to_client.write_all(&buf[..read]).await?;
                        }
                        if lost.is_some() || read == 0 {
                            return to_client.shutdown().await;
                        }
                    }
                };
                spawn(async move { try_join!(sent, answered) });
            }
        });
        recorder
    }

    /// The requests since the last call: the method, the key under the test's
    /// prefix without what a run makes up, and the names of the parameters.
    fn take(&self) -> Vec<String> {
        mem::take(&mut *self.requests.lock().unwrap())
    }

    /// Have the client told `status` instead: one that says nothing of what S3
    /// did, or 503, by which S3 itself says that it did nothing.
    fn lose_answer_of(&self, request: &str, status: u16) {
        *self.losing.lock().unwrap() = Some((request.to_string(), status));
    }
}

/// The client writes a request's head only once the last answer is in, so a
/// head always starts a read.
async fn record(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    requests: Arc<Mutex<Vec<String>>>,
    last: Arc<Mutex<String>>,
    proved: Arc<Mutex<Option<Instant>>>,
) -> Result<(), IoError> {
    let proof_length = format!("content-length: {}\r\n", proof().len());
    let mut buf = vec![0; 64 * 1024];
    loop {
        let read = from.read(&mut buf).await?;
        if read == 0 {
            return to.shutdown().await;
        }
        let head = String::from_utf8_lossy(&buf[..read]);
        if let Some(request) = request_name(&head) {
            last.lock().unwrap().clone_from(&request);
            let headers = head.to_ascii_lowercase();
            let claims = headers.contains("if-none-match");
            let is_proof = !claims
                && request.starts_with("PUT scratch/chunk.")
                && headers.contains(&proof_length);
            let mut proved = proved.lock().unwrap();
            // One that comes sooner is a request too many.
            let due = is_proof && proved.is_some_and(|at| at.elapsed() > Duration::from_secs(2));
            if claims || is_proof {
                *proved = Some(Instant::now());
            }
            if !due {
                requests.lock().unwrap().push(request);
            }
        }
        to.write_all(&buf[..read]).await?;
    }
}

fn request_name(head: &str) -> Option<String> {
    let (method, rest) = head.split_once(' ')?;
    let method = ["GET", "HEAD", "PUT", "POST", "DELETE"]
        .into_iter()
        .find(|known| *known == method)?;
    let (target, headers) = rest.split_once(" HTTP/1.1\r\n")?;
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let key = path.rsplit_once("/up/").map_or(path, |(_, key)| key);
    let key = key.split_once("tail.").map_or(key, |_| "scratch/tail");
    let parameters: Vec<&str> = query
        .split('&')
        .map(|parameter| {
            parameter
                .split_once('=')
                .map_or(parameter, |(name, _)| name)
        })
        .collect();
    let copies = headers.to_ascii_lowercase().contains("x-amz-copy-source");
    Some(format!(
        "{method} {key}{}{}{}",
        if query.is_empty() { "" } else { "?" },
        parameters.join("&"),
        if copies { " COPY" } else { "" }
    ))
}

/// What each call costs, and that a finish assembles the object in place: no
/// request copies it, and at most the tail short of a part is sent again.
#[tokio::test]
async fn in_place_upload_never_copies_the_object() {
    let recorder = Recorder::start().await;
    let backend = || {
        let endpoint = format!("http://{}", recorder.address);
        backend_at(endpoint, /* uniform_parts= */ true, MIN_PART_SIZE)
    };

    // Recorded at all, a copy would show.
    let store = backend();
    store.put("up/a", Bytes::from_static(b"x")).await.unwrap();
    recorder.take();
    store.copy("up/a", "up/b").await.unwrap();
    assert_eq!(recorder.take(), ["HEAD a", "PUT b COPY"]);

    // No chunk at all.
    let store = backend();
    InPlaceUpload::new(&store).finish().await.unwrap();
    assert_eq!(
        recorder.take(),
        ["PUT data", "PUT scratch/chunk.0", "PUT data"]
    );

    // One short chunk.
    let store = backend();
    let mut upload = InPlaceUpload::new(&store);
    upload.append(frame(b"short"), Some(5)).await.unwrap();
    assert_eq!(recorder.take(), ["PUT data"]);
    upload.finish().await.unwrap();
    assert_eq!(recorder.take(), ["PUT scratch/chunk.1", "HEAD data"]);

    // Two short ones, which no part can hold before the last.
    let store = backend();
    let mut upload = InPlaceUpload::new(&store);
    upload.append(frame(b"short"), Some(5)).await.unwrap();
    recorder.take();
    upload.append(frame(b" too"), Some(4)).await.unwrap();
    assert_eq!(
        recorder.take(),
        ["PUT scratch/chunk.1", "GET data", "PUT scratch/tail"]
    );
    upload.finish().await.unwrap();
    assert_eq!(
        recorder.take(),
        ["PUT scratch/chunk.2", "GET scratch/tail", "PUT data"]
    );

    // A short one folded into the first part of the long one behind it.
    let store = backend();
    let mut upload = InPlaceUpload::new(&store);
    upload.append(frame(b"short"), Some(5)).await.unwrap();
    recorder.take();
    let long = bytes(5 * MIB, 1);
    upload
        .append(frame(&long), Some(long.len() as u64))
        .await
        .unwrap();
    assert_eq!(
        recorder.take(),
        [
            "PUT scratch/chunk.1",
            "GET data",
            "POST data?uploads",
            "PUT data?partNumber&uploadId",
            "PUT scratch/tail",
        ]
    );
    upload.finish().await.unwrap();
    assert_eq!(
        recorder.take(),
        [
            "PUT scratch/chunk.2",
            "GET scratch/tail",
            "PUT data?partNumber&uploadId",
            "POST data?uploadId",
        ]
    );
    // A client that lost the answer has nothing sent again.
    upload.finish().await.unwrap();
    assert_eq!(
        recorder.take(),
        ["PUT scratch/chunk.2", "GET scratch/chunk.2", "HEAD data"]
    );
    assert_eq!(upload.object().await, [&b"short"[..], &long].concat());
    upload.discard().await.unwrap();
}

/// Each short chunk stages all that no part holds yet, and only the progress
/// before the last append may still be gone on from.
#[tokio::test]
async fn in_place_upload_of_short_chunks_keeps_two_tails() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    for _ in 0..5 {
        upload.append(frame(b"short"), Some(5)).await.unwrap();
    }

    let mut left = store.list("up/scratch", 20, None).await.unwrap().items;
    left.retain(|name| name.starts_with("tail."));
    let progress = &upload.progress;
    let mut kept = [progress.folded.clone(), progress.tail.clone()].map(Option::unwrap);
    kept.sort_unstable();
    assert_eq!(left, kept);
    upload.discard().await.unwrap();
}

/// Chunks appended to one upload and the parts they make before the finish, in
/// MiB.
struct PartCase {
    uniform: bool,
    /// Each with whether its length is declared.
    chunks: &'static [(usize, bool)],
    part_sizes: &'static [usize],
}

/// Every way to cut chunks into parts yields the same bytes, and only a uniform
/// upload keeps its parts at the part size.
#[tokio::test]
async fn in_place_upload_cuts_chunks_into_parts() {
    let case = |uniform, chunks, part_sizes| PartCase {
        uniform,
        chunks,
        part_sizes,
    };
    let cases = [
        case(true, &[(1, true), (10, true)], &[5, 5]),
        case(false, &[(1, true), (10, true)], &[11]),
        case(true, &[(1, false), (10, false)], &[5, 5]),
        case(true, &[(11, true), (4, false), (1, true)], &[5, 5, 5]),
        case(false, &[(6, true), (1, true), (5, true)], &[6, 6]),
        case(false, &[(11, false), (1, true)], &[5, 5]),
    ];
    for PartCase {
        uniform,
        chunks,
        part_sizes,
    } in cases
    {
        let store = backend_with(uniform, MIN_PART_SIZE);
        let mut upload = InPlaceUpload::new(&store);
        let mut expected = Vec::new();
        for (size, declared) in chunks {
            let chunk = bytes(size * MIB, expected.len() + 7);
            let len = declared.then_some(chunk.len() as u64);
            upload.append(frame(&chunk), len).await.unwrap();
            expected.extend_from_slice(&chunk);
        }

        let context = format!("uniform {uniform}, chunks {chunks:?}");
        assert_eq!(upload.progress.size, expected.len() as u64, "{context}");
        let parts: Vec<usize> = upload
            .progress
            .parts
            .iter()
            .map(|part| usize::try_from(part.size).unwrap() / MIB)
            .collect();
        assert_eq!(parts, part_sizes, "{context}");

        upload.finish().await.unwrap();
        assert!(upload.object().await == expected, "{context}: wrong bytes");
        // A rerun meets an upload id that is gone.
        upload.finish().await.unwrap();
        assert!(
            upload.object().await == expected,
            "{context}: after a rerun"
        );
        upload.discard().await.unwrap();
    }
}

/// A short body stores itself and a long one opens a multipart upload, yet only
/// one of them may own the object.
#[tokio::test]
async fn in_place_first_appends_of_any_length_have_one_winner() {
    let store = backend();
    let long = bytes(5 * MIB, 3);
    let mut short = InPlaceUpload::new(&store);
    let mut declared = short.clone();
    let mut chunked = short.clone();
    let appended = join!(
        short.append(frame(b"short"), Some(5)),
        declared.append(frame(&long), Some(long.len() as u64)),
        chunked.append(frame(&long), None)
    );

    let mut winners = Vec::new();
    for (appended, upload, body) in [
        (appended.0, short, &b"short"[..]),
        (appended.1, declared, &long),
        (appended.2, chunked, &long),
    ] {
        match appended {
            Ok(()) => winners.push((upload, body)),
            Err(e) => assert_eq!(e, Error::UploadConflict),
        }
    }
    let Ok([(upload, body)]) = <[_; 1]>::try_from(winners) else {
        panic!("one append must win");
    };
    let mut left = store.list("up/scratch", 10, None).await.unwrap().items;
    left.retain(|name| name.starts_with("tail."));
    assert_eq!(left, Vec::from_iter(upload.progress.tail.clone()));
    upload.finish().await.unwrap();
    assert!(upload.object().await == body, "not the winner's bytes");
    upload.discard().await.unwrap();
}

/// An open long upload must not pass for an empty one either, which only the
/// size of the object at its key tells.
#[tokio::test]
async fn in_place_long_first_append_shuts_out_a_stale_short_one() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    let mut stale = upload.clone();
    let long = bytes(5 * MIB, 13);
    upload.append(frame(&long), None).await.unwrap();

    assert_eq!(
        stale.append(frame(b"short"), Some(5)).await,
        Err(Error::UploadConflict)
    );
    assert_eq!(stale.finish().await, Err(Error::UploadConflict));
    upload.finish().await.unwrap();
    assert!(upload.object().await == long, "not the long body's bytes");
    upload.discard().await.unwrap();
}

/// A long first append that fails gives back all it took: its multipart upload
/// and its claim. The object it made to claim the upload stays, for a late
/// delete could meet the finished one.
#[tokio::test]
async fn in_place_long_append_is_retried_after_a_failure() {
    let recorder = Recorder::start().await;
    let endpoint = format!("http://{}", recorder.address);
    let store = backend_at(endpoint, /* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    let long = bytes(6 * MIB, 5);

    for (len, released) in [
        (None, "PUT scratch/chunk.0"),
        (Some(7 * MIB as u64), "PUT scratch/chunk.1"),
    ] {
        upload.append(interrupted(&long), len).await.unwrap_err();
        let requests = recorder.take();
        assert_eq!(
            requests[requests.len() - 2..],
            ["DELETE data?uploadId", released],
            "{len:?}"
        );
    }

    upload.append(frame(b"short"), Some(5)).await.unwrap();
    // Failing on a later offset must keep the multipart upload it did not open.
    upload.append(frame(&long), None).await.unwrap();
    upload.append(interrupted(&long), None).await.unwrap_err();
    upload.append(frame(b"end"), Some(3)).await.unwrap();
    upload.finish().await.unwrap();
    let expected = [&b"short"[..], &long, b"end"].concat();
    assert!(upload.object().await == expected, "wrong bytes");
    upload.discard().await.unwrap();
}

/// The object that a long first append claims the upload with has to outlive a
/// cancel: without it the next append would take the upload up again.
#[tokio::test]
async fn in_place_cancel_after_a_failed_long_append_takes_no_more() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    let long = bytes(6 * MIB, 19);
    upload.append(interrupted(&long), None).await.unwrap_err();
    upload.cancel().await.unwrap();

    let late = upload.append(frame(b"late"), Some(4)).await;
    assert_eq!(late, Err(Error::UploadConflict));
    upload.discard().await.unwrap();
}

/// What S3 applied while the answer got lost must not cost the client its
/// upload: a claimed offset would stay taken for good.
#[tokio::test]
async fn in_place_upload_survives_the_loss_of_the_answer_to_a_claim() {
    let recorder = Recorder::start().await;
    let backend = || {
        let endpoint = format!("http://{}", recorder.address);
        backend_at(endpoint, /* uniform_parts= */ true, MIN_PART_SIZE)
    };
    let long = bytes(6 * MIB, 17);

    // The client sends a request again after the second status, and then meets
    // its own claim.
    for status in [502, 503] {
        for (first, lost) in [
            (&b"short"[..], "PUT data"),
            (&long, "PUT data"),
            (b"short", "PUT scratch/chunk.1"),
            (b"short", "PUT scratch/chunk.2"),
            (&long, "POST data?uploadId"),
        ] {
            let store = backend();
            let mut upload = InPlaceUpload::new(&store);
            recorder.lose_answer_of(lost, status);
            let context = format!("{} bytes, {status} to {lost}", first.len());
            upload
                .append(frame(first), None)
                .await
                .unwrap_or_else(|e| panic!("{context}: {e}"));
            upload
                .append(frame(b"end"), Some(3))
                .await
                .unwrap_or_else(|e| panic!("{context}: {e}"));
            // Another one means that it waited for its own to lapse.
            assert_eq!(upload.progress.claims, 2, "{context}");
            upload
                .finish()
                .await
                .unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(*recorder.losing.lock().unwrap(), None, "{context}");
            assert!(
                upload.object().await == [first, b"end"].concat(),
                "{context}"
            );
            upload.discard().await.unwrap();
        }

        let store = backend();
        let upload = InPlaceUpload::new(&store);
        recorder.lose_answer_of("PUT data", status);
        upload.cancel().await.unwrap();
        assert_eq!(upload.finish().await, Err(Error::UploadConflict));
    }

    // Told that the offset is taken, a late duplicate of a chunk takes nothing,
    // or it would bring back the progress of long ago.
    let store = backend();
    let mut upload = InPlaceUpload::new(&store);
    let mut late = upload.clone();
    upload.append(frame(b"short"), Some(5)).await.unwrap();
    let appended = late.append(frame(b"short"), Some(5)).await;
    assert_eq!(appended, Err(Error::UploadConflict));
    // Nor when it is not told, for the claim it then finds is not its own.
    late.progress = upload.progress.clone();
    upload.append(frame(b"end"), Some(3)).await.unwrap();
    for status in [502, 503] {
        recorder.lose_answer_of("PUT scratch/chunk.1", status);
        let appended = late.append(frame(b"end"), Some(3)).await;
        assert_eq!(appended, Err(Error::UploadConflict));
        assert_eq!(*recorder.losing.lock().unwrap(), None);
    }
}

#[tokio::test]
async fn in_place_discard_aborts_the_multipart_upload() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    let long = bytes(6 * MIB, 9);
    upload.append(frame(&long), None).await.unwrap();
    let upload_id = upload.progress.upload_id.clone().unwrap();
    assert_eq!(
        store.client.list_parts("up/data", &upload_id).await,
        Ok(upload.progress.parts.clone())
    );

    upload.discard().await.unwrap();
    upload.discard().await.unwrap();

    let parts = store.client.list_parts("up/data", &upload_id).await;
    assert!(matches!(parts, Err(S3Error::NotFound(_))), "{parts:?}");
    let left = store.list("", 10, None).await.unwrap().items;
    assert_eq!(left, Vec::<String>::new());
}

/// A client that goes away during its first long append takes the id of the
/// multipart upload with it, and so does an answer that got lost.
#[tokio::test]
async fn in_place_uploads_end_with_no_multipart_upload_left() {
    let recorder = Recorder::start().await;
    let endpoint = format!("http://{}", recorder.address);
    let store = backend_at(endpoint, /* uniform_parts= */ true, MIN_PART_SIZE);
    let started = async || {
        let progress = UploadProgress::default();
        let long = bytes(6 * MIB, 19);
        let body: ByteStream = Box::pin(frame(&long).chain(stream::pending()));
        let current = || ready(Ok(true)).boxed();
        let append = store.append_upload(InPlaceUpload::TARGET, &progress, body, None, &current);
        let sent = async {
            while !recorder
                .take()
                .iter()
                .any(|request| request.contains("partNumber"))
            {
                sleep(Duration::from_millis(10)).await;
            }
        };
        select! {
            _ = append => panic!("the body never ends"),
            () = sent => {}
        }
    };
    let left = async || {
        let uploads = store.list_multipart_uploads(None, None).await.unwrap();
        uploads.uploads.len()
    };

    started().await;
    assert_eq!(left().await, 1);
    let upload = InPlaceUpload::new(&store);
    // The claim of the append that never ended is there still.
    assert_eq!(upload.cancel().await, Err(Error::UploadConflict));
    upload.discard().await.unwrap();
    assert_eq!(left().await, 0);

    let mut upload = InPlaceUpload::new(&store);
    upload.append(frame(b"short"), Some(5)).await.unwrap();
    store
        .client
        .create_multipart_upload(InPlaceUpload::TARGET.key)
        .await
        .unwrap();
    upload.cancel().await.unwrap();
    assert_eq!(left().await, 0);
}

/// Uploads that each hold a first part while asking for a second buffer would
/// wait on each other forever.
#[tokio::test]
async fn in_place_append_needs_one_part_buffer_at_a_time() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let others = u32::try_from(PART_BUFFERS - 1).unwrap();
    let _held = store
        .part_buffers
        .clone()
        .acquire_many_owned(others)
        .await
        .unwrap();
    let long = bytes(6 * MIB, 11);
    timeout(
        Duration::from_secs(30),
        InPlaceUpload::new(&store).append(frame(&long), None),
    )
    .await
    .expect("one part buffer must be enough")
    .unwrap();
    store.discard_upload(InPlaceUpload::TARGET).await.unwrap();
}

#[tokio::test]
async fn in_place_upload_outlives_a_dead_request() {
    let long = bytes(6 * MIB, 21);
    let starts = [&b""[..], b"start ", &long];
    let lost = [&b"short"[..], &long];
    let appends = starts
        .iter()
        .flat_map(|start| lost.map(|lost| (start, lost)));
    let appends = appends.map(async |(start, lost)| {
        let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
        in_place_upload_goes_on_after_a_death(&store, start, lost).await;
    });
    let finishes = starts.map(async |start| {
        let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
        in_place_upload_is_finished_after_a_death(&store, start).await;
    });
    // One that died once it had claimed the object, which says nothing of it.
    let half_closed = async {
        let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
        let upload = InPlaceUpload::new(&store);
        store.put("up/data", proof()).await.unwrap();
        assert_eq!(upload.is_closed_by_it().await, None);
        upload.finish().await.unwrap();
        assert_eq!(upload.is_closed_by_it().await, Some(true));
        assert_eq!(upload.object().await, b"");
    };
    join!(join_all(appends), join_all(finishes), half_closed);
}

/// The run that took the empty object first may finish between any two looks of
/// another one at it.
#[tokio::test]
async fn in_place_finish_of_an_empty_upload_may_be_overtaken_at_any_look() {
    for looks_before in 1..=3 {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path_regex("/up/data$"))
            .and(header_exists("if-none-match"))
            .respond_with(ResponseTemplate::new(412))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        for (content, looks) in [(proof(), looks_before), (Bytes::new(), u64::MAX)] {
            let object = ResponseTemplate::new(200)
                .insert_header("content-length", content.len())
                .set_body_bytes(content);
            Mock::given(|request: &Request| request.url.path().ends_with("/up/data"))
                .respond_with(object)
                .up_to_n_times(looks)
                .mount(&server)
                .await;
        }

        let client = Arc::new(S3Backend::try_new(&mock_config(server.uri())).expect("s3 client"));
        let store = Backend::builder(client).build();
        let finished = InPlaceUpload::new(&store).finish().await;
        assert_eq!(finished, Ok(()), "after {looks_before} looks");
    }
}

/// A part of a dead request that lands late replaces one of the upload's own,
/// or comes when it is finished.
#[tokio::test]
async fn in_place_finish_refuses_a_part_a_dead_request_overwrote() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut upload = InPlaceUpload::new(&store);
    let long = bytes(6 * MIB, 23);
    let overwrite = async |upload: &InPlaceUpload<'_>| {
        let upload_id = upload.progress.upload_id.as_ref().unwrap();
        let part = Bytes::from(bytes(5 * MIB, 24));
        let size = part.len() as u64;
        let part = stream::iter([Ok(part)]);
        store
            .client
            .upload_part_streaming("up/data", upload_id, 1, size, part)
            .await
    };
    upload.append(frame(&long), None).await.unwrap();
    overwrite(&upload).await.unwrap();
    upload.finish().await.unwrap_err();
    // Still the claim, not an assembled object.
    let claim = proof().len() as u64;
    assert_eq!(store.head("up/data").await.unwrap().size, claim);
    upload.discard().await.unwrap();

    let mut upload = InPlaceUpload::new(&store);
    upload.append(frame(&long), None).await.unwrap();
    upload.finish().await.unwrap();
    overwrite(&upload).await.unwrap_err();
    let object = upload.object().await;
    assert!(object == long, "the late part changed the object");
}

/// It may wait for long, and others need the buffer to go on at all.
#[tokio::test]
async fn in_place_append_waits_for_another_without_a_part_buffer() {
    let store = backend_with(/* uniform_parts= */ true, MIN_PART_SIZE);
    let mut first = InPlaceUpload::new(&store);
    let mut second = first.clone();
    let body: ByteStream = Box::pin(frame(&bytes(6 * MIB, 25)).chain(stream::pending()));
    let first = first.append(body, Some(ByteSize::mib(20).as_u64()));
    let second = async {
        while !store.exists("up/data").await.unwrap() {
            sleep(Duration::from_millis(10)).await;
        }
        second.append(frame(b"short"), None).await
    };
    let free = async {
        let staged = async || {
            let scratch = store.list("up/scratch", 10, None).await.unwrap().items;
            scratch.iter().any(|name| name.starts_with("tail."))
        };
        while !staged().await {
            sleep(Duration::from_millis(10)).await;
        }
        // The first one streams its part.
        let every = u32::try_from(PART_BUFFERS).unwrap();
        let _ = store.part_buffers.acquire_many(every).await.unwrap();
    };
    select! {
        appended = first => panic!("the body never ends: {appended:?}"),
        appended = second => panic!("it held a part buffer until its end: {appended:?}"),
        () = free => {}
    }
}
