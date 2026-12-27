use std::io::Error as IoError;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::{BoxFuture, join_all, ready};
use futures_util::{FutureExt, StreamExt, stream};
use tokio::time::timeout;

use crate::test_util::frame;
use crate::{ByteStream, Error, ObjectStore, UploadProgress, UploadTarget, closing_record};

/// One in-place upload under the directory `up`, whose progress goes through
/// JSON between two calls as a stored session does. A clone is another request
/// that read the same session.
#[derive(Clone)]
pub struct InPlaceUpload<'a> {
    pub store: &'a dyn ObjectStore,
    pub progress: UploadProgress,
    /// What the last append stored.
    pub session: Arc<Mutex<UploadProgress>>,
    /// What [`Self::finish`] is to have the object known as.
    pub name: &'static str,
}

impl<'a> InPlaceUpload<'a> {
    pub const TARGET: UploadTarget<'static> = UploadTarget {
        key: "up/data",
        scratch: "up/scratch",
    };

    pub fn new(store: &'a dyn ObjectStore) -> Self {
        Self {
            store,
            progress: UploadProgress::default(),
            session: Arc::default(),
            name: "blob",
        }
    }

    /// Another request for the same session, which dies before it stores its own.
    pub fn dying(&self) -> Self {
        Self {
            session: Arc::new(Mutex::new(self.progress.clone())),
            ..self.clone()
        }
    }

    pub fn is_current(&self) -> BoxFuture<'_, Result<bool, Error>> {
        ready(Ok(*self.session.lock().unwrap() == self.progress)).boxed()
    }

    pub async fn append(&mut self, body: ByteStream, len: Option<u64>) -> Result<(), Error> {
        let current = || self.is_current();
        let appended = self
            .store
            .append_upload(Self::TARGET, &self.progress, body, len, &current)
            .await?;
        if let Some((progress, _claim)) = appended {
            let stored = serde_json::to_vec(&progress).unwrap();
            self.progress = serde_json::from_slice(&stored).unwrap();
            self.session.lock().unwrap().clone_from(&self.progress);
        }
        Ok(())
    }

    fn record(&self) -> Vec<u8> {
        serde_json::to_vec(&(self.name, &self.progress)).unwrap()
    }

    pub async fn finish(&self) -> Result<(), Error> {
        let current = || self.is_current();
        let closed = self
            .store
            .close_upload(Self::TARGET, &self.progress, &self.record(), &current)
            .await?;
        self.store
            .finish_upload(Self::TARGET, &self.progress, closed)
            .await
    }

    pub async fn cancel(&self) -> Result<(), Error> {
        self.store.cancel_upload(Self::TARGET, &self.progress).await
    }

    pub async fn discard(&self) -> Result<(), Error> {
        self.store.discard_upload(Self::TARGET).await
    }

    /// Whether this is the request that closed the upload; `None` when none did.
    pub async fn is_closed_by_it(&self) -> Option<bool> {
        let record = closing_record(self.store, Self::TARGET).await.unwrap();
        record.map(|record| record == self.record())
    }

    /// The object as readers see it.
    pub async fn object(&self) -> Vec<u8> {
        self.store.get(Self::TARGET.key).await.unwrap()
    }
}

/// A body whose client goes away after `sent`.
pub fn interrupted(sent: &[u8]) -> ByteStream {
    let gone = stream::once(async { Err(IoError::other("client went away")) });
    Box::pin(frame(sent).chain(gone))
}

/// An append that dies while it reads its body, or once it is done but before its
/// session is stored: the client goes on where its session says. What the dead
/// one left, or a session of its that lands late, reaches no object.
pub async fn in_place_upload_goes_on_after_a_death(
    store: &dyn ObjectStore,
    start: &[u8],
    lost: &[u8],
) {
    let mut upload = InPlaceUpload::new(store);
    if !start.is_empty() {
        let len = Some(start.len() as u64);
        upload.append(frame(start), len).await.unwrap();
    }
    let mut reading = upload.dying();
    let body: ByteStream = Box::pin(frame(lost).chain(stream::pending()));
    timeout(Duration::from_secs(2), reading.append(body, None))
        .await
        .expect_err("the body never ends");
    let mut late = upload.dying();
    // As long as what the upload ends up with.
    late.append(frame(b"lost as well!"), None).await.unwrap();

    // Several requests of the client at once.
    let bodies = [&b"first one"[..], b"the other", b"third one"];
    let appends = bodies.map(|body| {
        let mut upload = upload.clone();
        async move {
            let appended = upload.append(frame(body), Some(body.len() as u64)).await;
            (appended, upload, body)
        }
    });
    let mut won = Vec::new();
    for (appended, upload, body) in join_all(appends).await {
        match appended {
            Ok(()) => won.push((upload, body)),
            Err(e) => assert_eq!(e, Error::UploadConflict),
        }
    }
    assert_eq!(won.len(), 1, "one of them must go on");
    let (mut upload, body) = won.remove(0);
    upload.append(frame(b" end"), Some(4)).await.unwrap();
    upload.finish().await.unwrap();

    let context = format!("{} bytes, then {} lost", start.len(), lost.len());
    let whole = [start, body, b" end"].concat();
    assert!(upload.object().await == whole, "{context}: wrong bytes");
    let conflict = Err(Error::UploadConflict);
    assert_eq!(late.append(frame(b" more"), Some(5)).await, conflict);
    assert_eq!(late.finish().await, conflict);
    assert_eq!(late.cancel().await, conflict);
    assert!(
        upload.object().await == whole,
        "{context}: the dead request changed the object"
    );
}

/// The closing request died, or the one before it: a finish goes on, too.
pub async fn in_place_upload_is_finished_after_a_death(store: &dyn ObjectStore, start: &[u8]) {
    let mut upload = InPlaceUpload::new(store);
    if !start.is_empty() {
        let len = Some(start.len() as u64);
        upload.append(frame(start), len).await.unwrap();
    }
    let mut late = upload.dying();
    late.append(frame(b"as long"), None).await.unwrap();
    upload.finish().await.unwrap();
    upload.finish().await.unwrap();
    let size = start.len();
    assert!(upload.object().await == start, "{size} bytes: wrong bytes");
    assert_eq!(late.finish().await, Err(Error::UploadConflict));
    assert!(
        upload.object().await == start,
        "{size} bytes: the dead request changed the object"
    );
}

/// Stamps out the [`ObjectStore`](crate::ObjectStore) contract tests for one
/// backend. `$fixture` is evaluated in every test, inside a child module, and
/// yields `(store, guard)`, the guard living as long as the test.
macro_rules! object_store_conformance {
    ($fixture:expr) => {
        mod object_store_suite {
            use bytes::Bytes;
            use futures_util::future::join_all;
            use tokio::io::AsyncReadExt;
            use tokio::join;

            use super::*;
            use crate::test_util::frame;
            use crate::tests::{InPlaceUpload, interrupted};
            use crate::upload_session::pending_key;
            use crate::{Children, Error, ObjectStore, UploadProgress};

            #[tokio::test]
            async fn put_overwrites_existing_object() {
                let (store, _guard) = $fixture;
                store
                    .put("ow/a/k", Bytes::from_static(b"v1"))
                    .await
                    .unwrap();
                store
                    .put("ow/a/k", Bytes::from_static(b"v2"))
                    .await
                    .unwrap();
                assert_eq!(store.get("ow/a/k").await.unwrap(), b"v2");
            }

            #[tokio::test]
            async fn create_if_absent_first_create_wins_second_keeps_original() {
                let (store, _guard) = $fixture;
                assert!(
                    store
                        .create_if_absent("cia/k", Bytes::from_static(b"first"))
                        .await
                        .unwrap()
                );
                assert!(
                    !store
                        .create_if_absent("cia/k", Bytes::from_static(b"second"))
                        .await
                        .unwrap()
                );
                assert_eq!(store.get("cia/k").await.unwrap(), b"first");
            }

            #[tokio::test]
            async fn a_missing_key_reads_not_found() {
                let (store, _guard) = $fixture;
                assert_eq!(store.get("missing").await.unwrap_err(), Error::NotFound);
                assert_eq!(store.head("missing").await.unwrap_err(), Error::NotFound);
                assert_eq!(
                    store.copy("missing", "cp/dst").await.unwrap_err(),
                    Error::NotFound
                );
            }

            #[tokio::test]
            async fn head_reports_object_size() {
                let (store, _guard) = $fixture;
                store
                    .put("hd/k", Bytes::from_static(b"abcdef"))
                    .await
                    .unwrap();
                assert_eq!(store.head("hd/k").await.unwrap().size, 6);
            }

            #[tokio::test]
            async fn delete_is_idempotent() {
                let (store, _guard) = $fixture;
                store.put("del/k", Bytes::from_static(b"v")).await.unwrap();
                store.delete("del/k").await.unwrap();
                assert_eq!(store.get("del/k").await.unwrap_err(), Error::NotFound);
                store.delete("del/k").await.unwrap();
            }

            #[tokio::test]
            async fn delete_prefix_is_directory_scoped_not_string_prefix() {
                let (store, _guard) = $fixture;
                store
                    .put("dps/v1/1", Bytes::from_static(b"x"))
                    .await
                    .unwrap();
                store
                    .put("dps/v1/c/2", Bytes::from_static(b"y"))
                    .await
                    .unwrap();
                store
                    .put("dps/v1-rc/3", Bytes::from_static(b"z"))
                    .await
                    .unwrap();

                store.delete_prefix("dps/v1").await.unwrap();

                assert_eq!(store.get("dps/v1/1").await.unwrap_err(), Error::NotFound);
                assert_eq!(store.get("dps/v1/c/2").await.unwrap_err(), Error::NotFound);
                assert_eq!(
                    store.get("dps/v1-rc/3").await.unwrap(),
                    b"z",
                    "sibling sharing a string prefix must survive"
                );
            }

            #[tokio::test]
            async fn delete_prefix_missing_prefix_is_success() {
                let (store, _guard) = $fixture;
                store.delete_prefix("never-existed/").await.unwrap();
            }

            #[tokio::test]
            async fn delete_prefix_empty_prefix_is_noop() {
                let (store, _guard) = $fixture;
                store.put("dpe/1", Bytes::from_static(b"x")).await.unwrap();
                store.put("dpf/1", Bytes::from_static(b"y")).await.unwrap();

                store.delete_prefix("").await.unwrap();

                assert_eq!(store.get("dpe/1").await.unwrap(), b"x");
                assert_eq!(store.get("dpf/1").await.unwrap(), b"y");
            }

            #[tokio::test]
            async fn get_stream_reports_total_size_not_remaining() {
                let (store, _guard) = $fixture;
                store
                    .put("st/k", Bytes::from_static(b"0123456789"))
                    .await
                    .unwrap();
                let (mut body, total) = store.get_stream("st/k", Some(3)).await.unwrap();
                assert_eq!(total, 10);
                let mut buf = Vec::new();
                body.read_to_end(&mut buf).await.unwrap();
                assert_eq!(buf, b"3456789");
            }

            #[tokio::test]
            async fn list_returns_sorted_prefix_relative_keys() {
                // `lst-outside/z` shares a string prefix with `lst/` and must
                // not appear in the listing.
                let (store, _guard) = $fixture;
                for k in ["lst/b", "lst/a", "lst/sub/c", "lst-outside/z"] {
                    store.put(k, Bytes::from_static(b"x")).await.unwrap();
                }
                let page = store.list("lst/", 10, None).await.unwrap();
                assert_eq!(
                    page.items,
                    vec!["a".to_string(), "b".to_string(), "sub/c".to_string()]
                );
                assert!(page.next_token.is_none());
            }

            #[tokio::test]
            async fn list_paginates_via_opaque_token() {
                let (store, _guard) = $fixture;
                for k in ["pg/a", "pg/b", "pg/c"] {
                    store.put(k, Bytes::from_static(b"x")).await.unwrap();
                }
                let page = store.list("pg/", 2, None).await.unwrap();
                assert_eq!(page.items, vec!["a".to_string(), "b".to_string()]);
                let page2 = store.list("pg/", 2, page.next_token).await.unwrap();
                assert_eq!(page2.items, vec!["c".to_string()]);
                assert!(page2.next_token.is_none());
            }

            #[tokio::test]
            async fn list_after_paginates_across_page_boundaries() {
                let (store, _guard) = $fixture;
                for k in ["lap/a", "lap/b", "lap/c", "lap/d"] {
                    store.put(k, Bytes::from_static(b"x")).await.unwrap();
                }
                let page = store
                    .list_after("lap/", 2, None, Some("a".to_string()))
                    .await
                    .unwrap();
                assert_eq!(page.items, vec!["b".to_string(), "c".to_string()]);
                // `token` wins over `start_after` on resumed pages.
                let page2 = store
                    .list_after("lap/", 2, page.next_token, Some("a".to_string()))
                    .await
                    .unwrap();
                assert_eq!(page2.items, vec!["d".to_string()]);
                assert!(page2.next_token.is_none());
            }

            #[tokio::test]
            async fn list_missing_prefix_returns_empty() {
                let (store, _guard) = $fixture;
                let page = store.list("void/", 10, None).await.unwrap();
                assert!(page.items.is_empty());
                assert!(page.next_token.is_none());
            }

            #[tokio::test]
            async fn list_children_separates_sub_prefixes_from_objects() {
                let (store, _guard) = $fixture;
                for k in ["lc/obj-a", "lc/sub/b", "lc/sub/c", "lc/obj-d"] {
                    store.put(k, Bytes::from_static(b"x")).await.unwrap();
                }
                let page = store.list_children("lc/", 100, None, None).await.unwrap();
                assert_eq!(page.sub_prefixes, vec!["sub".to_string()]);
                assert_eq!(page.objects, vec!["obj-a".to_string(), "obj-d".to_string()]);
                assert!(page.next_token.is_none());
            }

            #[tokio::test]
            async fn list_children_paginates_via_opaque_token() {
                let (store, _guard) = $fixture;
                for k in ["pc/a", "pc/b", "pc/c"] {
                    store.put(k, Bytes::from_static(b"x")).await.unwrap();
                }
                let page = store.list_children("pc/", 2, None, None).await.unwrap();
                assert_eq!(page.objects, vec!["a".to_string(), "b".to_string()]);
                let page2 = store
                    .list_children("pc/", 2, page.next_token, None)
                    .await
                    .unwrap();
                assert_eq!(page2.objects, vec!["c".to_string()]);
                assert!(page2.next_token.is_none());
            }

            #[tokio::test]
            async fn list_children_start_after_spans_directory_children() {
                // `start_after` names a directory child, and `v1.2`/`v1.5` sort
                // between `v1` and `v1/`: a raw-key bound re-emits `v1` forever
                // and skips the two siblings.
                let (store, _guard) = $fixture;
                for key in ["sa2/v1/leaf", "sa2/v1.2/leaf"] {
                    store.put(key, Bytes::from_static(b"x")).await.unwrap();
                }
                for key in ["sa2/v1.5", "sa2/v2"] {
                    store.put(key, Bytes::from_static(b"x")).await.unwrap();
                }

                let page = store
                    .list_children("sa2/", 10, None, Some("v1".to_string()))
                    .await
                    .unwrap();

                let mut children = page.sub_prefixes;
                children.extend(page.objects);
                children.sort();
                assert_eq!(children, vec!["v1.2", "v1.5", "v2"]);
            }

            #[tokio::test]
            async fn list_all_children_is_complete_across_prefix_families() {
                let (store, _guard) = $fixture;
                // Names where one is a prefix of another continuing with a
                // byte below '/': raw S3 key order and bare-name order
                // disagree for exactly these, so they pin the completeness of
                // any range-partitioned enumeration.
                let dirs = ["v", "v1", "v1-rc", "v1.2", "v10", "v2", "x"];
                for name in dirs {
                    store
                        .put(&format!("fam/{name}/leaf"), Bytes::from_static(b"x"))
                        .await
                        .unwrap();
                }
                store
                    .put("fam/manifest", Bytes::from_static(b"m"))
                    .await
                    .unwrap();

                let mut children = store.list_all_children("fam").await.unwrap();
                children.sub_prefixes.sort();
                assert_eq!(children.sub_prefixes, dirs);
                assert_eq!(children.objects, vec!["manifest".to_string()]);
            }

            #[tokio::test]
            async fn list_all_children_missing_prefix_returns_empty() {
                let (store, _guard) = $fixture;
                let children = store.list_all_children("does/not/exist").await.unwrap();
                assert_eq!(children, Children::default());
            }

            #[tokio::test]
            async fn copy_duplicates_object() {
                let (store, _guard) = $fixture;
                store
                    .put("cp/src", Bytes::from_static(b"payload"))
                    .await
                    .unwrap();
                assert_eq!(store.copy("cp/src", "cp/dst").await.unwrap(), 7);
                assert_eq!(store.get("cp/dst").await.unwrap(), b"payload");
                assert_eq!(store.get("cp/src").await.unwrap(), b"payload");
            }

            #[tokio::test]
            async fn move_object_relocates_and_removes_source() {
                let (store, _guard) = $fixture;
                store
                    .put("mv/src", Bytes::from_static(b"payload"))
                    .await
                    .unwrap();
                store.move_object("mv/src", "mv/dst").await.unwrap();
                assert_eq!(store.get("mv/dst").await.unwrap(), b"payload");
                assert_eq!(store.head("mv/src").await.unwrap_err(), Error::NotFound);
            }

            #[tokio::test]
            async fn upload_round_trip_appends_across_calls() {
                let (store, _guard) = $fixture;
                assert_eq!(
                    store
                        .write_upload("up/blob", frame(b"hello "), Some(6))
                        .await
                        .unwrap(),
                    6
                );
                assert_eq!(
                    store
                        .write_upload("up/blob", frame(b"world"), Some(5))
                        .await
                        .unwrap(),
                    11
                );
                store.complete_upload("up/blob").await.unwrap();
                assert_eq!(store.get("up/blob").await.unwrap(), b"hello world");
            }

            #[tokio::test]
            async fn upload_complete_with_no_writes_creates_empty_object() {
                let (store, _guard) = $fixture;
                store.complete_upload("up/empty").await.unwrap();
                assert_eq!(store.get("up/empty").await.unwrap(), b"");
            }

            #[tokio::test]
            async fn upload_complete_rerun_preserves_object() {
                let (store, _guard) = $fixture;
                store
                    .write_upload("up/rerun", frame(b"payload"), Some(7))
                    .await
                    .unwrap();
                store.complete_upload("up/rerun").await.unwrap();
                assert_eq!(store.get("up/rerun").await.unwrap(), b"payload");

                store.complete_upload("up/rerun").await.unwrap();
                assert_eq!(store.get("up/rerun").await.unwrap(), b"payload");
            }

            #[tokio::test]
            async fn upload_rejects_a_body_longer_than_declared() {
                let (store, _guard) = $fixture;
                let error = store
                    .write_upload("up/long", frame(b"hello world"), Some(5))
                    .await
                    .expect_err("a body longer than declared must be rejected");
                let message = error.to_string();
                assert!(
                    message.contains("body") && message.contains('5'),
                    "the error must name the declared length, got: {message}"
                );
            }

            #[tokio::test]
            async fn upload_abort_leaves_no_object() {
                let (store, _guard) = $fixture;
                store
                    .write_upload("up/abort", frame(b"partial"), Some(7))
                    .await
                    .unwrap();
                store.abort_upload("up/abort").await.unwrap();
                assert_eq!(store.get("up/abort").await.unwrap_err(), Error::NotFound);
            }

            #[tokio::test]
            async fn upload_chunked_writes_append_across_calls() {
                let (store, _guard) = $fixture;
                assert_eq!(
                    store
                        .write_upload("up/chunked", frame(b"hello "), None)
                        .await
                        .unwrap(),
                    6
                );
                assert_eq!(
                    store
                        .write_upload("up/chunked", frame(b"world"), None)
                        .await
                        .unwrap(),
                    11
                );
                store.complete_upload("up/chunked").await.unwrap();
                assert_eq!(store.get("up/chunked").await.unwrap(), b"hello world");
            }

            #[tokio::test]
            async fn upload_chunked_empty_write_returns_committed_size() {
                let (store, _guard) = $fixture;
                store
                    .write_upload("up/chunked-empty", frame(b"data"), None)
                    .await
                    .unwrap();
                assert_eq!(
                    store
                        .write_upload("up/chunked-empty", frame(b""), None)
                        .await
                        .unwrap(),
                    4
                );
                store.complete_upload("up/chunked-empty").await.unwrap();
                assert_eq!(store.get("up/chunked-empty").await.unwrap(), b"data");
            }

            #[tokio::test]
            async fn in_place_upload_of_no_byte_is_an_empty_object() {
                let (store, _guard) = $fixture;
                let mut upload = InPlaceUpload::new(&store);
                upload.append(frame(b""), Some(0)).await.unwrap();
                upload.append(frame(b""), None).await.unwrap();
                assert_eq!(upload.progress, UploadProgress::default());

                upload.finish().await.unwrap();
                upload.finish().await.unwrap();
                assert_eq!(upload.object().await, b"");
                assert_eq!(
                    upload.append(frame(b"late"), Some(4)).await,
                    Err(Error::UploadConflict)
                );
                assert_eq!(upload.object().await, b"");
            }

            #[tokio::test]
            async fn in_place_upload_holds_every_chunk() {
                for chunks in [
                    &[(&b"only"[..], Some(4))][..],
                    &[(b"only", None)],
                    &[(b"known ", Some(6)), (b"length", Some(6))],
                    &[(b"no ", None), (b"declared ", None), (b"length", None)],
                    &[(b"mixed ", None), (b"", None), (b"up", Some(2))],
                ] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    let mut expected = Vec::new();
                    for (chunk, len) in chunks {
                        upload.append(frame(chunk), *len).await.unwrap();
                        expected.extend_from_slice(chunk);
                        assert_eq!(upload.progress.size, expected.len() as u64);
                    }
                    upload.finish().await.unwrap();
                    assert_eq!(upload.object().await, expected);
                    // The caller retries a finish whose answer it lost.
                    upload.finish().await.unwrap();
                    assert_eq!(upload.object().await, expected);
                }
            }

            /// A failed append leaves no trace, though what it wrote was longer
            /// than what the retry writes.
            #[tokio::test]
            async fn in_place_append_is_retried_after_a_failure() {
                for start in [&b""[..], b"start "] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    upload
                        .append(frame(start), Some(start.len() as u64))
                        .await
                        .unwrap();

                    let before = upload.progress.clone();
                    for (body, len) in [
                        (interrupted(b"lost bytes"), None),
                        (interrupted(b"lost bytes"), Some(20)),
                        (frame(b"longer than declared"), Some(4)),
                        (frame(b"shorter"), Some(20)),
                    ] {
                        let error = upload.append(body, len).await.unwrap_err();
                        assert!(matches!(error, Error::Backend(_)), "{error}");
                        assert_eq!(upload.progress, before);
                    }
                    let mut left = store.list("up/scratch", 10, None).await.unwrap().items;
                    left.retain(|name| name.starts_with("tail."));
                    assert_eq!(left, Vec::from_iter(before.tail));

                    upload.append(frame(b"kept"), Some(4)).await.unwrap();
                    upload.finish().await.unwrap();
                    assert_eq!(upload.object().await, [start, b"kept"].concat());
                }
            }

            #[tokio::test]
            async fn in_place_appends_at_one_offset_have_one_winner() {
                for start in [&b""[..], b"start "] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    upload.append(frame(start), None).await.unwrap();

                    let mut other = upload.clone();
                    let (first, second) = join!(
                        upload.append(frame(b"first"), Some(5)),
                        other.append(frame(b"the second"), None)
                    );
                    let (winner, body) = match (first, second) {
                        (Ok(()), Err(Error::UploadConflict)) => (upload, &b"first"[..]),
                        (Err(Error::UploadConflict), Ok(())) => (other, &b"the second"[..]),
                        both => panic!("one append must win and the other conflict: {both:?}"),
                    };

                    winner.finish().await.unwrap();
                    assert_eq!(winner.object().await, [start, body].concat());
                }
            }

            /// Else the object would hold a hole, or start with the wrong bytes.
            #[tokio::test]
            async fn in_place_append_refuses_to_build_on_missing_bytes() {
                let (store, _guard) = $fixture;
                let mut upload = InPlaceUpload::new(&store);
                upload.append(frame(b"gone"), Some(4)).await.unwrap();
                let held = pending_key(InPlaceUpload::TARGET, &upload.progress);
                store.delete(&held).await.unwrap();

                upload.append(frame(b"more"), Some(4)).await.unwrap_err();
                assert_eq!(upload.progress.size, 4);
            }

            /// A client that lost the answer retries, by when the object may have
            /// been deleted: `Ok` would have the caller refer to missing bytes.
            #[tokio::test]
            async fn in_place_finish_run_again_never_answers_for_a_deleted_object() {
                for chunks in [&[][..], &[&b"short"[..]], &[b"two ", b"chunks"]] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    for chunk in chunks {
                        upload.append(frame(chunk), None).await.unwrap();
                    }
                    upload.finish().await.unwrap();
                    store.delete("up/data").await.unwrap();

                    match upload.finish().await {
                        Ok(()) => assert_eq!(upload.object().await, chunks.concat()),
                        Err(_) => assert!(!store.exists("up/data").await.unwrap()),
                    }
                }
            }

            #[tokio::test]
            async fn in_place_finish_runs_twice_at_once() {
                for chunks in [&[][..], &[&b"short"[..]], &[b"two ", b"chunks"]] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    for chunk in chunks {
                        upload.append(frame(chunk), None).await.unwrap();
                    }
                    let finished = join_all((0..5).map(|_| upload.finish())).await;
                    assert_eq!(finished, vec![Ok(()); 5]);
                    assert_eq!(upload.object().await, chunks.concat());

                    // As for the run that closed the upload, but was overtaken
                    // by all the others.
                    let claim = format!("up/scratch/chunk.{}", upload.progress.claims);
                    store.delete(&claim).await.unwrap();
                    assert_eq!(upload.finish().await, Ok(()));
                    assert_eq!(upload.object().await, chunks.concat());
                }
            }

            /// Else a client could grow a blob others already read.
            #[tokio::test]
            async fn in_place_upload_takes_nothing_once_finished() {
                let (store, _guard) = $fixture;
                let mut upload = InPlaceUpload::new(&store);
                upload.append(frame(b"done"), Some(4)).await.unwrap();
                upload.finish().await.unwrap();

                assert_eq!(
                    upload.append(frame(b" and more"), Some(9)).await,
                    Err(Error::UploadConflict)
                );
                assert_eq!(upload.object().await, b"done");
            }

            #[tokio::test]
            async fn in_place_finish_refuses_a_progress_an_append_moved_past() {
                for start in [&b""[..], b"start "] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    upload.append(frame(start), None).await.unwrap();
                    let stale = upload.clone();
                    upload.append(frame(b"more"), Some(4)).await.unwrap();

                    assert_eq!(stale.finish().await, Err(Error::UploadConflict));
                    upload.finish().await.unwrap();
                    assert_eq!(upload.object().await, [start, b"more"].concat());
                }
            }

            /// Whichever closes the upload first, the other changes nothing: a
            /// finish that answered `Ok` for an object a cancel deletes would
            /// have the caller refer to missing bytes.
            #[tokio::test]
            async fn in_place_cancel_and_finish_have_one_winner() {
                for chunks in [&[][..], &[&b"short"[..]], &[b"two ", b"chunks"]] {
                    for cancelled_first in [None, Some(false), Some(true)] {
                        let (store, _guard) = $fixture;
                        let mut upload = InPlaceUpload::new(&store);
                        for chunk in chunks {
                            upload.append(frame(chunk), None).await.unwrap();
                        }
                        let (finished, cancelled) = match cancelled_first {
                            None => join!(upload.finish(), upload.cancel()),
                            Some(false) => (upload.finish().await, upload.cancel().await),
                            Some(true) => {
                                let cancelled = upload.cancel().await;
                                (upload.finish().await, cancelled)
                            }
                        };
                        // Each knows its own claim when it runs again.
                        match (finished, cancelled) {
                            (Ok(()), Err(Error::UploadConflict)) => {
                                assert_ne!(cancelled_first, Some(true));
                                assert_eq!(upload.object().await, chunks.concat());
                                upload.finish().await.unwrap();
                                assert_eq!(upload.object().await, chunks.concat());
                            }
                            (Err(Error::UploadConflict), Ok(())) => {
                                assert_ne!(cancelled_first, Some(false));
                                upload.cancel().await.unwrap();
                                assert_eq!(upload.finish().await, Err(Error::UploadConflict));
                            }
                            both => panic!("one must win and the other conflict: {both:?}"),
                        }
                    }
                }
            }

            /// A cancel read the progress before the append it meets was done.
            #[tokio::test]
            async fn in_place_cancel_spares_an_upload_that_went_on() {
                for start in [&b""[..], b"start "] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    upload.append(frame(start), None).await.unwrap();
                    let stale = upload.clone();
                    upload.append(frame(b"more"), Some(4)).await.unwrap();
                    assert_eq!(stale.cancel().await, Err(Error::UploadConflict));
                    upload.finish().await.unwrap();
                    assert_eq!(upload.object().await, [start, b"more"].concat());
                }
            }

            #[tokio::test]
            async fn in_place_cancel_takes_no_more_and_leaves_only_scratch() {
                for start in [&b""[..], b"start "] {
                    let (store, _guard) = $fixture;
                    let mut upload = InPlaceUpload::new(&store);
                    upload.append(frame(start), None).await.unwrap();
                    upload.cancel().await.unwrap();

                    let late = upload.append(frame(b"late"), Some(4)).await;
                    assert_eq!(late, Err(Error::UploadConflict));
                    if !start.is_empty() {
                        let held = pending_key(InPlaceUpload::TARGET, &upload.progress);
                        assert!(!store.exists(&held).await.unwrap());
                    }
                    upload.discard().await.unwrap();
                    let left = store.list("", 10, None).await.unwrap().items;
                    assert_eq!(left, Vec::<String>::new());
                }
            }

            #[tokio::test]
            async fn in_place_discard_leaves_nothing() {
                let (store, _guard) = $fixture;
                store
                    .put("up-other/data", Bytes::from_static(b"x"))
                    .await
                    .unwrap();
                let mut upload = InPlaceUpload::new(&store);
                upload.discard().await.unwrap();
                upload.append(frame(b"some "), Some(5)).await.unwrap();
                upload.append(frame(b"bytes"), None).await.unwrap();

                upload.discard().await.unwrap();
                upload.discard().await.unwrap();

                let left = store.list("", 10, None).await.unwrap().items;
                assert_eq!(left, ["up-other/data"]);
            }

            #[tokio::test]
            async fn in_place_closing_can_be_told_without_the_progress() {
                for chunks in [&[][..], &[&b"short"[..]], &[b"two ", b"chunks"]] {
                    for finishes in [false, true] {
                        let (store, _guard) = $fixture;
                        let mut upload = InPlaceUpload::new(&store);
                        for chunk in chunks {
                            upload.append(frame(chunk), None).await.unwrap();
                            assert_eq!(upload.is_closed_by_it().await, None);
                        }
                        if finishes {
                            upload.finish().await.unwrap();
                        } else {
                            upload.cancel().await.unwrap();
                        }
                        assert_eq!(upload.is_closed_by_it().await, finishes.then_some(true));
                    }
                }
            }

            /// Whoever refers to the object does it by the name it was finished
            /// as, and whoever deletes it looks for references by that alone.
            #[tokio::test]
            async fn in_place_upload_is_finished_as_one_thing_only() {
                for chunks in [&[][..], &[&b"short"[..]], &[b"two ", b"chunks"]] {
                    for at_once in [false, true] {
                        let (store, _guard) = $fixture;
                        let mut upload = InPlaceUpload::new(&store);
                        for chunk in chunks {
                            upload.append(frame(chunk), None).await.unwrap();
                        }
                        let mut other = upload.clone();
                        other.name = "another blob";
                        let ends = if at_once {
                            join!(upload.finish(), other.finish())
                        } else {
                            (upload.finish().await, other.finish().await)
                        };
                        let (winner, loser) = match ends {
                            (Ok(()), Err(Error::UploadConflict)) => (upload, other),
                            (Err(Error::UploadConflict), Ok(())) if at_once => (other, upload),
                            ends => panic!("one must win and the other conflict: {ends:?}"),
                        };
                        winner.finish().await.unwrap();
                        assert_eq!(loser.finish().await, Err(Error::UploadConflict));
                        assert_eq!(winner.is_closed_by_it().await, Some(true));
                        assert_eq!(winner.object().await, chunks.concat());
                    }
                }
            }
        }
    };
}

pub(crate) use object_store_conformance;
