//! What a client gets that goes on with an upload after one of its requests was
//! cut off, by the death of its server or on the way there.

use std::io::{Cursor, Error as IoError};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::{TryStreamExt, stream};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, duplex};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};
use tokio::{join, select};
use tokio_util::io::StreamReader;

use angos_oci::request::{CompleteUploadRequest, DeleteUploadRequest, PatchUploadRequest};
use angos_oci::{Digest, Namespace, UploadSessionId};
use angos_oci_service::{BlobWritten, UploadSession};
use angos_storage::test_util::{HookedStore, StoreHook, StoreOp, frame};
use angos_storage::{Error as StorageError, ObjectStore};

use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{BlobId, NamespaceExt};
use crate::registry::test_utils::{
    BlobLayout, RegistryTestCase, create_test_registry, for_each_backend, for_each_backend_in,
    received, start_upload, stored,
};
use crate::registry::{Error, Registry};

/// More than one part of the S3 test case.
const LONG: usize = 6 * 1024 * 1024;

struct Upload<'a> {
    registry: &'a Registry,
    namespace: Namespace,
    id: UploadSessionId,
}

impl<'a> Upload<'a> {
    async fn start(registry: &'a Registry) -> Self {
        let namespace = Namespace::try_new("test-repo/interrupted").unwrap();
        let id = start_upload(registry, &namespace).await;
        Self {
            registry,
            namespace,
            id,
        }
    }

    /// The same upload as another server sees it.
    fn on<'b>(&self, registry: &'b Registry) -> Upload<'b> {
        Upload {
            registry,
            namespace: self.namespace.clone(),
            id: self.id.clone(),
        }
    }

    async fn patch(
        &self,
        body: impl AsyncRead + Unpin + Send + Sync + 'static,
        len: usize,
    ) -> Result<UploadSession, Error> {
        let request = PatchUploadRequest {
            namespace: self.namespace.clone(),
            session_id: self.id.clone(),
            content_range: None,
            content_length: Some(len as u64),
        };
        self.registry.handle_patch_upload(request, body).await
    }

    async fn close(
        &self,
        body: impl AsyncRead + Unpin + Send + Sync + 'static,
        len: usize,
        digest: &Digest,
    ) -> Result<BlobWritten, Error> {
        let request = CompleteUploadRequest {
            namespace: self.namespace.clone(),
            session_id: self.id.clone(),
            digest: digest.clone(),
            content_range: None,
            content_length: Some(len as u64),
        };
        self.registry
            .handle_complete_upload(None, request, body)
            .await
    }

    async fn received(&self) -> u64 {
        received(self.registry, &self.namespace, &self.id)
            .await
            .unwrap()
    }

    async fn stored(&self, digest: &Digest) -> Result<Vec<u8>, Error> {
        stored(self.registry, &self.namespace, digest).await
    }
}

/// Tells when a server is about to store a session, and has it wait.
#[derive(Clone, Default)]
struct WaitsWithItsSession {
    waits: Arc<Notify>,
    goes_on: Arc<Notify>,
}

impl WaitsWithItsSession {
    /// Another server on the storage of `test_case`.
    fn server(&self, test_case: &dyn RegistryTestCase) -> Arc<Registry> {
        let store = test_case.blob_store().object_store().clone();
        let store = Arc::new(HookedStore::new(store, self.clone()));
        let store = Arc::new(BlobStore::new(store, None));
        create_test_registry(store, test_case.metadata_store())
    }
}

#[async_trait]
impl StoreHook for WaitsWithItsSession {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        let is_session = |key: &str| key.ends_with("/session.json") || key.ends_with("/session");
        if op.writes() && op.target().is_some_and(is_session) {
            self.waits.notify_one();
            self.goes_on.notified().await;
        }
        Ok(())
    }
}

/// What a server is at when it dies.
#[derive(Clone, Copy, Debug)]
enum Dies {
    ReadingAChunk,
    StoringItsSession,
    ReadingTheEnd,
}

/// The request that dies does not get to clean up anything.
async fn goes_on(test_case: &dyn RegistryTestCase, before: &[u8], dies: Dies) {
    let context = format!("after {} bytes, {dies:?}", before.len());
    let upload = Upload::start(test_case.registry()).await;
    if !before.is_empty() {
        let body = Cursor::new(before.to_vec());
        upload.patch(body, before.len()).await.unwrap();
    }

    let lost = vec![b'x'; LONG];
    let digest = Digest::sha256_of_bytes([before, &lost].concat());
    let hook = WaitsWithItsSession::default();
    let server = hook.server(test_case);
    let dying = upload.on(&server);
    let (open, never) = duplex(1);
    let (_open, len) = match dies {
        Dies::ReadingAChunk | Dies::ReadingTheEnd => (Some(open), lost.len() + 1),
        Dies::StoringItsSession => (None, lost.len()),
    };
    let body = Cursor::new(lost).chain(never);
    let request = async {
        match dies {
            Dies::ReadingTheEnd => dying.close(body, len, &digest).await.map(|_| ()),
            _ => dying.patch(body, len).await.map(|_| ()),
        }
    };
    let death = async {
        match dies {
            Dies::StoringItsSession => hook.waits.notified().await,
            _ => sleep(Duration::from_secs(5)).await,
        }
    };
    select! {
        ended = request => panic!("{context}: {ended:?}"),
        () = death => {}
    }

    assert_eq!(upload.received().await, before.len() as u64, "{context}");
    let end = b" and the end";
    let expected = if let Dies::ReadingTheEnd = dies {
        [before, end].concat()
    } else {
        // The client may have sent it again before it got an answer.
        let patches = [&b"once"[..], b"and again"]
            .map(async |body| (upload.patch(Cursor::new(body), body.len()).await, body));
        let mut taken = Vec::new();
        for (answer, body) in join_all(patches).await {
            match answer {
                Ok(_) => taken.push(body),
                Err(Error::RangeNotSatisfiable) => {}
                Err(e) => panic!("{context}: {e}"),
            }
        }
        assert_eq!(taken.len(), 1, "{context}");
        [before, taken[0], end].concat()
    };
    let digest = Digest::sha256_of_bytes(&expected);
    let closed = upload.close(Cursor::new(end), end.len(), &digest).await;
    closed.unwrap_or_else(|e| panic!("{context}: {e}"));
    let stored = upload.stored(&digest).await.unwrap();
    assert!(stored == expected, "{context}: wrong bytes");
}

/// However long the client or the storage takes, nobody takes a request for dead.
async fn a_slow_request_is_not_dead(test_case: &dyn RegistryTestCase) {
    let upload = Upload::start(test_case.registry()).await;
    let hook = WaitsWithItsSession::default();
    let server = hook.server(test_case);
    let slow = vec![b'x'; LONG + 1];
    let (mut sender, body) = duplex(1024);
    let other = async || {
        let answer = upload.patch(Cursor::new(b"other"), 5).await;
        assert!(
            matches!(answer, Err(Error::RangeNotSatisfiable)),
            "{answer:?}"
        );
    };
    let others = async {
        sender.write_all(&slow[1..]).await.unwrap();
        other().await;
        sender.write_all(&slow[..1]).await.unwrap();
        hook.waits.notified().await;
        other().await;
        hook.goes_on.notify_one();
    };
    let at_work = upload.on(&server);
    let (appended, ()) = join!(at_work.patch(body, slow.len()), others);
    appended.unwrap();
    let digest = Digest::sha256_of_bytes(&slow);
    let closed = upload.close(Cursor::new(b""), 0, &digest).await;
    closed.unwrap();
    let stored = upload.stored(&digest).await.unwrap();
    assert!(stored == slow, "wrong bytes");
}

/// The session of an upload goes first when it ends, and its claims later.
async fn nobody_takes_over_without_a_session(test_case: &dyn RegistryTestCase) {
    let upload = Upload::start(test_case.registry()).await;
    let (_open, never) = duplex(1);
    let body = Cursor::new(vec![b'x'; LONG]).chain(never);
    let died = timeout(Duration::from_secs(5), upload.patch(body, LONG + 1)).await;
    assert!(died.is_err(), "{died:?}");

    let session = match BlobId::try_from(&upload.id) {
        Ok(id) => id.session_path(),
        Err(()) => upload.namespace.upload_session_path(&upload.id),
    };
    let end = async {
        sleep(Duration::from_secs(3)).await;
        let store = test_case.blob_store().object_store().clone();
        store.delete(&session).await.unwrap();
    };
    let (answer, ()) = join!(upload.patch(Cursor::new(b"late"), 4), end);
    assert!(
        matches!(answer, Err(Error::RangeNotSatisfiable)),
        "{answer:?}"
    );
}

async fn an_upload_outlives_its_server(layout: BlobLayout) {
    for_each_backend_in(&[layout], async |test_case| {
        // Shorter than a part, no chunk may follow it on S3.
        let before = vec![b'b'; LONG];
        let mut uploads = Vec::new();
        for before in [&b""[..], &before] {
            for dies in [
                Dies::ReadingAChunk,
                Dies::StoringItsSession,
                Dies::ReadingTheEnd,
            ] {
                uploads.push(goes_on(test_case, before, dies));
            }
        }
        join!(
            join_all(uploads),
            a_slow_request_is_not_dead(test_case),
            nobody_takes_over_without_a_session(test_case)
        );
    })
    .await;
}

/// A connection that breaks costs the client no more than the bytes it carried.
#[tokio::test]
async fn a_chunk_that_was_cut_off_is_sent_again_at_once() {
    for_each_backend(async |test_case| {
        for before in [vec![], vec![b'b'; LONG]] {
            let upload = Upload::start(test_case.registry()).await;
            if !before.is_empty() {
                let body = Cursor::new(before.clone());
                upload.patch(body, before.len()).await.unwrap();
            }
            for lost in [10, LONG] {
                let broken = IoError::other("connection reset");
                let body = stream::iter([Ok(Bytes::from(vec![b'x'; lost])), Err(broken)]);
                let len = lost + 1;
                upload
                    .patch(StreamReader::new(body), len)
                    .await
                    .unwrap_err();
            }

            let asked = Instant::now();
            let end = b"and the end";
            let digest = Digest::sha256_of_bytes([&before[..], end].concat());
            let closed = upload.close(Cursor::new(end), end.len(), &digest).await;
            closed.unwrap();
            let waited = asked.elapsed();
            assert!(waited < Duration::from_secs(10), "{waited:?}");
            let stored = upload.stored(&digest).await.unwrap();
            assert!(stored == [&before[..], end].concat(), "wrong bytes");
        }
    })
    .await;
}

/// The staged bytes of an upload of the former layout, which all its requests
/// write to.
struct Staged<'a> {
    upload: Upload<'a>,
    store: Arc<dyn ObjectStore>,
    container: String,
}

impl<'a> Staged<'a> {
    /// With `content`, and a request behind it that wrote nothing before it gave
    /// up.
    async fn new(test_case: &'a dyn RegistryTestCase, content: &[u8]) -> Self {
        let upload = Upload::start(test_case.registry()).await;
        let store = test_case.blob_store().object_store().clone();
        let container = upload.namespace.upload_container_path(&upload.id);
        if !content.is_empty() {
            let body = Cursor::new(content.to_vec());
            upload.patch(body, content.len()).await.unwrap();
        }
        let given_back = Bytes::from_static(b"released");
        let claim = format!("{container}/chunk/{}", content.len());
        store.put(&claim, given_back).await.unwrap();
        Self {
            upload,
            store,
            container,
        }
    }

    async fn names(&self) -> Vec<String> {
        self.store
            .list_in_order(&self.container)
            .try_collect()
            .await
            .unwrap()
    }
}

/// In the former layout a request that is dead only to others writes to the same
/// bytes as the one that took its place.
#[tokio::test]
async fn bytes_another_request_overwrote_are_no_blob() {
    for_each_backend_in(&[BlobLayout::Former], async |test_case| {
        let staged = Staged::new(test_case, b"").await;
        let upload = &staged.upload;
        upload.patch(Cursor::new(b"right"), 5).await.unwrap();

        let names = staged.names().await;
        let bytes = names
            .iter()
            .find(|name| *name == "data" || name.starts_with("staged/"));
        let bytes = format!("{}/{}", staged.container, bytes.unwrap());
        assert_eq!(staged.store.get(&bytes).await.unwrap(), b"right");
        let wrong = Bytes::from_static(b"wrong");
        staged.store.put(&bytes, wrong).await.unwrap();

        let digest = Digest::sha256_of_bytes(b"right");
        let closed = upload.close(Cursor::new(b""), 0, &digest).await;
        assert!(matches!(closed, Err(Error::DigestInvalid)), "{closed:?}");
        let stored = upload.stored(&digest).await;
        assert!(matches!(stored, Err(Error::BlobUnknown)), "{stored:?}");
    })
    .await;
}

/// The next server dies too, while it writes the bytes of the session anew: the
/// client learns that it has to start again.
#[tokio::test]
async fn an_upload_that_lost_its_bytes_ends() {
    for_each_backend_in(&[BlobLayout::Former], async |test_case| {
        let staged = Staged::new(test_case, &vec![b'b'; LONG]).await;
        let (upload, store) = (&staged.upload, &staged.store);
        let key = upload.namespace.upload_path(&upload.id);
        store.complete_upload(&key).await.unwrap();
        store.abort_upload(&key).await.unwrap();
        store
            .write_upload(&key, frame(b"some"), Some(4))
            .await
            .unwrap();

        let answer = upload.patch(Cursor::new(b"more"), 4).await;
        assert!(matches!(answer, Err(Error::DigestInvalid)), "{answer:?}");
        assert_eq!(staged.names().await, Vec::<String>::new());
    })
    .await;
}

/// Writing the bytes of a session anew takes long, and may not come to its end.
#[tokio::test]
async fn bytes_that_are_right_are_not_written_again() {
    for_each_backend_in(&[BlobLayout::Former], async |test_case| {
        let before = vec![b'b'; LONG];
        let staged = Staged::new(test_case, &before).await;
        let store = HookedStore::new(Arc::clone(&staged.store), KeepsWhatIsStaged);
        let store = Arc::new(BlobStore::new(Arc::new(store), None));
        let server = create_test_registry(store, test_case.metadata_store());
        let upload = staged.upload.on(&server);
        let patched = upload.patch(Cursor::new(b"end"), 3).await.unwrap();
        assert_eq!(patched.received, LONG as u64 + 3);
    })
    .await;
}

struct KeepsWhatIsStaged;

#[async_trait]
impl StoreHook for KeepsWhatIsStaged {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
        match op {
            StoreOp::AbortUpload { .. } => Err(StorageError::Backend("kept".to_string())),
            _ => Ok(()),
        }
    }
}

/// A request that waits for a dead one must not bring it back.
#[tokio::test]
async fn an_upload_that_is_cancelled_meanwhile_stays_so() {
    for_each_backend_in(&[BlobLayout::Former], async |test_case| {
        let staged = Staged::new(test_case, b"").await;
        let dead = format!("{}/chunk/0", staged.container);
        staged.store.put(&dead, Bytes::new()).await.unwrap();
        let upload = &staged.upload;
        let cancel = async {
            sleep(Duration::from_secs(3)).await;
            let request = DeleteUploadRequest {
                namespace: upload.namespace.clone(),
                session_id: upload.id.clone(),
            };
            upload.registry.handle_cancel_upload(request).await.unwrap();
        };
        let (answer, ()) = join!(upload.patch(Cursor::new(b"late"), 4), cancel);
        assert!(
            matches!(answer, Err(Error::RangeNotSatisfiable)),
            "{answer:?}"
        );
        assert_eq!(staged.names().await, Vec::<String>::new());
    })
    .await;
}

#[tokio::test]
async fn an_upload_outlives_its_server_in_the_former_layout() {
    an_upload_outlives_its_server(BlobLayout::Former).await;
}

#[tokio::test]
async fn an_upload_outlives_its_server_in_place() {
    an_upload_outlives_its_server(BlobLayout::InPlace).await;
}
