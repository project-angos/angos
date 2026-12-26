//! Orphan multipart-upload detection and cleanup: the registry-domain policy
//! layered on the storage backend's raw multipart primitives. It walks
//! in-flight uploads, applies an age threshold, and spares any upload that
//! still has a live session marker.

use chrono::{Duration, Utc};
use futures_util::stream::{self, StreamExt};
use tracing::warn;

use angos_oci::{Namespace, UploadSessionId};

use crate::registry::Error;
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{BlobId, DATA_ROOT, NamespaceExt, REPOS_ROOT, parse_data_key};

/// Fan-out for the per-upload session-marker probes.
const ORPHAN_PROBE_CONCURRENCY: usize = 16;

/// A multipart upload with no live session, eligible to be aborted.
#[derive(Debug)]
pub struct OrphanMultipartUpload {
    pub key: String,
    pub upload_id: String,
}

/// Inverse of [`NamespaceExt::upload_path`], parsing an upload's `data` key
/// into `(namespace, uuid)`.
fn parse_upload_key(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix(REPOS_ROOT)?.strip_prefix('/')?;
    rest.strip_suffix("/data")?.rsplit_once("/_uploads/")
}

/// The session of the upload writing to `key`, in either blob layout. `None`
/// for a key no session writes to: angos never opened it, so it is not ours to
/// abort.
fn session_path(key: &str) -> Option<String> {
    if let Some(data) = key.strip_prefix(DATA_ROOT) {
        return parse_data_key(data.strip_prefix('/')?).map(BlobId::session_path);
    }
    let (namespace, session_id) = parse_upload_key(key)?;
    let session_id: UploadSessionId = session_id.parse().ok()?;
    let namespace = Namespace::try_new(namespace).ok()?;
    Some(namespace.upload_session_path(&session_id))
}

/// Orphan multipart-upload cleanup. Discovery and abort are split so a dry-run
/// caller (`prune -d`) can list without mutating state.
impl BlobStore {
    /// Lists multipart uploads past `timeout` with no live session marker,
    /// mutating nothing.
    pub async fn list_orphan_multipart_uploads(
        &self,
        timeout: Duration,
    ) -> Result<Vec<OrphanMultipartUpload>, Error> {
        let mut orphans = Vec::new();
        let now = Utc::now();
        let mut key_marker: Option<String> = None;
        let mut upload_id_marker: Option<String> = None;

        // The dual key/upload-id markers keep this loop bespoke.
        loop {
            let page = self
                .object
                .list_multipart_uploads(key_marker.as_deref(), upload_id_marker.as_deref())
                .await?;

            let candidates = page.uploads.into_iter().filter_map(|upload| {
                // A negative age (clock skew) never orphans.
                if now.signed_duration_since(upload.initiated_at) < timeout {
                    return None;
                }
                let session_path = session_path(&upload.key)?;
                Some((upload, session_path))
            });
            let page_orphans = stream::iter(candidates)
                .map(|(upload, session_path)| async move {
                    // Only the proven absence of the record condemns an upload:
                    // aborting on a transient probe failure would destroy a
                    // progressing upload's parts.
                    match self.object.exists(&session_path).await {
                        Ok(true) => None,
                        Ok(false) => Some(OrphanMultipartUpload {
                            key: upload.key,
                            upload_id: upload.upload_id,
                        }),
                        Err(e) => {
                            warn!(
                                "Leaving multipart upload at {} for a later pass: its liveness \
                                 probe failed: {e}",
                                upload.key
                            );
                            None
                        }
                    }
                })
                .buffer_unordered(ORPHAN_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            orphans.extend(page_orphans.into_iter().flatten());

            if page.next_key_marker.is_none() {
                break;
            }
            key_marker = page.next_key_marker;
            upload_id_marker = page.next_upload_id_marker;
        }

        Ok(orphans)
    }

    /// Aborts one orphan returned by
    /// [`Self::list_orphan_multipart_uploads`].
    pub async fn abort_orphan_multipart_upload(
        &self,
        upload: &OrphanMultipartUpload,
    ) -> Result<(), Error> {
        // `abort_upload` is keyed: it aborts every in-flight multipart at the
        // key and removes any staged remainder.
        self.object
            .abort_upload(&upload.key)
            .await
            .map_err(Error::from)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;

    use angos_storage::{
        BoxedReader, ByteStream, ChildrenPage, Claim, Error as StorageError, IsCurrent,
        MultipartUploadPage, ObjectMeta, ObjectStore, Page, PendingMultipartUpload, UploadProgress,
        UploadTarget,
    };

    use angos_oci::Digest;

    use super::*;
    use crate::registry::keys::{Placement, UniqueId};

    #[test]
    fn an_upload_key_parses_to_its_namespace_and_session() {
        for (key, parsed) in [
            (
                "v2/repositories/my-repo/_uploads/abc-123-def/data",
                Some(("my-repo", "abc-123-def")),
            ),
            (
                "v2/repositories/org/project/image/_uploads/uuid-here/data",
                Some(("org/project/image", "uuid-here")),
            ),
            ("invalid/prefix/_uploads/uuid/data", None),
            ("v2/repositories/repo/_uploads/uuid/staged", None),
            ("v2/repositories/repo/blobs/sha256/abc/data", None),
        ] {
            assert_eq!(parse_upload_key(key), parsed, "key {key:?}");
        }
    }

    #[test]
    fn the_sweep_knows_the_session_behind_the_uploads_of_both_layouts() {
        let id = UniqueId::generate();
        let data = Placement::Id(id.into()).path(&Digest::sha256_of_bytes(b"blob"));
        assert_eq!(session_path(&data), Some(format!("v2/up/{id}/session")));
        assert_eq!(session_path("v2/data/xy/other"), None);
        assert_eq!(session_path("v2/database"), None);

        let session = UploadSessionId::generate();
        let namespace = Namespace::try_new("org/repo").unwrap();
        assert_eq!(
            session_path(&namespace.upload_path(&session)),
            Some(namespace.upload_session_path(&session))
        );
        assert_eq!(session_path("v2/repositories/repo/_uploads/x y/data"), None);
    }

    /// Reports one long-abandoned multipart upload and answers every `head`
    /// with `head_error`.
    #[derive(Debug)]
    struct OneStaleUpload {
        key: String,
        head_error: StorageError,
    }

    #[async_trait]
    impl ObjectStore for OneStaleUpload {
        async fn list_multipart_uploads(
            &self,
            _key_marker: Option<&str>,
            _upload_id_marker: Option<&str>,
        ) -> Result<MultipartUploadPage, StorageError> {
            Ok(MultipartUploadPage {
                uploads: vec![PendingMultipartUpload {
                    key: self.key.clone(),
                    upload_id: "upload-1".to_string(),
                    initiated_at: Utc::now() - Duration::days(1),
                }],
                next_key_marker: None,
                next_upload_id_marker: None,
            })
        }

        async fn head(&self, _key: &str) -> Result<ObjectMeta, StorageError> {
            Err(self.head_error.clone())
        }

        async fn get(&self, _key: &str) -> Result<Vec<u8>, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn get_stream(
            &self,
            _key: &str,
            _offset: Option<u64>,
        ) -> Result<(BoxedReader, u64), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn put(&self, _key: &str, _data: Bytes) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn delete(&self, _key: &str) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn delete_prefix(&self, _prefix: &str) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn list(
            &self,
            _prefix: &str,
            _n: u16,
            _token: Option<String>,
        ) -> Result<Page<String>, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn create_if_absent(&self, _key: &str, _data: Bytes) -> Result<bool, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn list_after(
            &self,
            _prefix: &str,
            _n: u16,
            _token: Option<String>,
            _start_after: Option<String>,
        ) -> Result<Page<String>, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn list_children(
            &self,
            _prefix: &str,
            _n: u16,
            _token: Option<String>,
            _start_after: Option<String>,
        ) -> Result<ChildrenPage, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn copy(&self, _source: &str, _destination: &str) -> Result<u64, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn write_upload(
            &self,
            _key: &str,
            _body: ByteStream,
            _len: Option<u64>,
        ) -> Result<u64, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn complete_upload(&self, _key: &str) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn abort_upload(&self, _key: &str) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn append_upload(
            &self,
            _target: UploadTarget<'_>,
            _progress: &UploadProgress,
            _body: ByteStream,
            _len: Option<u64>,
            _current: &IsCurrent<'_>,
        ) -> Result<Option<(UploadProgress, Claim)>, StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn finish_upload(
            &self,
            _target: UploadTarget<'_>,
            _progress: &UploadProgress,
            _current: &IsCurrent<'_>,
        ) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
        async fn discard_upload(&self, _target: UploadTarget<'_>) -> Result<(), StorageError> {
            unimplemented!("not reached by orphan listing")
        }
    }

    /// Only a proven-absent marker orphans a stale upload: the abort destroys
    /// every committed part, so a probe that merely failed must not condemn it.
    #[tokio::test]
    async fn only_an_absent_marker_orphans_a_stale_upload() {
        for (head_error, orphaned) in [
            (
                StorageError::Backend("upstream is unavailable".to_string()),
                false,
            ),
            (StorageError::NotFound, true),
        ] {
            let namespace = Namespace::try_new("test-repo").unwrap();
            let in_place = Placement::Id(UniqueId::generate().into());
            for key in [
                namespace.upload_path(&UploadSessionId::generate()),
                in_place.path(&Digest::sha256_of_bytes(b"blob")),
            ] {
                let store = BlobStore::new(
                    Arc::new(OneStaleUpload {
                        key: key.clone(),
                        head_error: head_error.clone(),
                    }),
                    None,
                );

                let orphans = store
                    .list_orphan_multipart_uploads(Duration::hours(1))
                    .await
                    .expect("a failed probe must not fail the sweep");

                let keys: Vec<&str> = orphans.iter().map(|orphan| orphan.key.as_str()).collect();
                let expected: &[&str] = if orphaned { &[key.as_str()] } else { &[] };
                assert_eq!(keys, expected);
            }
        }
    }
}
