//! The `-u` window sweeps: upload sessions, orphan S3 multiparts, and byteless
//! blob-index reference entries. Grant-only blob ownership is a retention subject
//! instead; see `checker::sweep_orphan_grants`.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use futures_util::TryStreamExt;
use tracing::{debug, error, info, warn};

use angos_oci::{Digest, Namespace, UploadSessionId};

use crate::command::maintenance::action::Action;
use crate::command::maintenance::categorize::{KeyCategory, categorize};
use crate::command::maintenance::executor::{ActionSink, object_younger_than_grace};
use crate::command::maintenance::{Error, walk};
use crate::configuration::global::OrphanNamespaces;
use crate::registry::Error as RegistryError;
use crate::registry::blob_store::{BlobStore, UploadSummary};
use crate::registry::keys::{DigestExt, REF_ROOT};
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;

/// Whether an upload session is past the window or its state is broken.
fn upload_reapable(
    summary: Result<&UploadSummary, &RegistryError>,
    window: Duration,
    now: DateTime<Utc>,
) -> bool {
    match summary {
        Ok(s) => now.signed_duration_since(s.started_at) > window,
        // A corrupt record never decodes on a retry, so the session can never
        // complete and is safe to reap at any age.
        Err(
            RegistryError::BlobUploadUnknown
            | RegistryError::NotFound
            | RegistryError::BlobUnknown
            | RegistryError::Corrupt(_),
        ) => true,
        // Deleting on a transient read failure would destroy a live upload.
        Err(_) => false,
    }
}

/// Delete every upload session older than the window or with broken state, and
/// one of any age in a namespace no configured repository owns, unless
/// `orphans` keeps those. Sessions of one namespace are checked up to
/// `concurrency` at a time.
pub async fn sweep_upload_sessions(
    blob_store: &Arc<BlobStore>,
    resolver: &RepositoryResolver,
    orphans: OrphanNamespaces,
    window: Duration,
    sink: &dyn ActionSink,
    concurrency: usize,
) -> Result<(), Error> {
    // With no repositories configured every namespace looks like an orphan.
    let clear_orphans = orphans == OrphanNamespaces::Cleared && !resolver.is_empty();
    for namespace in blob_store.collect_upload_namespaces(None).await? {
        let namespace = &namespace;
        let orphaned = clear_orphans && resolver.resolve(namespace).is_none();
        let window = (!orphaned).then_some(window);
        blob_store
            .stream_uploads(namespace)
            .err_into::<Error>()
            .try_for_each_concurrent(concurrency, |session_id| async move {
                if let Err(e) =
                    sweep_one_upload(blob_store, namespace, &session_id, window, sink).await
                {
                    error!("prune: failed to check upload '{namespace}/{session_id}': {e}");
                }
                Ok(())
            })
            .await?;
    }
    Ok(())
}

/// Delete the session once it is reapable under `window`; `None` deletes it
/// whatever its age.
async fn sweep_one_upload(
    blob_store: &Arc<BlobStore>,
    namespace: &Namespace,
    session_id: &UploadSessionId,
    window: Option<Duration>,
    sink: &dyn ActionSink,
) -> Result<(), Error> {
    if let Some(window) = window {
        let summary = blob_store.upload_summary(namespace, session_id).await;
        if !upload_reapable(summary.as_ref(), window, Utc::now()) {
            return Ok(());
        }
    }
    debug!("prune: reaping upload '{namespace}/{session_id}'");
    sink.apply(Action::DeleteExpiredUpload {
        namespace: namespace.clone(),
        session_id: session_id.clone(),
    })
    .await
}

/// Abort every in-flight S3 multipart upload older than the window whose
/// session marker is gone (a crash between opening the multipart and writing
/// the marker leaves exactly this).
pub async fn sweep_orphan_multiparts(
    blob_store: &BlobStore,
    window: Duration,
    sink: &dyn ActionSink,
) -> Result<(), Error> {
    let orphans = blob_store.list_orphan_multipart_uploads(window).await?;
    let count = orphans.len();
    for orphan in orphans {
        sink.apply(Action::AbortMultipartUpload { upload: orphan })
            .await?;
    }
    info!("prune: found {count} orphan multipart upload(s)");
    Ok(())
}

/// Remove blob-index entries referencing byteless blobs once the entry is
/// older than the window: a grant whose bytes never landed or were reclaimed
/// out-of-band. A pull-through grant is purged too, since the next pull
/// re-fills and re-grants.
pub async fn sweep_byteless_refs(
    blob_store: &Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    window: Duration,
    sink: &dyn ActionSink,
    concurrency: usize,
) -> Result<(), Error> {
    let objects = metadata_store.object_store();
    let ctx = RefSweep {
        blob_store,
        metadata_store,
        window_secs: u64::try_from(window.num_seconds()).unwrap_or(0),
        sink,
    };
    let ctx = &ctx;
    walk::for_each_key(objects, REF_ROOT, concurrency, |key| async move {
        let KeyCategory::BlobRef {
            digest, namespace, ..
        } = categorize(&key)
        else {
            return;
        };
        if let Err(e) = sweep_one_ref(ctx, &key, &digest, &namespace).await {
            error!("prune: failed to check index entry '{key}': {e}");
        }
    })
    .await
}

struct RefSweep<'a> {
    blob_store: &'a Arc<BlobStore>,
    metadata_store: &'a Arc<MetadataStore>,
    window_secs: u64,
    sink: &'a dyn ActionSink,
}

async fn sweep_one_ref(
    ctx: &RefSweep<'_>,
    key: &str,
    blob: &Digest,
    namespace_raw: &str,
) -> Result<(), Error> {
    match ctx.blob_store.size(blob).await {
        Ok(_) => return Ok(()),
        Err(RegistryError::BlobUnknown | RegistryError::NotFound) => {}
        Err(e) => return Err(e.into()),
    }
    let Ok(namespace) = Namespace::try_new(namespace_raw) else {
        return Ok(());
    };
    // A key with no timestamp is kept rather than raced against an upload that
    // granted before its bytes landed; a gone key is already revoked.
    let store = ctx.metadata_store.object_store().as_ref();
    if object_younger_than_grace(store, key, ctx.window_secs)
        .await
        .map_err(RegistryError::from)?
        .unwrap_or(true)
    {
        return Ok(());
    }

    let links = ctx
        .metadata_store
        .read_blob_index_namespace(&namespace, blob)
        .await?;
    for link in links {
        // The walked key's age gate does not cover its siblings: a fresh
        // `own` granted before its bytes land is normal, so each entry is
        // gated on its own reference key, a gone one reading as old.
        let entry_key = blob.blob_ref_path(&namespace, &link);
        if object_younger_than_grace(store, &entry_key, ctx.window_secs)
            .await
            .map_err(RegistryError::from)?
            .unwrap_or(false)
        {
            continue;
        }
        // In a store that keeps blobs in place, a reference tells of a use,
        // wherever the bytes are.
        if ctx.metadata_store.switched().await
            && ctx
                .metadata_store
                .reference_backed(&namespace, &link, blob)
                .await?
        {
            continue;
        }
        warn!("prune: purging the entry '{link}' of byteless blob '{blob}' in '{namespace}'");
        ctx.sink
            .apply(Action::RemoveBlobIndexLink {
                namespace: namespace.clone(),
                blob: blob.clone(),
                link,
            })
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::time::Duration as StdDuration;

    use bytes::Bytes;
    use chrono::TimeZone;
    use tokio::time::sleep;

    use super::*;
    use crate::command::maintenance::test_helper::test_executor;
    use crate::registry::keys::NamespaceExt;
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::test_utils::{
        create_test_repositories, for_each_backend, put_blob_direct, seed_links,
    };

    fn resolver() -> RepositoryResolver {
        RepositoryResolver::try_new(create_test_repositories())
            .expect("test repositories must not overlap")
    }

    #[test]
    fn upload_reapable_past_the_window_or_on_broken_state() {
        let now = Utc.with_ymd_and_hms(2024, 6, 1, 12, 0, 0).unwrap();
        let started = |offset_secs| UploadSummary {
            size: 0,
            started_at: now - Duration::seconds(offset_secs),
        };
        let window = Duration::hours(1);
        assert!(!upload_reapable(Ok(&started(3600)), window, now));
        assert!(upload_reapable(Ok(&started(3601)), window, now));
        for error in [
            RegistryError::BlobUploadUnknown,
            RegistryError::NotFound,
            RegistryError::BlobUnknown,
            RegistryError::Corrupt("hash state deserialization error".to_string()),
        ] {
            assert!(upload_reapable(Err(&error), window, now), "{error}");
        }
        let transient = RegistryError::Internal("transient backend error".to_string());
        assert!(!upload_reapable(Err(&transient), window, now));
    }

    #[tokio::test]
    async fn sweep_reaps_obsolete_upload_and_keeps_recent() {
        for_each_backend(async |test_case| {
            let namespace = Namespace::try_new("test-repo/app").unwrap();
            let blob_store = test_case.blob_store();

            let old_uuid = UploadSessionId::generate();
            blob_store
                .create_upload(&namespace, &old_uuid, None)
                .await
                .unwrap();

            let executor = test_executor(blob_store.clone(), test_case.metadata_store());

            // Zero window: the just-created upload is already past it.
            sweep_upload_sessions(
                &blob_store,
                &resolver(),
                OrphanNamespaces::Cleared,
                Duration::zero(),
                &executor,
                4,
            )
            .await
            .unwrap();
            assert!(
                blob_store
                    .upload_summary(&namespace, &old_uuid)
                    .await
                    .is_err(),
                "an upload past the window must be reaped"
            );

            let fresh_uuid = UploadSessionId::generate();
            blob_store
                .create_upload(&namespace, &fresh_uuid, None)
                .await
                .unwrap();
            sweep_upload_sessions(
                &blob_store,
                &resolver(),
                OrphanNamespaces::Cleared,
                Duration::days(1),
                &executor,
                4,
            )
            .await
            .unwrap();
            assert!(
                blob_store
                    .upload_summary(&namespace, &fresh_uuid)
                    .await
                    .is_ok(),
                "an upload within the window must be kept"
            );
        })
        .await;
    }

    /// A namespace no repository owns loses its sessions whatever their age,
    /// each deleted once, unless orphans are kept or no repository is
    /// configured to tell an orphan by.
    #[tokio::test]
    async fn sweep_clears_the_fresh_uploads_of_an_orphan_namespace() {
        for_each_backend(async |test_case| {
            let blob_store = test_case.blob_store();
            let ghost = Namespace::try_new("ghost/app").unwrap();
            let owned = Namespace::try_new("test-repo/app").unwrap();
            for namespace in [&ghost, &owned] {
                blob_store
                    .create_upload(namespace, &UploadSessionId::generate(), None)
                    .await
                    .unwrap();
            }

            let unconfigured =
                RepositoryResolver::try_new(Arc::new(HashMap::new())).expect("empty resolver");
            for (resolver, orphans, cleared) in [
                (resolver(), OrphanNamespaces::Cleared, vec![&ghost]),
                (resolver(), OrphanNamespaces::Kept, vec![]),
                (unconfigured, OrphanNamespaces::Cleared, vec![]),
            ] {
                let sink: Mutex<Vec<Action>> = Mutex::new(Vec::new());
                sweep_upload_sessions(&blob_store, &resolver, orphans, Duration::days(1), &sink, 4)
                    .await
                    .unwrap();

                let actions = sink.into_inner().unwrap();
                let namespaces: Vec<&Namespace> = actions
                    .iter()
                    .filter_map(|action| match action {
                        Action::DeleteExpiredUpload { namespace, .. } => Some(namespace),
                        _ => None,
                    })
                    .collect();
                assert_eq!(namespaces, cleared, "with orphans {orphans:?}");
            }
        })
        .await;
    }

    /// The sweep ages a session on its own record, not on the container's
    /// creation time: a `session.json` backdated in place is reaped.
    #[tokio::test]
    async fn sweep_ages_a_session_on_its_record() {
        for_each_backend(async |test_case| {
            let namespace = Namespace::try_new("test-repo/shapes").unwrap();
            let blob_store = test_case.blob_store();
            let objects = blob_store.object_store();
            let old_ts = Utc::now() - Duration::hours(2);

            // Backdated by rewriting `session.json` in place.
            let new_shape = UploadSessionId::generate();
            blob_store
                .create_upload(&namespace, &new_shape, None)
                .await
                .unwrap();
            let record = format!(
                r#"{{"last_activity":"{}","committed_offset":0,"hash_state":""}}"#,
                old_ts.to_rfc3339()
            );
            objects
                .put(
                    &namespace.upload_session_path(&new_shape),
                    Bytes::from(record),
                )
                .await
                .unwrap();

            let executor = test_executor(blob_store.clone(), test_case.metadata_store());
            sweep_upload_sessions(
                &blob_store,
                &resolver(),
                OrphanNamespaces::Cleared,
                Duration::hours(1),
                &executor,
                4,
            )
            .await
            .unwrap();

            assert!(
                blob_store
                    .upload_summary(&namespace, &new_shape)
                    .await
                    .is_err(),
                "an aged session must be reaped"
            );
        })
        .await;
    }

    /// An `own` grant landed after the sweep's cutoff must survive the purge
    /// its old sibling entry triggers.
    #[tokio::test]
    async fn byteless_purge_keeps_young_sibling_own_key() {
        for_each_backend(async |test_case| {
            let namespace = Namespace::try_new("test-repo/byteless-own").unwrap();
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            let ghost = Digest::sha256_of_bytes(b"byteless with fresh own");
            let stale = LinkKind::ReferencedBy(ghost.clone());
            metadata_store
                .insert_reference(&namespace, &ghost, &stale)
                .await
                .unwrap();
            // A two-second window puts the cutoff between the two puts: the
            // reference entry reads old, the later `own` grant young. The sleeps
            // keep both clear of it on second-granularity store timestamps.
            sleep(StdDuration::from_millis(3000)).await;
            metadata_store
                .insert_reference(&namespace, &ghost, &LinkKind::Blob(ghost.clone()))
                .await
                .unwrap();

            let sink: Mutex<Vec<Action>> = Mutex::new(Vec::new());
            let ctx = RefSweep {
                blob_store: &blob_store,
                metadata_store: &metadata_store,
                window_secs: 2,
                sink: &sink,
            };
            let walked = ghost.blob_ref_path(&namespace, &stale);
            sweep_one_ref(&ctx, &walked, &ghost, namespace.as_ref())
                .await
                .unwrap();

            let actions = sink.into_inner().unwrap();
            assert!(
                actions.iter().any(
                    |a| matches!(a, Action::RemoveBlobIndexLink { link, .. } if link == &stale)
                ),
                "the old byteless entry must still be purged"
            );
            assert!(
                !actions.iter().any(|a| matches!(
                    a,
                    Action::RemoveBlobIndexLink {
                        link: LinkKind::Blob(_),
                        ..
                    }
                )),
                "a young sibling `own` grant must survive the purge"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn byteless_reference_entries_are_purged_past_the_window() {
        for_each_backend(async |test_case| {
            let namespace = Namespace::try_new("test-repo/byteless").unwrap();
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();

            // An index entry whose blob bytes never landed.
            let ghost = Digest::sha256_of_bytes(b"bytes-never-landed");
            metadata_store
                .insert_reference(&namespace, &ghost, &LinkKind::Blob(ghost.clone()))
                .await
                .unwrap();

            let executor = test_executor(blob_store.clone(), metadata_store.clone());

            sweep_byteless_refs(
                &blob_store,
                &metadata_store,
                Duration::days(1),
                &executor,
                4,
            )
            .await
            .unwrap();
            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &ghost)
                    .await
                    .is_ok(),
                "a byteless entry within the window must be kept"
            );

            sweep_byteless_refs(&blob_store, &metadata_store, Duration::zero(), &executor, 4)
                .await
                .unwrap();
            assert!(
                metadata_store
                    .read_blob_index_namespace(&namespace, &ghost)
                    .await
                    .is_err(),
                "a byteless entry past the window must be purged"
            );
        })
        .await;
    }

    /// Where blobs stay in place, the bytes behind the reference of a stored
    /// manifest may be elsewhere.
    #[tokio::test]
    async fn a_byteless_reference_of_a_stored_manifest_goes_in_the_former_layout_alone() {
        for_each_backend(async |test_case| {
            let namespace = Namespace::try_new("test-repo/elsewhere").unwrap();
            let blob_store = test_case.blob_store();
            let metadata_store = test_case.metadata_store();
            let manifest = put_blob_direct(&blob_store, b"a manifest").await;
            let revision = (LinkKind::Digest(manifest.clone()), manifest.clone());
            seed_links(&metadata_store, &namespace, &[revision])
                .await
                .unwrap();
            let layer = Digest::sha256_of_bytes(b"elsewhere");
            let entry = LinkKind::ReferencedBy(manifest);
            metadata_store
                .insert_reference(&namespace, &layer, &entry)
                .await
                .unwrap();

            let switched = metadata_store.switched().await;
            let sink: Mutex<Vec<Action>> = Mutex::new(Vec::new());
            sweep_byteless_refs(&blob_store, &metadata_store, Duration::zero(), &sink, 4)
                .await
                .unwrap();
            let actions = sink.into_inner().unwrap();
            assert_eq!(actions.is_empty(), switched, "{actions:?}");

            // The executor decides the same, for a reference backed after the sweep.
            let removal = Action::RemoveBlobIndexLink {
                namespace: namespace.clone(),
                blob: layer.clone(),
                link: entry.clone(),
            };
            test_executor(blob_store, metadata_store.clone())
                .apply(removal)
                .await
                .unwrap();
            let links = metadata_store
                .read_blob_index_namespace(&namespace, &layer)
                .await
                .unwrap_or_default();
            assert_eq!(links.contains(&entry), switched);
        })
        .await;
    }
}
