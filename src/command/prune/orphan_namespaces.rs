//! Orphan-namespace clearing: every namespace not owned by any configured
//! repository loses its content. The session sweep in `uploads` deletes the
//! uploads of unresolved namespaces, and the grant sweep in `checker` revokes
//! their grants.

use std::pin::pin;
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt};
use tracing::{error, info, warn};

use angos_oci::Namespace;

use crate::command::maintenance::Error;
use crate::command::maintenance::action::Action;
use crate::command::maintenance::executor::ActionSink;
use crate::configuration::global::OrphanNamespaces;
use crate::registry::metadata_store::{LIST_PAGE, MetadataStore};
use crate::registry::repository_resolver::RepositoryResolver;

/// Clear the manifest content of every namespace that no longer resolves to a
/// configured repository. Deletes go through the registry path so child links
/// cascade; byte reclaim follows via the grant sweep and scrub's blob GC.
pub async fn sweep_orphan_namespaces(
    metadata_store: &Arc<MetadataStore>,
    resolver: &Arc<RepositoryResolver>,
    orphans: OrphanNamespaces,
    sink: &dyn ActionSink,
) -> Result<(), Error> {
    if orphans == OrphanNamespaces::Kept {
        info!("prune: prune_orphan_namespaces is disabled; skipping orphan-namespace clearing");
        return Ok(());
    }
    // With no repositories configured every namespace looks like an orphan;
    // refuse to delete the entire registry.
    if resolver.is_empty() {
        warn!("prune: no repositories configured; skipping orphan-namespace clearing");
        return Ok(());
    }

    // Ownership is resolved in the walk, so a namespace a repository claims
    // costs no content probe at all.
    let unowned = |namespace: &Namespace| resolver.resolve(namespace).is_none();
    let mut orphans = pin!(metadata_store.stream_namespaces(None, LIST_PAGE, &unowned));
    while let Some(namespace) = orphans.try_next().await? {
        if let Err(e) = clear_namespace(metadata_store, &namespace, sink).await {
            error!("prune: failed to clear orphan namespace '{namespace}': {e}");
        }
    }
    Ok(())
}

/// Emit the delete actions clearing the manifest content of `namespace`. Each
/// revision delete cascades its links; the tag pass then sweeps any dangling
/// tag the cascade could not reach.
async fn clear_namespace(
    metadata_store: &Arc<MetadataStore>,
    namespace: &Namespace,
    sink: &dyn ActionSink,
) -> Result<(), Error> {
    let mut revisions = pin!(metadata_store.stream_revisions(namespace));
    while let Some(digest) = revisions.next().await {
        sink.apply(Action::DeleteOrphanManifest {
            namespace: namespace.clone(),
            digest: digest?,
        })
        .await?;
    }
    let mut tags = pin!(metadata_store.stream_live_tags(namespace, None));
    while let Some(tag) = tags.next().await {
        sink.apply(Action::DeleteTag {
            namespace: namespace.clone(),
            tag: tag?.0,
            // The namespace belongs to no configured repository, so every tag
            // in it goes whatever it points at.
            target: None,
        })
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::command::maintenance::test_helper::test_executor;
    use crate::registry::test_utils::{create_test_repositories, for_each_backend, seed_manifest};

    fn resolver() -> Arc<RepositoryResolver> {
        Arc::new(
            RepositoryResolver::try_new(create_test_repositories())
                .expect("test repositories must not overlap"),
        )
    }

    #[tokio::test]
    async fn orphan_namespace_content_is_cleared_and_owned_one_kept() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let blob_store = test_case.blob_store();
            // `ghost/app` resolves to no configured repository.
            let ghost = Namespace::try_new("ghost/app").unwrap();
            let owned = Namespace::try_new("test-repo/app").unwrap();
            seed_manifest(&blob_store, &metadata_store, &ghost).await;
            seed_manifest(&blob_store, &metadata_store, &owned).await;

            let executor = test_executor(blob_store.clone(), metadata_store.clone());
            sweep_orphan_namespaces(
                &metadata_store,
                &resolver(),
                OrphanNamespaces::Cleared,
                &executor,
            )
            .await
            .unwrap();

            let ghost_tags = metadata_store
                .list_tags(&ghost, 10, None)
                .await
                .unwrap()
                .items;
            assert!(
                ghost_tags.is_empty(),
                "the orphan namespace's tags must be gone"
            );
            let owned_tags = metadata_store
                .list_tags(&owned, 10, None)
                .await
                .unwrap()
                .items;
            assert_eq!(owned_tags.len(), 1, "the owned namespace must be untouched");
        })
        .await;
    }

    #[tokio::test]
    async fn empty_config_refuses_to_clear_anything() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let blob_store = test_case.blob_store();
            let ghost = Namespace::try_new("ghost/app").unwrap();
            seed_manifest(&blob_store, &metadata_store, &ghost).await;

            let empty = Arc::new(
                RepositoryResolver::try_new(Arc::new(HashMap::new())).expect("empty resolver"),
            );
            let executor = test_executor(blob_store.clone(), metadata_store.clone());
            sweep_orphan_namespaces(
                &metadata_store,
                &empty,
                OrphanNamespaces::Cleared,
                &executor,
            )
            .await
            .unwrap();

            let tags = metadata_store
                .list_tags(&ghost, 10, None)
                .await
                .unwrap()
                .items;
            assert_eq!(
                tags.len(),
                1,
                "an emptied config must never clear the registry"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn kept_orphans_are_not_cleared() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let blob_store = test_case.blob_store();
            let ghost = Namespace::try_new("ghost/app").unwrap();
            seed_manifest(&blob_store, &metadata_store, &ghost).await;

            let executor = test_executor(blob_store.clone(), metadata_store.clone());
            sweep_orphan_namespaces(
                &metadata_store,
                &resolver(),
                OrphanNamespaces::Kept,
                &executor,
            )
            .await
            .unwrap();

            let tags = metadata_store
                .list_tags(&ghost, 10, None)
                .await
                .unwrap()
                .items;
            assert_eq!(tags.len(), 1, "a kept orphan namespace must be untouched");
        })
        .await;
    }
}
