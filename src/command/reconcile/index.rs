//! `angos reconcile index`: enqueues an index job for every unlisted tar layer
//! (every layer with `--force`) of the images an index policy applies to, and
//! reclaims every other layer's listing; the server or a worker drains the jobs.
//! Images index on first open anyway, so this prepares listings ahead of time,
//! re-walks layers after a listing format change, and drops listings left in
//! repositories that do not index.

use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::pin::pin;
use std::sync::Arc;

use argh::FromArgs;
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream};
use tokio::sync::Mutex;
use tracing::info;

use angos_oci::{Digest, Namespace};

use crate::command::bootstrap::{self, StoreContext};
use crate::command::maintenance::Error;
use crate::command::maintenance::action::{Action, JobAction};
use crate::command::maintenance::check::{self, NamespaceChecker};
use crate::command::maintenance::executor::{ActionSink, Executor, run_job_store, run_sink};
use crate::command::maintenance::tags::Rankings;
use crate::command::maintenance::walk::for_each_key;
use crate::command::scrub::default_concurrency;
use crate::configuration::Configuration;
use crate::layer::{IndexLayerPayload, Indexed, filesystem_layers};
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::{LAYERS_ROOT, parse_layer_key};
use crate::registry::manifest::read_manifest;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "index",
    description = "Enqueue filesystem indexing for layers without a listing, or for every layer with --force, and reclaim the listings no indexing repository uses"
)]
pub struct Options {
    #[argh(switch, short = 'd')]
    /// display only, no actual changes applied
    pub dry_run: bool,
    #[argh(switch)]
    /// walk every layer again, listings or not
    pub force: bool,
    #[argh(option, default = "default_concurrency()")]
    /// number of namespaces checked, then of listings reclaimed, concurrently;
    /// each namespace adds a small fixed tag-read fan-out of its own when a
    /// policy has rules
    pub concurrency: usize,
}

/// Enqueues one index job per unlisted tar layer of the images an index
/// policy applies to; `force` drops the listing check, `enqueue` off only
/// collects. A layer shared by several images is enqueued once per run, and
/// `seen` ends up holding the `hasher` hash of every layer those images use,
/// the ones whose listing is kept; a collision only keeps a listing or skips
/// an enqueue.
pub struct IndexChecker {
    pub blob_store: Arc<BlobStore>,
    pub metadata_store: Arc<MetadataStore>,
    pub resolver: Arc<RepositoryResolver>,
    pub force: bool,
    pub enqueue: bool,
    pub hasher: RandomState,
    pub seen: Mutex<HashSet<u64>>,
}

impl IndexChecker {
    /// Whether `layer` has a listing to serve, which opening it walks again if
    /// an older version wrote it. A listing that lost its body to a scrub of
    /// 1.14 does not count.
    async fn is_listed(&self, layer: &Digest) -> Result<bool, Error> {
        Ok(match self.metadata_store.read_listing(layer).await? {
            Some(Indexed::Listing(listing)) => {
                listing.is_outdated() || self.metadata_store.has_listing_body(layer).await?
            }
            Some(Indexed::Unindexable { .. }) => true,
            None => false,
        })
    }
}

#[async_trait]
impl NamespaceChecker for IndexChecker {
    async fn check(&self, namespace: &Namespace, sink: &dyn ActionSink) -> Result<(), Error> {
        let Some(policy) = self
            .resolver
            .resolve(namespace)
            .and_then(|repository| repository.index.as_ref())
        else {
            return Ok(());
        };
        // Only the rules read the tags, so a policy without any skips them.
        let rankings = if policy.has_rules() {
            Rankings::read(&self.metadata_store, namespace).await?
        } else {
            Rankings::default()
        };
        let mut revisions = pin!(self.metadata_store.stream_revisions(namespace));
        while let Some(digest) = revisions.next().await {
            let digest = digest?;
            let Some(manifest) =
                read_manifest(&self.metadata_store, &self.blob_store, namespace, &digest).await?
            else {
                continue;
            };
            if !rankings
                .applies(policy, &self.metadata_store, namespace, &digest, 0)
                .await?
            {
                continue;
            }
            for layer in filesystem_layers(&manifest) {
                let hash = self.hasher.hash_one(&layer);
                let first = self.seen.lock().await.insert(hash);
                if !first || !self.enqueue {
                    continue;
                }
                if !self.force && self.is_listed(&layer).await? {
                    continue;
                }
                sink.apply(Action::Job(JobAction::EnqueueIndex(IndexLayerPayload {
                    namespace: namespace.clone(),
                    digest: layer,
                    force: self.force,
                })))
                .await?;
            }
        }
        Ok(())
    }
}

/// Reclaims the listing of every layer whose `hasher` hash is outside `kept`:
/// one an image indexed on demand comes back the next time the image is opened.
async fn reclaim_listings(
    metadata_store: &MetadataStore,
    kept: &HashSet<u64>,
    hasher: &RandomState,
    sink: &dyn ActionSink,
    concurrency: usize,
) -> Result<(), Error> {
    let unwanted = Mutex::new(HashSet::new());
    let found = &unwanted;
    for_each_key(
        metadata_store.object_store(),
        LAYERS_ROOT,
        1,
        |key| async move {
            if let Some(digest) =
                parse_layer_key(&key).filter(|digest| !kept.contains(&hasher.hash_one(digest)))
            {
                found.lock().await.insert(digest);
            }
        },
    )
    .await?;
    stream::iter(unwanted.into_inner().into_iter().map(Ok))
        .try_for_each_concurrent(concurrency, |digest| {
            sink.apply(Action::ReclaimListing(digest))
        })
        .await
}

/// Walks every namespace with `checker`, then reclaims the listings of the
/// layers it did not see under an image an index policy applies to.
async fn check_and_reclaim(
    checker: IndexChecker,
    metadata_store: &Arc<MetadataStore>,
    sink: &dyn ActionSink,
    concurrency: usize,
) -> Result<(), Error> {
    // `try_for_each_concurrent` takes 0 for no limit.
    let concurrency = concurrency.max(1);
    check::check_namespaces(metadata_store, &checker, sink, concurrency).await?;
    let kept = checker.seen.into_inner();
    reclaim_listings(metadata_store, &kept, &checker.hasher, sink, concurrency).await
}

/// Reclaims the listings no image an index policy applies to uses,
/// enqueueing nothing: what `angos scrub` runs after its walk.
pub async fn reclaim_unused_listings(
    blob_store: Arc<BlobStore>,
    metadata_store: &Arc<MetadataStore>,
    resolver: Arc<RepositoryResolver>,
    sink: &dyn ActionSink,
    concurrency: usize,
) -> Result<(), Error> {
    let checker = IndexChecker {
        blob_store,
        metadata_store: metadata_store.clone(),
        resolver,
        force: false,
        enqueue: false,
        hasher: RandomState::new(),
        seen: Mutex::new(HashSet::new()),
    };
    check_and_reclaim(checker, metadata_store, sink, concurrency).await
}

pub async fn run(options: &Options, config: &Configuration) -> Result<(), Error> {
    let StoreContext {
        blob_store,
        metadata_store,
        repositories,
    } = bootstrap::maintenance_context(config, options.dry_run).await?;
    let checker = IndexChecker {
        blob_store: blob_store.clone(),
        metadata_store: metadata_store.clone(),
        resolver: repositories,
        force: options.force,
        enqueue: true,
        hasher: RandomState::new(),
        seen: Mutex::new(HashSet::new()),
    };
    let sink = run_sink(options.dry_run, || {
        Ok(Executor::new(
            blob_store,
            metadata_store.clone(),
            run_job_store(&metadata_store, "reconcile"),
            None,
        ))
    })?;
    check_and_reclaim(checker, &metadata_store, sink.as_ref(), options.concurrency).await?;
    info!("Index reconciliation complete; the server or a worker drains the enqueued jobs");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::hash::{BuildHasher, RandomState};
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use serde_json::json;
    use tokio::sync::{Barrier, Mutex as AsyncMutex};
    use tokio::time::timeout;

    use angos_oci::{Digest, Namespace};

    use super::{IndexChecker, check_and_reclaim, reclaim_listings};
    use crate::command::maintenance::Error;
    use crate::command::maintenance::action::{Action, JobAction};
    use crate::command::maintenance::check::NamespaceChecker;
    use crate::command::maintenance::executor::ActionSink;
    use crate::layer::IndexAction;
    use crate::policy::{ImagePolicy, PolicyConfig};
    use crate::registry::keys::DigestExt;
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::test_utils::{
        EVERY_LAYOUT, fs_test_stack, fs_test_stack_in, put_blob_direct,
        repository_with_replication, seed_links, seed_manifest, single_repo_resolver,
    };

    fn enqueued(actions: &Mutex<Vec<Action>>) -> Vec<(String, bool)> {
        actions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|action| match action {
                Action::Job(JobAction::EnqueueIndex(index)) => {
                    Some((index.digest.to_string(), index.force))
                }
                _ => None,
            })
            .collect()
    }

    /// An indexing repository's unlisted tar layer is enqueued, a listed one
    /// only with `--force`, and a repository without the flag enqueues
    /// nothing.
    #[tokio::test]
    async fn reconcile_enqueues_unlisted_layers_of_indexing_repositories_only() {
        for layout in EVERY_LAYOUT {
            let stack = fs_test_stack_in(*layout).await;
            let namespace = Namespace::try_new("apps/web").unwrap();
            let (image, _, layer) =
                seed_manifest(&stack.blob_store, &stack.metadata_store, &namespace).await;
            // Only 1.14 needs this copy of the manifest: its record holds the body.
            stack.blob_store.delete_blob(&image).await.unwrap();
            let checker = |force: bool, indexes: bool| {
                let mut repository = repository_with_replication("apps", Vec::new());
                repository.index = indexes.then(|| {
                    ImagePolicy::new(&PolicyConfig {
                        default: Some(IndexAction::Index),
                        rules: Vec::new(),
                    })
                });
                IndexChecker {
                    blob_store: stack.blob_store.clone(),
                    metadata_store: stack.metadata_store.clone(),
                    resolver: single_repo_resolver("apps", repository),
                    force,
                    enqueue: true,
                    hasher: RandomState::new(),
                    seen: AsyncMutex::default(),
                }
            };

            let sink = Mutex::new(Vec::new());
            let run = checker(false, true);
            // Many images may share the layer: a run enqueues it once.
            for _ in 0..2 {
                run.check(&namespace, &sink).await.unwrap();
            }
            assert_eq!(enqueued(&sink), vec![(layer.to_string(), false)]);

            let sink = Mutex::new(Vec::new());
            checker(false, false)
                .check(&namespace, &sink)
                .await
                .unwrap();
            assert!(enqueued(&sink).is_empty(), "no index policy, no job");

            // Listed: only a forced run walks it again. The seeded layer holds no
            // tar, so the listing is written by hand.
            let store = stack.metadata_store.object_store();
            store
                .put(
                    &layer.layer_listing_path(),
                    Bytes::from_static(
                        br#"{"compressed":false,"uncompressed_size":0,"chunks":[]}"#,
                    ),
                )
                .await
                .unwrap();
            let sink = Mutex::new(Vec::new());
            checker(false, true).check(&namespace, &sink).await.unwrap();
            assert!(enqueued(&sink).is_empty(), "a listed layer is left alone");
            let sink = Mutex::new(Vec::new());
            checker(true, true).check(&namespace, &sink).await.unwrap();
            assert_eq!(enqueued(&sink), vec![(layer.to_string(), true)]);

            // A listing of this version needs its body, which a scrub of 1.14
            // moves away.
            let listing = json!({
                "version": u32::MAX,
                "compressed": false,
                "uncompressed_size": 0,
                "chunks": [],
            });
            let listing = Bytes::from(listing.to_string());
            store
                .put(&layer.layer_listing_path(), listing)
                .await
                .unwrap();
            let sink = Mutex::new(Vec::new());
            checker(false, true).check(&namespace, &sink).await.unwrap();
            assert_eq!(enqueued(&sink), vec![(layer.to_string(), false)]);
            stack
                .metadata_store
                .put_listing_body(&layer, Vec::new())
                .await
                .unwrap();
            let sink = Mutex::new(Vec::new());
            checker(false, true).check(&namespace, &sink).await.unwrap();
            assert!(enqueued(&sink).is_empty(), "nothing is missing");

            let refusal = Bytes::from_static(br#"{"reason":"not a tar stream"}"#);
            store
                .put(&layer.layer_listing_path(), refusal)
                .await
                .unwrap();
            let sink = Mutex::new(Vec::new());
            checker(false, true).check(&namespace, &sink).await.unwrap();
            assert!(enqueued(&sink).is_empty(), "refused until forced");
        }
    }

    /// A listed layer no indexing repository uses is reclaimed, one they use
    /// is kept.
    #[tokio::test]
    async fn reconcile_reclaims_listings_outside_indexing_repositories() {
        let stack = fs_test_stack();
        let store = stack.metadata_store.object_store();
        let kept = Digest::sha256_of_bytes(b"kept layer");
        let stray = Digest::sha256_of_bytes(b"stray layer");
        for layer in [&kept, &stray] {
            store
                .put(&layer.layer_listing_path(), Bytes::from_static(b"{}"))
                .await
                .unwrap();
            store
                .put(&layer.layer_checkpoints_path(0), Bytes::from_static(b"{}"))
                .await
                .unwrap();
        }

        let sink = Mutex::new(Vec::new());
        let hasher = RandomState::new();
        let kept = HashSet::from([hasher.hash_one(&kept)]);
        reclaim_listings(&stack.metadata_store, &kept, &hasher, &sink, 1)
            .await
            .unwrap();
        let reclaimed: Vec<String> = sink
            .lock()
            .unwrap()
            .iter()
            .filter_map(|action| match action {
                Action::ReclaimListing(digest) => Some(digest.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(
            reclaimed,
            vec![stray.to_string()],
            "the stray layer once, the kept one never"
        );
    }

    /// Applies an action only while a second one is in flight.
    struct PairSink {
        pair: Barrier,
        applied: Mutex<Vec<Action>>,
    }

    #[async_trait]
    impl ActionSink for PairSink {
        async fn apply(&self, action: Action) -> Result<(), Error> {
            self.pair.wait().await;
            self.applied.apply(action).await
        }
    }

    /// Both the namespace walk and the reclaim run at the given concurrency.
    #[tokio::test]
    async fn concurrency_covers_the_walk_and_the_reclaim() {
        let stack = fs_test_stack();
        for name in ["apps/one", "apps/two"] {
            let namespace = Namespace::try_new(name).unwrap();
            let manifest = json!({
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": {
                    "mediaType": "application/vnd.oci.image.config.v1+json",
                    "digest": Digest::sha256_of_bytes(b"config").to_string(),
                    "size": 1,
                },
                "layers": [{
                    "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                    "digest": Digest::sha256_of_bytes(name.as_bytes()).to_string(),
                    "size": 1,
                }],
            });
            let image = put_blob_direct(&stack.blob_store, manifest.to_string().as_bytes()).await;
            seed_links(
                &stack.metadata_store,
                &namespace,
                &[(LinkKind::Digest(image.clone()), image)],
            )
            .await
            .unwrap();
            stack.metadata_store.index_namespace(&namespace).await;
            let stray = Digest::sha256_of_bytes(format!("{name} stray").as_bytes());
            stack
                .metadata_store
                .object_store()
                .put(&stray.layer_listing_path(), Bytes::from_static(b"{}"))
                .await
                .unwrap();
        }
        let mut repository = repository_with_replication("apps", Vec::new());
        repository.index = Some(ImagePolicy::new(&PolicyConfig {
            default: Some(IndexAction::Index),
            rules: Vec::new(),
        }));
        let checker = IndexChecker {
            blob_store: stack.blob_store.clone(),
            metadata_store: stack.metadata_store.clone(),
            resolver: single_repo_resolver("apps", repository),
            force: false,
            enqueue: true,
            hasher: RandomState::new(),
            seen: AsyncMutex::default(),
        };

        let sink = PairSink {
            pair: Barrier::new(2),
            applied: Mutex::new(Vec::new()),
        };
        timeout(
            Duration::from_secs(10),
            check_and_reclaim(checker, &stack.metadata_store, &sink, 2),
        )
        .await
        .expect("a second action must start before the first ends")
        .unwrap();
        assert_eq!(enqueued(&sink.applied).len(), 2);
        assert_eq!(
            sink.applied.lock().unwrap().len(),
            4,
            "two index jobs, then two reclaims"
        );
    }
}
