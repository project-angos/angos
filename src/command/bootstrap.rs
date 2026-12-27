use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use tracing::warn;
use uuid::Uuid;

use angos_cache::{Cache, Error as CacheError};
use angos_storage::ObjectStore;

use crate::command::maintenance::categorize::PROBE_KEY_PREFIX;
use crate::configuration::{Configuration, GlobalConfig};
use crate::event_webhook::Error as EventWebhookError;
use crate::event_webhook::dispatcher::EventDispatcher;
use crate::jobs::store::{Error as JobStoreError, JobStore};
use crate::policy::ImagePolicy;
use crate::registry::blob_store::{BlobStore, BlobStoreConfig};
use crate::registry::metadata_store::{MetadataStore, Settings};
use crate::registry::repository_resolver::{OverlapError, RepositoryResolver};
use crate::registry::{
    Error as RegistryError, Registry, RegistryConfig, Repository, prime_pull_through, repository,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to initialize cache: {0}")]
    Cache(#[from] CacheError),
    #[error("failed to initialize repository '{name}': {source}")]
    Repository {
        name: String,
        source: Box<RegistryError>,
    },
    #[error("repository configuration is invalid: {0}")]
    Overlap(#[from] OverlapError),
    #[error("failed to initialize job queue: {0}")]
    JobQueue(#[from] JobStoreError),
    #[error("failed to initialize event webhooks: {0}")]
    EventWebhook(#[from] EventWebhookError),
    #[error("failed to initialize registry: {0}")]
    Registry(#[from] RegistryError),
}

/// The storage and repository handles every command boots with.
pub struct StoreContext {
    pub blob_store: Arc<BlobStore>,
    pub metadata_store: Arc<MetadataStore>,
    pub repositories: Arc<RepositoryResolver>,
}

/// Build the auth cache, blob backend, metadata store and repositories a
/// maintenance command shares.
pub async fn maintenance_context(config: &Configuration) -> Result<StoreContext, Error> {
    build_context(config, &config.cache.to_backend()?).await
}

/// Build the blob backend, metadata store and repositories, the latter over the
/// caller's `auth_cache`.
pub async fn build_context(
    config: &Configuration,
    auth_cache: &Arc<Cache>,
) -> Result<StoreContext, Error> {
    let global = &config.global;
    let blob_store = Arc::new(
        config
            .blob_store
            .build_backend()?
            .with_namespace_walk_concurrency(global.namespace_walk_concurrency)
            .with_max_manifest_size_bytes(global.max_manifest_size_bytes()),
    );
    let metadata_storage = config.resolve_registry_storage();
    let metadata_objects = metadata_storage.build_backend()?.object_store().clone();
    if let BlobStoreConfig::FS(fs) = &metadata_storage
        && ignores_case(metadata_objects.as_ref()).await
    {
        warn!(
            "The filesystem of '{}' ignores case: tags that differ only in case become one tag",
            fs.root_dir.display()
        );
    }
    let metadata_store = Arc::new(MetadataStore::new(
        metadata_objects,
        Settings {
            namespace_walk_concurrency: global.namespace_walk_concurrency,
            reference_write_concurrency: global.reference_write_concurrency,
            gc_grace_secs: global.gc_grace_secs,
            pull_history: global.pull_history,
            // No configuration knob: the linger is bounded by the writer
            // backoff the store itself defines.
            ..Settings::default()
        },
    ));
    let repositories = repositories(&config.repository, auth_cache, global).await?;
    Ok(StoreContext {
        blob_store,
        metadata_store,
        repositories,
    })
}

/// Whether `store` finds a key under another case. A store that refuses the
/// probe counts as case-sensitive, so a read-only root still boots.
async fn ignores_case(store: &dyn ObjectStore) -> bool {
    let probe = format!("{PROBE_KEY_PREFIX}{}", Uuid::new_v4());
    let written = format!("{probe}A");
    let ignores_case = store.put(&written, Bytes::new()).await.is_ok()
        && matches!(store.exists(&format!("{probe}a")).await, Ok(true));
    let _ = store.delete(&written).await;
    ignores_case
}

/// Registry over the shared stores, with webhooks from configuration and a
/// caller-held job queue so no in-process drain loop is spawned.
pub fn registry(
    config: &Configuration,
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    resolver: Arc<RepositoryResolver>,
    job_store: Arc<JobStore>,
) -> Result<Arc<Registry>, Error> {
    Ok(Registry::new(
        blob_store,
        metadata_store,
        resolver,
        RegistryConfig {
            event_dispatcher: EventDispatcher::from_config(config)?,
            ..RegistryConfig::new(job_store)
        },
    ))
}

/// `global` supplies the manifest size bound and the scan and index policies
/// a repository without tables of its own follows.
pub async fn repositories(
    configs: &HashMap<String, repository::Config>,
    auth_cache: &Arc<Cache>,
    global: &GlobalConfig,
) -> Result<Arc<RepositoryResolver>, Error> {
    let max_manifest_size_bytes = global.max_manifest_size_bytes();
    let global_scan = global
        .scan
        .as_ref()
        .filter(|scan| scan.policy.is_set())
        .map(|scan| &scan.policy);
    let mut map = HashMap::with_capacity(configs.len());
    for (name, config) in configs {
        let mut repository = Repository::try_new(name, config, auth_cache, max_manifest_size_bytes)
            .await
            .map_err(|source| Error::Repository {
                name: name.clone(),
                source: Box::new(source),
            })?;
        if repository.scan.is_none() {
            repository.scan = global_scan.map(ImagePolicy::new);
        }
        if repository.index.is_none() {
            repository.index = global.index.as_ref().map(ImagePolicy::new);
        }
        map.insert(name.clone(), repository);
    }
    for repository in map.values() {
        if repository.is_pull_through() {
            prime_pull_through(repository.name.as_ref());
        }
    }
    Ok(Arc::new(RepositoryResolver::try_new(Arc::new(map))?))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use tempfile::TempDir;
    use wiremock::MockServer;

    use angos_cache::Config as CacheConfig;
    use angos_oci::Namespace;
    use angos_storage::fs::{Backend as StorageFsBackend, Durability};

    use crate::command::bootstrap::{Error, ignores_case, repositories};
    use crate::configuration::GlobalConfig;
    use crate::layer::IndexAction;
    use crate::metrics_provider::metrics_provider;
    use crate::policy::{AccessMode, PolicyConfig};
    use crate::registry::repository;
    use crate::registry::repository_resolver::RepositoryResolver;
    use crate::test_fixtures::client::test_client_config;

    #[tokio::test]
    async fn the_case_probe_tells_what_the_volume_does_and_leaves_nothing() {
        let root = TempDir::new().unwrap();
        let store = StorageFsBackend::new(root.path(), Durability::Buffered);

        let ignored = ignores_case(&store).await;

        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
        fs::write(root.path().join("Tag"), "").unwrap();
        assert_eq!(ignored, root.path().join("tAG").exists());
    }

    #[tokio::test]
    async fn repositories_prime_pull_through_outcomes_at_zero() {
        let server = MockServer::start().await;
        let configs = HashMap::from([(
            "primed-repo".to_string(),
            repository::Config {
                upstream: vec![test_client_config(server.uri())],
                ..repository::Config::default()
            },
        )]);
        let cache = CacheConfig::Memory.to_backend().unwrap();
        repositories(&configs, &cache, &GlobalConfig::default())
            .await
            .unwrap();

        let payload = metrics_provider().gather().unwrap();
        let text = String::from_utf8(payload).unwrap();
        for (kind, outcome) in [
            ("manifest", "hit"),
            ("manifest", "miss"),
            ("manifest", "refresh"),
            ("manifest", "stale"),
            ("blob", "hit"),
            ("blob", "miss"),
        ] {
            let line = format!(
                "angos_pull_through_total{{kind=\"{kind}\",outcome=\"{outcome}\",repository=\"primed-repo\"}} 0"
            );
            assert!(
                text.contains(&line),
                "a repository with an upstream must publish {kind} {outcome} at zero, output:\n{text}"
            );
        }
    }

    /// `[global.index]` is the policy of every repository without an `index`
    /// table of its own, which keeps its own.
    #[tokio::test]
    async fn the_global_index_policy_covers_repositories_without_their_own() {
        let policy = |default| PolicyConfig {
            default: Some(default),
            rules: Vec::new(),
        };
        let configs = HashMap::from([
            ("plain".to_string(), repository::Config::default()),
            (
                "own".to_string(),
                repository::Config {
                    index: Some(policy(IndexAction::Skip)),
                    ..repository::Config::default()
                },
            ),
        ]);
        let cache = CacheConfig::Memory.to_backend().unwrap();
        let global = GlobalConfig {
            index: Some(policy(IndexAction::Index)),
            ..GlobalConfig::default()
        };
        let indexes = |resolver: &RepositoryResolver, name: &str| {
            resolver
                .get(name)
                .and_then(|r| r.index.as_ref())
                .is_some_and(|policy| {
                    policy.applies_at_push(&Namespace::try_new(name).unwrap(), &[])
                })
        };
        let resolver = repositories(&configs, &cache, &global).await.unwrap();
        assert!(indexes(&resolver, "plain"), "the global policy applies");
        assert!(!indexes(&resolver, "own"), "a repository's own policy wins");

        let resolver = repositories(&configs, &cache, &GlobalConfig::default())
            .await
            .unwrap();
        assert!(resolver.get("plain").is_some_and(|r| r.index.is_none()));
    }

    #[tokio::test]
    async fn repositories_overlapping_prefixes_fails() {
        let allow = || repository::Config {
            access_policy: Some(PolicyConfig {
                default: Some(AccessMode::Allow),
                ..PolicyConfig::default()
            }),
            ..repository::Config::default()
        };
        let configs = HashMap::from([
            ("team".to_string(), allow()),
            ("team/app".to_string(), allow()),
        ]);
        let cache = CacheConfig::Memory.to_backend().unwrap();
        let result = repositories(&configs, &cache, &GlobalConfig::default()).await;
        assert!(matches!(result, Err(Error::Overlap(_))));
    }
}
