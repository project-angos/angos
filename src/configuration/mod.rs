use std::collections::HashMap;
use std::num::NonZeroU64;

use angos_cache::Config as CacheConfig;
use serde::Deserialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use toml::Spanned;
use toml::de::{DeTable, Deserializer as TomlDeserializer};

pub mod base64_string;
mod error;
pub mod global;
pub mod listeners;
pub mod loader;
mod merge;
mod observability;
mod reference;
pub mod regex_pattern;
pub mod registry_storage;
pub mod reloader;
mod server;
pub mod source;
pub mod trusted_proxy;
mod ui;

pub use base64_string::Base64String;
pub use error::Error;

pub use global::GlobalConfig;
pub use observability::ObservabilityConfig;
pub use regex_pattern::RegexPattern;
pub use registry_storage::RegistryStorageConfig;
pub use server::ServerConfig;
pub use trusted_proxy::TrustedProxy;
pub use ui::UiConfig;

#[cfg(test)]
mod tests;

use crate::auth::authenticator::AuthConfig;
use crate::auth::{oidc, webhook};
use crate::configuration::listeners::TlsListenerConfig;
use crate::event_webhook::config::EventWebhookConfig;
use crate::policy::{CelRule, rules_use_pull_time};
use crate::registry::blob_store::BlobStoreConfig;
use crate::registry::metadata_store::DEFAULT_GC_WINDOW_SECS;
use crate::registry::repository;

/// Cross-section validation runs in [`Configuration::from_table`], the one
/// place a file is deserialized, so a loaded `Configuration` is a validated one.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub server: ServerConfig,
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default)]
    pub ui: UiConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    /// Required: a registry with no configured storage would otherwise default
    /// to the filesystem backend rooted at the process working directory.
    pub blob_store: BlobStoreConfig,
    #[serde(default, rename = "metadata_store")]
    pub registry_storage: RegistryStorageConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub repository: HashMap<String, repository::Config>,
    #[serde(default)]
    pub event_webhook: HashMap<String, EventWebhookConfig>,
    #[serde(default)]
    pub observability: Option<ObservabilityConfig>,
    /// `angos scanner`'s section, which the registry skips so both can read one file.
    #[serde(default, rename = "scanner")]
    _scanner: IgnoredAny,
}

impl Configuration {
    pub fn resolve_registry_storage(&self) -> BlobStoreConfig {
        match &self.registry_storage {
            RegistryStorageConfig::Inherit => self.blob_store.clone(),
            RegistryStorageConfig::FS(fs) => BlobStoreConfig::FS(fs.clone()),
            RegistryStorageConfig::S3(s3) => BlobStoreConfig::S3(s3.clone()),
        }
    }

    /// The longest that anything may still take effect after it began: a
    /// request, a download through a presigned URL, or a call to S3, whose
    /// client may send it again until its timeout.
    pub fn request_window_secs(&self) -> NonZeroU64 {
        let (ServerConfig::Insecure(listener)
        | ServerConfig::Tls(TlsListenerConfig { base: listener, .. })) = &self.server;
        let served = listener
            .query_timeout
            .saturating_add(listener.query_timeout_grace_period.get());
        let presigned = match &self.blob_store {
            BlobStoreConfig::S3(s3) => s3.transport.presign_ttl_secs,
            BlobStoreConfig::FS(_) => 0,
        };
        let operation = |store: &BlobStoreConfig| match store {
            BlobStoreConfig::S3(s3) => s3.transport.operation_timeout_secs,
            BlobStoreConfig::FS(_) => 0,
        };
        [
            presigned,
            operation(&self.blob_store),
            operation(&self.resolve_registry_storage()),
        ]
        .into_iter()
        .filter_map(NonZeroU64::new)
        .fold(served, NonZeroU64::max)
    }

    /// How long the collector keeps an unused blob: a day, or how long a request
    /// may run when that is longer.
    pub fn gc_window_secs(&self) -> NonZeroU64 {
        self.request_window_secs().max(DEFAULT_GC_WINDOW_SECS)
    }

    /// Deserialize an already parsed TOML tree. `raw` is the document the tree
    /// came from and restores the source excerpt in error messages; a tree
    /// merged from several documents has no single source and passes `None`.
    pub fn from_table(table: Spanned<DeTable<'_>>, raw: Option<&str>) -> Result<Self, Error> {
        deserialize_table::<Self>(table, raw)?.validate()
    }

    fn validate(self) -> Result<Self, Error> {
        for (name, hook) in &self.event_webhook {
            if hook.events.is_empty() {
                return Err(Error::InvalidFormat(format!(
                    "event_webhook.{name} must have at least one event"
                )));
            }
            // Every delivery carries the token, so whoever read one could sign with it.
            if hook.signing_secret.is_some() && hook.signing_secret == hook.token {
                return Err(Error::InvalidFormat(format!(
                    "event_webhook.{name}.signing_secret must differ from token"
                )));
            }
        }
        validate_ui(&self.ui, &self.auth.oidc)?;
        validate_global(&self.global, &self.auth.webhook, &self.event_webhook)?;
        validate_blob_store(&self.blob_store)?;
        validate_repositories(
            &self.repository,
            &self.auth.webhook,
            &self.event_webhook,
            self.global.scan.is_some(),
        )?;
        validate_image_policies(&self.global, &self.repository)?;
        Ok(self)
    }
}

/// Refuses a scan or index table that decides nothing, and rules reading
/// pull times that are never recorded.
fn validate_image_policies(
    global: &GlobalConfig,
    repositories: &HashMap<String, repository::Config>,
) -> Result<(), Error> {
    // A global scan table needs no decision: without a default it skips.
    let mut tables: Vec<(String, bool, &[CelRule])> = Vec::new();
    if let Some(scan) = &global.scan {
        tables.push(("global.scan".to_string(), true, &scan.policy.rules));
    }
    if let Some(index) = &global.index {
        tables.push(("global.index".to_string(), index.is_set(), &index.rules));
    }
    for (name, repo) in repositories {
        if let Some(scan) = &repo.scan {
            let table = format!("repository.\"{name}\".scan");
            tables.push((table, scan.is_set(), &scan.rules));
        }
        if let Some(index) = &repo.index {
            let table = format!("repository.\"{name}\".index");
            tables.push((table, index.is_set(), &index.rules));
        }
    }
    if let Some((name, _, _)) = tables.iter().find(|(_, is_set, _)| !is_set) {
        return Err(Error::InvalidFormat(format!(
            "{name} sets neither default nor rules"
        )));
    }
    for (name, _, rules) in tables {
        if rules_use_pull_time(rules) && !global.update_pull_time {
            return Err(Error::InvalidFormat(format!(
                "{name}.rules use last_pulled_at or top_pulled but update_pull_time is disabled, \
                 so pull times are never recorded"
            )));
        }
    }
    Ok(())
}

/// Refuses a UI sign-in pointed at an OIDC provider that is not configured,
/// which would otherwise send the browser to an issuer no token is accepted from.
fn validate_ui(ui: &UiConfig, oidc: &HashMap<String, oidc::Config>) -> Result<(), Error> {
    let Some(sign_in) = &ui.oidc else {
        return Ok(());
    };

    if !oidc.contains_key(&sign_in.provider) {
        return Err(Error::InvalidFormat(format!(
            "ui.oidc.provider '{}' has no matching auth.oidc provider",
            sign_in.provider
        )));
    }
    Ok(())
}

fn deserialize_table<T: DeserializeOwned>(
    table: Spanned<DeTable<'_>>,
    raw: Option<&str>,
) -> Result<T, Error> {
    T::deserialize(TomlDeserializer::from(table)).map_err(|mut e| {
        e.set_input(raw);
        Error::InvalidFormat(e.to_string())
    })
}

/// An empty FS root resolves relative to the working directory, in a container
/// the ephemeral layer; the metadata store inherits it, so one check covers both.
fn validate_blob_store(blob_store: &BlobStoreConfig) -> Result<(), Error> {
    let BlobStoreConfig::FS(fs) = blob_store else {
        return Ok(());
    };
    if fs.root_dir.as_os_str().is_empty() {
        return Err(Error::InvalidFormat(
            "blob_store.fs.root_dir must not be empty".to_string(),
        ));
    }
    Ok(())
}

fn validate_global(
    global: &GlobalConfig,
    auth_webhooks: &HashMap<String, webhook::Config>,
    event_webhooks: &HashMap<String, EventWebhookConfig>,
) -> Result<(), Error> {
    // A zero frame size reads nothing, ending every blob body at once rather than failing.
    for (key, size) in [
        ("max_manifest_size", global.max_manifest_size),
        ("max_blob_size", global.max_blob_size),
        ("max_index_size", global.max_index_size),
        ("blob_stream_frame_size", global.blob_stream_frame_size),
    ] {
        if size.as_u64() == 0 {
            return Err(Error::InvalidFormat(format!(
                "global.{key} must be greater than zero"
            )));
        }
    }

    validate_auth_webhook_ref(
        global.authorization_webhook.as_deref(),
        auth_webhooks,
        "referenced globally",
    )?;

    validate_event_webhook_refs(
        &global.event_webhooks,
        event_webhooks,
        "referenced globally",
    )
}

fn validate_repositories(
    repositories: &HashMap<String, repository::Config>,
    auth_webhooks: &HashMap<String, webhook::Config>,
    event_webhooks: &HashMap<String, EventWebhookConfig>,
    scan_configured: bool,
) -> Result<(), Error> {
    for (repo_name, repo) in repositories {
        if repo.scan.is_some() && !scan_configured {
            return Err(Error::InvalidFormat(format!(
                "repository '{repo_name}' has a scan table but [global.scan] is not configured"
            )));
        }
        let context = format!("referenced in '{repo_name}' repository");
        validate_auth_webhook_ref(repo.authorization_webhook_ref(), auth_webhooks, &context)?;
        validate_event_webhook_refs(&repo.event_webhooks, event_webhooks, &context)?;
    }
    Ok(())
}

fn validate_auth_webhook_ref(
    name: Option<&str>,
    known: &HashMap<String, webhook::Config>,
    context: &str,
) -> Result<(), Error> {
    if let Some(name) = name
        && !known.contains_key(name)
    {
        return Err(Error::InvalidFormat(format!(
            "Webhook '{name}' not found ({context})"
        )));
    }
    Ok(())
}

fn validate_event_webhook_refs(
    refs: &[String],
    known: &HashMap<String, EventWebhookConfig>,
    context: &str,
) -> Result<(), Error> {
    for name in refs {
        if !known.contains_key(name) {
            return Err(Error::InvalidFormat(format!(
                "Event webhook '{name}' not found ({context})"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod metadata_resolver_tests {
    use std::path::PathBuf;

    use crate::registry::blob_store::BlobStoreConfig;
    use crate::test_fixtures::configuration::parse_config;

    #[test]
    fn test_inherit_resolves_to_fs_from_fs_blob_store() {
        let config_str = r#"
        [server]
        bind_address = "0.0.0.0"

        [blob_store.fs]
        root_dir = "/data/blobs"
        sync_to_disk = true
        "#;

        let config = parse_config(config_str).unwrap();
        let BlobStoreConfig::FS(fs_config) = config.resolve_registry_storage() else {
            panic!("expected FS storage config from Inherit");
        };
        assert_eq!(fs_config.root_dir, PathBuf::from("/data/blobs"));
        assert!(fs_config.sync_to_disk);
    }

    #[test]
    fn test_explicit_fs_config_is_not_overridden_by_s3_blob_store() {
        let config_str = r#"
        [server]
        bind_address = "0.0.0.0"

        [blob_store.s3]
        bucket = "blob-bucket"
        region = "us-east-1"
        endpoint = "https://s3.example.com"
        access_key_id = "blob-key"
        secret_key = "blob-secret"

        [metadata_store.fs]
        root_dir = "/custom/metadata"
        "#;

        let config = parse_config(config_str).unwrap();
        let BlobStoreConfig::FS(fs_config) = config.resolve_registry_storage() else {
            panic!("expected explicit FS storage config");
        };
        assert_eq!(fs_config.root_dir, PathBuf::from("/custom/metadata"));
    }
}
