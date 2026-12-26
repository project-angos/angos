mod checker;
mod orphan_namespaces;
mod uploads;

use std::sync::Arc;
use std::time::Duration as StdDuration;

use argh::FromArgs;
use chrono::Duration;
use humantime::Duration as HumanDuration;
use tracing::warn;

pub use checker::RetentionChecker;

use crate::command::bootstrap::{self, StoreContext};
use crate::command::maintenance::executor::{Executor, run_sink};
use crate::command::maintenance::{Error, check};
use crate::command::scrub::default_concurrency;
use crate::configuration::Configuration;
use crate::policy::{RetentionPolicy, RetentionPolicyConfig, rules_use_pull_time};

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "prune",
    description = "Enforce retention policies and reclaim aged upload-lifecycle leftovers"
)]
pub struct Options {
    #[argh(switch, short = 'd')]
    /// display only, no actual changes applied
    pub dry_run: bool,
    #[argh(
        option,
        short = 'u',
        default = "HumanDuration::from(StdDuration::from_secs(3600))"
    )]
    /// age window for upload-lifecycle reclamation: upload sessions, orphan S3
    /// multiparts, grant-only blob ownership, and byteless blob-index entries
    /// older than this are removed (default 1h)
    pub uploads: HumanDuration,
    #[argh(option, default = "default_concurrency()")]
    /// number of namespaces, uploads, blobs, or index entries checked concurrently
    /// per sweep; each namespace adds a small fixed fan-out of its own over its
    /// tags and revisions
    pub concurrency: usize,
}

/// Refuses to prune when a retention rule reads pull-time data that is never
/// recorded: with `update_pull_time` disabled such rules match nothing, so
/// enforcing them would delete actively pulled images.
fn ensure_pull_time_rules_are_recorded(config: &Configuration) -> Result<(), Error> {
    if config.global.update_pull_time {
        return Ok(());
    }
    let mut offenders = Vec::new();
    if rules_use_pull_time(&config.global.retention_policy.rules) {
        offenders.push("global".to_string());
    }
    for (name, repository) in &config.repository {
        if rules_use_pull_time(&repository.retention_policy.rules) {
            offenders.push(format!("repository '{name}'"));
        }
    }
    if offenders.is_empty() {
        return Ok(());
    }
    offenders.sort();
    Err(Error::Initialization(format!(
        "retention rules of {} use last_pulled_at or top_pulled but update_pull_time is disabled, \
         so pull times are never recorded and actively pulled images would be deleted; \
         enable update_pull_time or remove those rules",
        offenders.join(", ")
    )))
}

/// The registry-wide retention policy, or `None` when no global rules are
/// configured (per-repository policies still apply).
pub fn global_retention_policy(config: &RetentionPolicyConfig) -> Option<Arc<RetentionPolicy>> {
    if config.rules.is_empty() {
        return None;
    }

    Some(Arc::new(RetentionPolicy::new(config.rules.clone())))
}

/// Applies the retention policies to every namespace, then reclaims aged
/// upload-lifecycle leftovers within the `-u` window.
pub async fn run(options: &Options, config: &Configuration) -> Result<(), Error> {
    ensure_pull_time_rules_are_recorded(config)?;
    let window = Duration::from_std(options.uploads.into())
        .map_err(|e| Error::Initialization(format!("Upload window is invalid: {e}")))?;
    let StoreContext {
        blob_store: blob_backend,
        metadata_store,
        repositories,
    } = bootstrap::maintenance_context(config, options.dry_run).await?;

    let checker = RetentionChecker::new(
        blob_backend.clone(),
        metadata_store.clone(),
        repositories.clone(),
        global_retention_policy(&config.global.retention_policy),
        config.global.listing_read_concurrency,
    );
    let mut registry = None;
    let sink = run_sink(options.dry_run, || {
        let (executor, retention) = Executor::with_run_registry(
            config,
            &blob_backend,
            &metadata_store,
            &repositories,
            "prune",
        )?;
        registry = Some(retention);
        Ok(executor)
    })?;

    check::check_namespaces(
        &metadata_store,
        &checker,
        sink.as_ref(),
        options.concurrency,
    )
    .await?;

    // Orphan-namespace clearing must run first: it cascades the manifest links
    // whose absence then lets the grant sweep revoke. Each sweep is
    // best-effort, so a failure warns and the run continues.
    let sweeps = [
        orphan_namespaces::sweep_orphan_namespaces(
            &metadata_store,
            &repositories,
            config.global.prune_orphan_namespaces,
            sink.as_ref(),
        )
        .await,
        uploads::sweep_upload_sessions(
            &blob_backend,
            &repositories,
            config.global.prune_orphan_namespaces,
            window,
            sink.as_ref(),
            options.concurrency,
        )
        .await,
        uploads::sweep_orphan_multiparts(blob_backend.as_ref(), window, sink.as_ref()).await,
        checker
            .sweep_orphan_grants(
                config.global.prune_orphan_namespaces,
                window,
                sink.as_ref(),
                options.concurrency,
            )
            .await,
        uploads::sweep_byteless_refs(
            &blob_backend,
            &metadata_store,
            window,
            sink.as_ref(),
            options.concurrency,
        )
        .await,
    ];
    for sweep in sweeps {
        if let Err(e) = sweep {
            warn!("prune: sweep failed: {e}");
        }
    }

    // Drains in-flight async webhook deliveries before the process exits.
    if let Some(registry) = registry {
        registry.shutdown().await;
        // Reap the run markers whose process stopped before deleting them.
        metadata_store.gc_reap_expired().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::CelRule;
    use crate::registry::repository;
    use crate::test_fixtures::configuration::minimal_config;

    fn config_with_global_rules(sources: &[&str]) -> Configuration {
        let mut config = minimal_config();
        config.global.retention_policy = RetentionPolicyConfig {
            rules: sources
                .iter()
                .map(|s| CelRule::compile(s).unwrap())
                .collect(),
        };
        config
    }

    #[test]
    fn global_retention_policy_empty_returns_none() {
        let config = RetentionPolicyConfig { rules: vec![] };
        let result = global_retention_policy(&config);

        assert!(result.is_none());
    }

    #[test]
    fn global_retention_policy_with_rules_returns_some() {
        let config = RetentionPolicyConfig {
            rules: vec![CelRule::compile("image.pushed_at > now() - days(30)").unwrap()],
        };
        let result = global_retention_policy(&config);

        assert!(result.is_some());
    }

    #[test]
    fn prune_refuses_global_pull_time_rules_without_update_pull_time() {
        let config = config_with_global_rules(&["top_pulled(5)"]);
        let error = ensure_pull_time_rules_are_recorded(&config).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("update_pull_time"), "message: {message}");
        assert!(message.contains("global"), "message: {message}");
    }

    #[test]
    fn prune_reports_repository_pull_time_rules_without_update_pull_time() {
        let mut config = minimal_config();
        config.repository.insert(
            "team".to_string(),
            repository::Config {
                retention_policy: RetentionPolicyConfig {
                    rules: vec![
                        CelRule::compile("image.last_pulled_at > now() - days(7)").unwrap(),
                    ],
                },
                ..Default::default()
            },
        );
        let error = ensure_pull_time_rules_are_recorded(&config).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("repository 'team'"), "message: {message}");
    }

    #[test]
    fn prune_accepts_pull_time_rules_with_update_pull_time() {
        let mut config = config_with_global_rules(&["top_pulled(5)"]);
        config.global.update_pull_time = true;
        assert!(ensure_pull_time_rules_are_recorded(&config).is_ok());
    }

    #[test]
    fn prune_accepts_push_based_rules_without_update_pull_time() {
        let config =
            config_with_global_rules(&["top_pushed(3)", "image.pushed_at > now() - days(30)"]);
        assert!(ensure_pull_time_rules_are_recorded(&config).is_ok());
    }
}
