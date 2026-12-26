//! `angos reconcile scan`: enqueues a scan job for every image manifest of a
//! scanning repository that its scan policy finds due, judged by the rules
//! with its newest report's time, or for every one with `--force`. The
//! running server or a worker drains the jobs. Nothing runs this pass on its
//! own: a `CronJob` or a timer schedules it, as for `prune`.

use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;

use argh::FromArgs;
use async_trait::async_trait;
use chrono::Utc;
use futures_util::StreamExt;
use tracing::info;

use angos_oci::Namespace;

use crate::command::bootstrap::{self, StoreContext};
use crate::command::maintenance::Error;
use crate::command::maintenance::action::{Action, JobAction};
use crate::command::maintenance::check::{self, NamespaceChecker};
use crate::command::maintenance::executor::{ActionSink, Executor, run_job_store, run_sink};
use crate::command::maintenance::tags::Rankings;
use crate::command::scrub::default_concurrency;
use crate::configuration::Configuration;
use crate::registry::blob_store::BlobStore;
use crate::registry::manifest::read_manifest;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository_resolver::RepositoryResolver;
use crate::scan::{ScanImagePayload, scan_reports};

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "scan",
    description = "Enqueue scans for the images the scan policies find due, or for every image with --force"
)]
pub struct Options {
    #[argh(switch, short = 'd')]
    /// display only, no actual changes applied
    pub dry_run: bool,
    #[argh(switch)]
    /// scan every image again, reports or not
    pub force: bool,
    #[argh(option, default = "default_concurrency()")]
    /// number of namespaces checked concurrently; each adds a small fixed
    /// tag-read fan-out of its own when a policy has rules
    pub concurrency: usize,
}

/// Enqueues one scan per image manifest of a scanning repository that its
/// scan policy finds due, its newest report's time as `image.scanned_at`;
/// `force` enqueues every image with a fresh report forced.
pub struct ScanChecker {
    pub blob_store: Arc<BlobStore>,
    pub metadata_store: Arc<MetadataStore>,
    pub resolver: Arc<RepositoryResolver>,
    pub read_concurrency: NonZeroUsize,
    pub force: bool,
}

#[async_trait]
impl NamespaceChecker for ScanChecker {
    async fn check(&self, namespace: &Namespace, sink: &dyn ActionSink) -> Result<(), Error> {
        let Some(policy) = self
            .resolver
            .resolve(namespace)
            .and_then(|repository| repository.scan.as_ref())
        else {
            return Ok(());
        };
        // Only the rules read the tags, so a policy without any skips them.
        let rankings = if policy.has_rules() && !self.force {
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
            if !manifest.is_plain_image() {
                continue;
            }
            let payload = ScanImagePayload {
                namespace: namespace.clone(),
                digest: digest.clone(),
                force: self.force,
                reported_before: None,
            };
            if self.force {
                sink.apply(Action::Job(JobAction::EnqueueScan(payload)))
                    .await?;
                continue;
            }
            // Taken before the reports are read, so a report attached from
            // here on is created after it and the handler sees the push it
            // came from.
            let now = Utc::now();
            let reports = scan_reports(
                &self.metadata_store,
                namespace,
                &digest,
                self.read_concurrency,
            )
            .await?;
            let newest = reports.first();
            let scanned_at = newest
                .and_then(|report| report.created)
                .map_or(0, |created| created.timestamp().max(0));
            if rankings
                .applies(policy, &self.metadata_store, namespace, &digest, scanned_at)
                .await?
            {
                sink.apply(Action::Job(JobAction::EnqueueScan(ScanImagePayload {
                    reported_before: newest.map(|_| now),
                    ..payload
                })))
                .await?;
            }
        }
        Ok(())
    }
}

pub async fn run(options: &Options, config: &Configuration) -> Result<(), Error> {
    let StoreContext {
        blob_store,
        metadata_store,
        repositories,
    } = bootstrap::maintenance_context(config, options.dry_run).await?;
    let checker = ScanChecker {
        blob_store: blob_store.clone(),
        metadata_store: metadata_store.clone(),
        resolver: repositories,
        read_concurrency: config.global.listing_read_concurrency,
        force: options.force,
    };
    let sink = run_sink(options.dry_run, || {
        Ok(Executor::new(
            blob_store,
            metadata_store.clone(),
            run_job_store(&metadata_store, "reconcile"),
            None,
        ))
    })?;
    check::check_namespaces(
        &metadata_store,
        &checker,
        sink.as_ref(),
        options.concurrency,
    )
    .await?;
    info!("Scan reconciliation complete; the server or a worker drains the enqueued jobs");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use chrono::{DateTime, TimeDelta, Utc};

    use angos_oci::{Digest, Namespace};

    use super::ScanChecker;
    use crate::command::maintenance::action::{Action, JobAction};
    use crate::command::maintenance::check::{self, NamespaceChecker};
    use crate::command::maintenance::executor::Executor;
    use crate::jobs::Queue;
    use crate::jobs::store::{ClaimMode, JobStore};
    use crate::policy::{CelRule, ImagePolicy, PolicyConfig};
    use crate::registry::Repository;
    use crate::registry::pagination::LISTING_READ_CONCURRENCY;
    use crate::registry::test_utils::{
        EVERY_LAYOUT, FsTestStack, angos_report, fs_test_stack, fs_test_stack_in,
        repository_with_replication, seed_manifest, single_repo_resolver,
    };
    use crate::scan::{ScanAction, ScanImagePayload};

    /// A repository scanning under `default` and `rules`.
    fn scanning_repository(default: Option<ScanAction>, rules: &[&str]) -> Repository {
        let mut repository = repository_with_replication("apps", Vec::new());
        repository.scan = Some(ImagePolicy::new(&PolicyConfig {
            default,
            rules: rules.iter().map(|r| CelRule::compile(r).unwrap()).collect(),
        }));
        repository
    }

    /// Records a report angos attached to `image` at `created`, the way the
    /// checker reads one: as the referrer record's descriptor.
    async fn seed_report(
        stack: &FsTestStack,
        namespace: &Namespace,
        image: &Digest,
        created: DateTime<Utc>,
    ) -> Digest {
        let (_, descriptor) = angos_report(image, &created.to_rfc3339());
        stack
            .metadata_store
            .put_referrer(namespace, image, &descriptor.digest, Some(&descriptor))
            .await
            .unwrap();
        descriptor.digest
    }

    /// An image without the copy of its manifest that only 1.14 needs.
    async fn seed_image(stack: &FsTestStack, namespace: &Namespace) -> Digest {
        let (image, _, _) =
            seed_manifest(&stack.blob_store, &stack.metadata_store, namespace).await;
        // Only 1.14 needs this copy of the manifest: its record holds the body.
        stack.blob_store.delete_blob(&image).await.unwrap();
        image
    }

    fn build_checker(stack: &FsTestStack, repository: Repository, force: bool) -> ScanChecker {
        ScanChecker {
            blob_store: stack.blob_store.clone(),
            metadata_store: stack.metadata_store.clone(),
            resolver: single_repo_resolver("apps", repository),
            read_concurrency: LISTING_READ_CONCURRENCY,
            force,
        }
    }

    async fn enqueued(checker: &ScanChecker, namespace: &Namespace) -> Vec<ScanImagePayload> {
        let sink = Mutex::new(Vec::new());
        checker.check(namespace, &sink).await.unwrap();
        sink.into_inner()
            .unwrap()
            .into_iter()
            .filter_map(|action| match action {
                Action::Job(JobAction::EnqueueScan(scan)) => Some(scan),
                _ => None,
            })
            .collect()
    }

    /// A scanning default enqueues an unreported image without a cutoff; a
    /// repository without a scan policy enqueues nothing even forced.
    #[tokio::test]
    async fn the_default_decides_an_unreported_image() {
        for layout in EVERY_LAYOUT {
            let stack = fs_test_stack_in(*layout).await;
            let namespace = Namespace::try_new("apps/web").unwrap();
            let image = seed_image(&stack, &namespace).await;

            let checker = build_checker(
                &stack,
                scanning_repository(Some(ScanAction::Scan), &[]),
                false,
            );
            let scans = enqueued(&checker, &namespace).await;
            assert_eq!(scans.len(), 1);
            assert_eq!(scans[0].digest, image);
            assert!(!scans[0].force);
            assert_eq!(scans[0].reported_before, None);

            let checker = build_checker(&stack, scanning_repository(None, &[]), false);
            assert!(
                enqueued(&checker, &namespace).await.is_empty(),
                "no default is skip"
            );
            let checker = build_checker(
                &stack,
                repository_with_replication("apps", Vec::new()),
                true,
            );
            let jobs = enqueued(&checker, &namespace).await;
            assert!(jobs.is_empty(), "{jobs:?}");
        }
    }

    /// A reported image is enqueued when the rules find its newest report
    /// due, with the run's time as `reported_before`; forced, it is enqueued
    /// whatever the policy says.
    #[tokio::test]
    async fn the_rules_decide_when_a_reported_image_is_scanned_again() {
        let stack = fs_test_stack();
        let namespace = Namespace::try_new("apps/web").unwrap();
        let image = seed_image(&stack, &namespace).await;
        seed_report(&stack, &namespace, &image, Utc::now() - TimeDelta::hours(3)).await;
        let due = || scanning_repository(None, &["image.scanned_at < now() - hours(2)"]);

        let checker = build_checker(&stack, scanning_repository(None, &[]), true);
        let scans = enqueued(&checker, &namespace).await;
        assert_eq!(scans.len(), 1);
        assert!(scans[0].force && scans[0].reported_before.is_none());

        let before = Utc::now();
        let checker = build_checker(&stack, due(), false);
        let scans = enqueued(&checker, &namespace).await;
        assert_eq!(scans.len(), 1);
        assert_eq!(scans[0].digest, image);
        assert!(!scans[0].force);
        let cutoff = scans[0].reported_before.expect("the run's time");
        assert!(cutoff >= before && cutoff <= Utc::now());

        seed_report(&stack, &namespace, &image, Utc::now()).await;
        let checker = build_checker(&stack, due(), false);
        assert!(
            enqueued(&checker, &namespace).await.is_empty(),
            "the newest report is not yet due"
        );
        let checker = build_checker(
            &stack,
            scanning_repository(Some(ScanAction::Scan), &[]),
            false,
        );
        assert_eq!(
            enqueued(&checker, &namespace).await.len(),
            1,
            "a scanning default without rules scans again on every run"
        );
    }

    /// The rules see the image's tags, so a rule can pick which due images
    /// are scanned again.
    #[tokio::test]
    async fn rules_select_by_tag() {
        let stack = fs_test_stack();
        let namespace = Namespace::try_new("apps/web").unwrap();
        let image = seed_image(&stack, &namespace).await;
        seed_report(&stack, &namespace, &image, Utc::now() - TimeDelta::days(2)).await;

        for (tag, expected) in [("v2", 0), ("v1", 1)] {
            let rule = format!("image.tag == '{tag}' && image.scanned_at < now() - days(1)");
            let checker = build_checker(&stack, scanning_repository(None, &[&rule]), false);
            assert_eq!(
                enqueued(&checker, &namespace).await.len(),
                expected,
                "{tag}"
            );
        }
    }

    /// A walk over the namespaces lands the due scans on the queue, and a
    /// second walk coalesces on the image.
    #[tokio::test]
    async fn a_walk_enqueues_the_due_scans_once() {
        let stack = fs_test_stack();
        let namespace = Namespace::try_new("apps/web").unwrap();
        let image = seed_image(&stack, &namespace).await;
        stack.metadata_store.index_namespace(&namespace).await;
        seed_report(&stack, &namespace, &image, Utc::now() - TimeDelta::days(2)).await;
        let job_store = Arc::new(JobStore::new(
            &stack.metadata_store,
            "reconcile-test",
            ClaimMode::Atomic,
        ));
        let executor = Executor::new(
            stack.blob_store.clone(),
            stack.metadata_store.clone(),
            job_store.clone(),
            None,
        );
        let checker = build_checker(
            &stack,
            scanning_repository(None, &["image.scanned_at < now() - days(1)"]),
            false,
        );

        for _ in 0..2 {
            check::check_namespaces(&stack.metadata_store, &checker, &executor, 1)
                .await
                .unwrap();
            assert_eq!(job_store.count_pending(Queue::Scan, 0).await.unwrap(), 1);
        }
    }
}
