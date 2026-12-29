use std::collections::{BTreeSet, HashSet};
use std::ffi::{OsStr, OsString};
use std::future::pending;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angos_backoff::Backoff;
use angos_kubernetes_client::{Client, Connection};
use async_trait::async_trait;
use notify::{
    Event, EventKind, RecommendedWatcher, RecursiveMode, Result as NotifyResult, Watcher,
    recommended_watcher,
};
use tokio::select;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::mpsc::{Sender, channel};
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::configuration::Configuration;
use crate::configuration::loader::{Loader, Watch};

/// How long a change waits for the rest of its burst: an editor's save, or
/// `kubectl apply` updating several objects one after the other.
const SETTLE: Duration = Duration::from_secs(1);
/// A failed reload is retried until one succeeds: the change that caused it
/// may be fixed by a later one to an object that is not watched yet.
const RETRY: Backoff = Backoff::exponential(Duration::from_secs(1), Duration::from_mins(1));

#[async_trait]
pub trait ConfigNotifier: Send + Sync {
    /// Apply `config`, reporting whether it took effect.
    async fn notify_config_change(&self, config: &Configuration) -> bool;
}

/// Reloads the configuration whenever a file or Kubernetes object it was read
/// from changes, or the process receives `SIGHUP`, and hands each one to
/// `notifier`. A reload that fails keeps the previous configuration in effect.
pub async fn reload_on_change(
    loader: Loader,
    watches: Vec<Watch>,
    notifier: Arc<dyn ConfigNotifier>,
) {
    let (changed, mut signals) = channel(1);
    let mut _watch_tasks = start_watchers(&loader.connection, &watches, &changed);
    #[cfg(unix)]
    let mut hangup = signal(SignalKind::hangup())
        .inspect_err(|e| warn!("Failed to register the SIGHUP handler: {e}"))
        .ok();
    #[cfg(not(unix))]
    let mut hangup = None;
    let mut failures: Option<u32> = None;
    loop {
        let retry = failures.map(|attempt| RETRY.delay(attempt));
        select! {
            Some(()) = signals.recv() => {
                sleep(SETTLE).await;
                let _ = signals.try_recv();
                info!("Configuration source changed, reloading");
            }
            () = hangup_received(&mut hangup) => info!("SIGHUP received, reloading the configuration"),
            () = sleep(retry.unwrap_or_default()), if retry.is_some() => {}
        }

        let applied = match loader.load().await {
            Ok(snapshot) if notifier.notify_config_change(&snapshot.configuration).await => {
                _watch_tasks = start_watchers(&loader.connection, &snapshot.watches, &changed);
                true
            }
            Ok(_) => false,
            Err(e) => {
                warn!("Failed to reload the configuration: {e}");
                false
            }
        };
        if applied {
            info!("Configuration reloaded");
            failures = None;
        } else {
            let attempt = failures.map_or(0, |attempt| attempt.saturating_add(1));
            warn!(
                "Keeping the previous configuration, retrying in {:?}",
                RETRY.delay(attempt)
            );
            failures = Some(attempt);
        }
    }
}

/// Dropping the returned set stops its watches.
fn start_watchers(connection: &Connection, watches: &[Watch], changed: &Sender<()>) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    let files: Vec<&Path> = watches
        .iter()
        .filter_map(|watch| match watch {
            Watch::File(path) => Some(path.as_path()),
            Watch::Kubernetes { .. } => None,
        })
        .collect();
    if let Some(watcher) = watch_files(&files, changed) {
        // The task owns the watcher, so dropping the set stops it too.
        tasks.spawn(async move {
            let _watcher = watcher;
            pending::<()>().await;
        });
    }
    if !watches
        .iter()
        .any(|watch| matches!(watch, Watch::Kubernetes { .. }))
    {
        return tasks;
    }
    let client = match Client::try_new(connection) {
        Ok(client) => client,
        Err(e) => {
            error!("Cannot watch the Kubernetes configuration sources: {e}");
            return tasks;
        }
    };
    for watch in watches {
        let Watch::Kubernetes {
            query,
            resource_version,
        } = watch.clone()
        else {
            continue;
        };
        let client = client.clone();
        let changed = changed.clone();
        tasks.spawn(async move {
            client
                .watch_changes(&query, resource_version, &changed)
                .await;
        });
    }
    tasks
}

/// Watches the directory of each file: an editor's atomic save and a mounted
/// `ConfigMap`'s `..data` symlink swap replace a file rather than write it.
fn watch_files(files: &[&Path], changed: &Sender<()>) -> Option<RecommendedWatcher> {
    if files.is_empty() {
        return None;
    }
    let names: HashSet<OsString> = files
        .iter()
        .filter_map(|file| file.file_name())
        .chain([OsStr::new("..data")])
        .map(OsStr::to_os_string)
        .collect();
    let changed = changed.clone();
    let handler = move |event: NotifyResult<Event>| match event {
        Ok(event) => {
            let relevant = matches!(
                event.kind,
                EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
            ) && event
                .paths
                .iter()
                .any(|path| path.file_name().is_some_and(|name| names.contains(name)));
            if relevant {
                let _ = changed.try_send(());
            }
        }
        Err(e) => warn!("Configuration file watch failed: {e}"),
    };
    let mut watcher = recommended_watcher(handler)
        .inspect_err(|e| error!("Cannot watch the configuration files: {e}"))
        .ok()?;
    let directories: BTreeSet<&Path> = files
        .iter()
        .map(|file| match file.parent() {
            Some(directory) if !directory.as_os_str().is_empty() => directory,
            _ => Path::new("."),
        })
        .collect();
    for directory in directories {
        if let Err(e) = watcher.watch(directory, RecursiveMode::NonRecursive) {
            error!("Cannot watch {}: {e}", directory.display());
        }
    }
    Some(watcher)
}

#[cfg(unix)]
async fn hangup_received(hangup: &mut Option<Signal>) {
    if let Some(hangup) = hangup
        && hangup.recv().await.is_some()
    {
        return;
    }
    pending::<()>().await;
}

#[cfg(not(unix))]
async fn hangup_received(_hangup: &mut Option<()>) {
    pending().await
}

#[cfg(test)]
mod tests;
