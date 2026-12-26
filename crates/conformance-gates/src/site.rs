//! A store of the rollback gate, and the processes of both versions on it.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs::{create_dir_all, read_dir, read_to_string, write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

use crate::angos::{AngosRunner, ScrubSummary};
use crate::error::{GateError, GateResult, ensure};
use crate::registry::RegistryClient;
use crate::store::{GateStore, require_env, s3_config};

/// `[global]` settings of a maintenance run beside servers nobody talks to,
/// which need not spare what is young.
pub const IDLE: &str = "gc_grace_secs = 0";
const POLL: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(1);

#[derive(Clone, Copy)]
pub enum Version {
    /// 1.14.0, as it was published.
    Former,
    /// The one under test.
    Current,
}

pub struct Site {
    /// The blobs are below `blob/`, the metadata below `meta/`.
    pub store: GateStore,
    /// What every configuration has in common.
    config: String,
    /// What only this version is told of how long a request may take: 1.14 counts
    /// it from the start of a connection, and cuts off the requests after it.
    limits: String,
    former: String,
    current: String,
    /// The configuration and the log of every process, in the order they ran.
    dir: PathBuf,
    runs: AtomicUsize,
}

impl Site {
    /// `request_secs` is the longest a request may take, if not the default.
    pub async fn try_new(
        state_dir: &Path,
        name: &str,
        request_secs: Option<u32>,
    ) -> GateResult<Self> {
        let store = GateStore::below(name)?;
        ensure(store.keys_under("").await?.is_empty(), || {
            format!("an earlier run left its store '{name}'")
        })?;
        let mut config = String::new();
        for (kind, part) in [("blob_store", "blob"), ("metadata_store", "meta")] {
            let place = format!("{name}/{part}");
            if store.is_s3 {
                let s3 = s3_config(&place)?;
                let _ = writeln!(
                    config,
                    "[{kind}.s3]\naccess_key_id = {:?}\nsecret_key = {:?}\nendpoint = {:?}\n\
                     bucket = {:?}\nregion = {:?}\nkey_prefix = {:?}\nmultipart_part_size = \"5MiB\"",
                    s3.access_key_id, s3.secret_key, s3.endpoint, s3.bucket, s3.region, place
                );
                if let Some(secs) = request_secs {
                    let _ = writeln!(config, "operation_timeout_secs = {secs}");
                    let _ = writeln!(config, "presign_ttl_secs = {secs}");
                }
            } else {
                let root = Path::new(&require_env("GATE_DATA_ROOT")?).join(place);
                let _ = writeln!(config, "[{kind}.fs]\nroot_dir = \"{}\"", root.display());
            }
        }
        config.push_str(
            "[repository.\"app\"]\n[global.access_policy]\ndefault = \"allow\"\n[global.index]\n\
             default = \"index\"\n[server]\nbind_address = \"127.0.0.1\"\n",
        );
        let limits = request_secs.map_or_default(|secs| {
            let served = secs - 1;
            format!("query_timeout = {served}\nquery_timeout_grace_period = 1\n")
        });
        let dir = state_dir.join(name);
        create_dir_all(&dir)?;
        Ok(Self {
            store,
            config,
            limits,
            former: require_env("GATE_FORMER_BIN")?,
            current: require_env("GATE_ANGOS_BIN")?,
            dir,
            runs: AtomicUsize::new(0),
        })
    }

    /// A process of `version` with the settings `global`, and where it logs.
    fn process(
        &self,
        version: Version,
        port: u16,
        global: &str,
    ) -> GateResult<(AngosRunner, PathBuf)> {
        let (label, binary, limits) = match version {
            Version::Former => ("former", &self.former, ""),
            Version::Current => ("current", &self.current, self.limits.as_str()),
        };
        let run = self.runs.fetch_add(1, Ordering::Relaxed);
        let config = self.dir.join(format!("{run:02}-{label}.toml"));
        write(
            &config,
            format!("{}{limits}port = {port}\n[global]\n{global}\n", self.config),
        )?;
        let runner =
            AngosRunner::from_binary(binary.clone(), config.to_string_lossy().into_owned());
        Ok((runner, config.with_extension("log")))
    }

    pub async fn serve(&self, version: Version, global: &str) -> GateResult<Server> {
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let (runner, log) = self.process(version, port, global)?;
        let mut process = runner.spawn_server(&log)?;
        let registry = RegistryClient::new(format!("http://127.0.0.1:{port}"));
        let started = Instant::now();
        while !registry
            .get("/v2/")
            .await
            .is_ok_and(|answer| answer.status == StatusCode::OK)
        {
            let may_start = process.try_wait()?.is_none() && started.elapsed() < DEADLINE;
            ensure(may_start, || {
                format!("a server did not start: {}", log.display())
            })?;
            sleep(POLL).await;
        }
        Ok(Server { process, registry })
    }

    pub async fn run(&self, version: Version, global: &str, args: &[&str]) -> GateResult<String> {
        let (runner, log) = self.process(version, 0, global)?;
        runner.run_logged(args, &log).await
    }

    /// Scrubs, which must find nothing strange, corrupt or impossible.
    pub async fn scrub(&self, global: &str) -> GateResult<ScrubSummary> {
        let log = self.run(Version::Current, global, &["scrub"]).await?;
        let summary: ScrubSummary = log.parse()?;
        ensure(
            summary.quarantined + summary.corrupt + summary.failures == 0,
            || format!("a scrub of this version: {summary}"),
        )?;
        Ok(summary)
    }

    /// What a scrub and a prune of 1.14 would do, without what tells two runs
    /// of one history apart.
    pub async fn former_repairs(&self) -> GateResult<BTreeSet<String>> {
        let mut repairs = BTreeSet::new();
        for command in ["scrub", "prune"] {
            let args = [command, "--dry-run"];
            let log = self.run(Version::Former, IDLE, &args).await?;
            for line in log.lines() {
                if let Some((_, repair)) = line.split_once("DRY RUN: would ") {
                    let repair = repair.split('"').next().unwrap_or(repair);
                    repairs.insert(without_ids(repair));
                }
            }
        }
        Ok(repairs)
    }

    /// The logs of the processes so far that hold `text`.
    pub fn logs_with(&self, text: &str) -> GateResult<Vec<PathBuf>> {
        let mut found = Vec::new();
        for entry in read_dir(&self.dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|kind| kind == "log")
                && read_to_string(&path)?.contains(text)
            {
                found.push(path);
            }
        }
        Ok(found)
    }
}

/// `text` without upload ids and the ordinals of tag entries: of each such word
/// only what follows it is left.
fn without_ids(text: &str) -> String {
    text.split_inclusive(|c: char| !c.is_ascii_hexdigit() && c != '-')
        .map(|word| match word.len() {
            // 16 hex digits or a hyphenated UUID, and the character behind it.
            17 | 37 => &word[word.len() - 1..],
            _ => word,
        })
        .collect()
}

pub struct Server {
    process: Child,
    pub registry: RegistryClient,
}

impl Server {
    /// Ends the server as an orchestrator does.
    pub async fn stop(mut self) -> GateResult<()> {
        if let Some(pid) = self.process.id() {
            Command::new("kill").arg(pid.to_string()).status().await?;
        }
        let status = timeout(DEADLINE, self.process.wait())
            .await
            .map_err(|_| GateError::Failure("a server did not stop".to_string()))??;
        ensure(status.success(), || format!("a server ended with {status}"))
    }
}
