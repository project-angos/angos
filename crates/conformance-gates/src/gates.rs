use std::env;
use std::fs::{canonicalize, read_to_string, write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures_util::stream::{self, TryStreamExt};
use reqwest::StatusCode;
use tokio::time::sleep;

use crate::angos::{AngosRunner, ScrubSummary};
use crate::error::{GateError, GateResult, ensure};
use crate::in_place;
use crate::registry::RegistryClient;
use crate::seed::{
    EXPECTED_CORRUPT, EXPECTED_FAILURES_RUN1, EXPECTED_MIN_REPAIRS, EXPECTED_QUARANTINED, GATE_NS,
    GATE_TAG, GATE2_NS, ORPHAN_FAILED_JOB_KEY, ORPHAN_PENDING_JOB_KEY, Probes, seed_defects,
};
use crate::store::{GateStore, LAYOUT_KEY, Snapshot, sha256_hex, snapshot_diff, write_snapshot};

/// A healthy-store walk must see at least this many keys, or the listing is
/// broken and the zero-action result is vacuous.
const HEALTHY_WALK_FLOOR: u64 = 100;
/// Minimum manifests the full-catalog digest audit must cover.
const AUDIT_FLOOR: usize = 50;
/// A cascading repair must converge within this many scrub runs.
const FIXPOINT_MAX_RUNS: u32 = 5;
/// How many offending keys a diff-based failure message lists.
const DIFF_REPORT_LIMIT: usize = 20;
/// Pause before the aggressive `prune -u 1s` run, pushing the freshly seeded
/// age-gated fodder past the 1 second window.
pub const SWEEP_AGE_PAUSE: Duration = Duration::from_secs(2);
/// Mid-walk kills the chaos gate requires.
const CHAOS_ROUNDS: u16 = 3;
/// Round N is killed once N steps of its backlog are quarantined, so the walk
/// dies at a different point every time.
const CHAOS_KILL_STEP: u16 = 50;
/// Unknown keys a chaos round seeds for the scrub to be quarantining when it
/// is killed, more than the last round's share. Doubled, up to the maximum,
/// each time a scrub outruns its kill, as one does over a fast store.
const CHAOS_BACKLOG: usize = 250;
const CHAOS_MAX_BACKLOG: usize = 32_000;
const CHAOS_SEED_CONCURRENCY: usize = 32;
const CHAOS_POLL: Duration = Duration::from_millis(5);
/// How long the server may take to end the uploads of the gates and look at
/// what they brought, which takes it five to six of its longest requests. The
/// rest is for a slow machine.
const SETTLE_DEADLINE: Duration = Duration::from_mins(5);
const SETTLE_PAUSE: Duration = Duration::from_secs(1);
/// Images the populate helper pushes; enough to clear every gate floor.
pub const DEFAULT_POPULATE_IMAGES: usize = 60;

/// How the store under test keeps its blobs.
#[derive(Clone, Copy, PartialEq)]
pub enum BlobLayout {
    Former,
    InPlace,
}

impl BlobLayout {
    pub fn from_env() -> GateResult<Self> {
        match env::var("GATE_LAYOUT").as_deref() {
            Err(_) | Ok("former") => Ok(Self::Former),
            Ok("in-place") => Ok(Self::InPlace),
            Ok(other) => Err(GateError::Environment(format!(
                "GATE_LAYOUT '{other}' is not former or in-place"
            ))),
        }
    }
}

/// Everything a gate needs: byte-level store access, the registry API, the
/// angos CLI under test, and a state directory for failure forensics.
pub struct GateContext {
    pub store: GateStore,
    pub registry: RegistryClient,
    pub runner: AngosRunner,
    pub state_dir: PathBuf,
    pub layout: BlobLayout,
}

impl GateContext {
    /// Requires the layout the gates are told of.
    pub async fn check_layout(&self) -> GateResult<()> {
        let switched = self.store.exists(LAYOUT_KEY).await?;
        ensure(switched == (self.layout == BlobLayout::InPlace), || {
            "the store has another layout than GATE_LAYOUT says".to_string()
        })
    }

    /// Waits until the server's collector has nothing to do for an hour, so that
    /// what changes next is the gate's doing. A store of the former layout has
    /// no such collector.
    pub async fn settle(&self) -> GateResult<()> {
        self.check_layout().await?;
        if self.layout == BlobLayout::Former {
            return Ok(());
        }
        let started = Instant::now();
        loop {
            let busy = self.store.collector_backlog().await?;
            if busy.is_empty() {
                return Ok(());
            }
            ensure(started.elapsed() < SETTLE_DEADLINE, || {
                format!("the collector never came to rest:\n{}", report_keys(&busy))
            })?;
            sleep(SETTLE_PAUSE).await;
        }
    }

    pub async fn scrub_logged(&self, log_name: &str) -> GateResult<ScrubSummary> {
        let output = self
            .runner
            .run_logged(&["scrub"], &self.state_dir.join(log_name))
            .await?;
        output.parse()
    }

    /// Scrubs until a run acts on nothing, `runs` being the scrub runs so far.
    async fn scrub_to_fixpoint(&self, log_name: &str, mut runs: u32) -> GateResult<u32> {
        loop {
            let summary = self.scrub_logged(log_name).await?;
            runs += 1;
            if summary.is_all_zero() {
                return Ok(runs);
            }
            ensure(runs < FIXPOINT_MAX_RUNS, || {
                format!("no fixpoint after {runs} runs ({log_name})")
            })?;
        }
    }

    pub async fn snapshot_to(&self, name: &str) -> GateResult<Snapshot> {
        let snap = self.store.snapshot().await?;
        write_snapshot(&self.state_dir.join(name), &snap)?;
        Ok(snap)
    }
}

/// Dry-run purity (snapshot-identical), zero-action floors, scrub and prune
/// sweep proofs, real-run byte-identity outside engine prefixes, and a
/// full-catalog digest audit.
pub async fn healthy(ctx: &GateContext) -> GateResult<()> {
    ctx.settle().await?;
    // A healthy store carries no quarantined leftovers: anything under
    // `_lost_and_found/` means an earlier walk met data it could not place
    // and nobody looked.
    let quarantined = ctx.store.keys_under("_lost_and_found/").await?;
    ensure(quarantined.is_empty(), || {
        format!(
            "the store carries quarantined keys:\n{}",
            report_keys(&quarantined)
        )
    })?;

    let before_dry = ctx.snapshot_to("snap-before-dry").await?;
    let dry_output = ctx
        .runner
        .run_logged(
            &["scrub", "--dry-run"],
            &ctx.state_dir.join("scrub-dry.log"),
        )
        .await?;
    let prune_dry = ctx
        .runner
        .run_logged(
            &["prune", "--dry-run"],
            &ctx.state_dir.join("prune-dry.log"),
        )
        .await?;
    let after_dry = ctx.snapshot_to("snap-after-dry").await?;
    let dry_diff = snapshot_diff(&before_dry, &after_dry);
    ensure(dry_diff.is_empty(), || {
        format!("a dry run modified the store:\n{}", report_keys(&dry_diff))
    })?;

    let summary: ScrubSummary = dry_output.parse()?;
    println!("{summary}");
    ensure(summary.is_all_zero(), || {
        "dry-run scrub proposed changes on a healthy store".to_string()
    })?;
    ensure(summary.walked >= HEALTHY_WALK_FLOOR, || {
        format!(
            "walk saw only {} keys; the listing is broken",
            summary.walked
        )
    })?;

    for proof in [
        "found 0 orphan pending and 0 orphan dead-lettered replication",
        "found 0 orphan pending and 0 orphan dead-lettered cache",
    ] {
        ensure(dry_output.contains(proof), || {
            format!("scrub sweep proof missing from dry-run log: '{proof}'")
        })?;
    }

    ensure(!prune_dry.contains("DRY RUN: would"), || {
        "prune proposed actions on a healthy store".to_string()
    })?;
    ensure(
        prune_dry.contains("prune: found 0 orphan multipart"),
        || "prune sweep proof missing from dry-run log".to_string(),
    )?;

    // A real scrub on a healthy store must leave it byte-identical.
    let real = ctx.scrub_logged("scrub-real.log").await?;
    println!("{real}");
    ensure(real.is_all_zero(), || {
        "real scrub acted on a healthy store".to_string()
    })?;
    let after_real = ctx.snapshot_to("snap-after-real").await?;
    let modified = snapshot_diff(&after_dry, &after_real);
    ensure(modified.is_empty(), || {
        format!(
            "a healthy-store scrub modified keys:\n{}",
            report_keys(&modified)
        )
    })?;

    ctx.registry.audit_digests(AUDIT_FLOOR).await?;
    println!(
        "GATE healthy: PASS (walked {}, dry-run byte-pure, real run byte-identical)",
        real.walked
    );
    Ok(())
}

/// Full defect matrix: pinned per-class counters on the first run, fixpoint
/// within bounded runs, per-artifact end states, blast-radius snapshot diff,
/// decoy survival, and the prune window pin.
pub async fn corruption(ctx: &GateContext) -> GateResult<()> {
    if ctx.layout == BlobLayout::InPlace {
        return in_place::corruption(ctx).await;
    }
    ctx.check_layout().await?;
    let baseline = ctx.snapshot_to("snap-baseline").await?;

    let probes = seed_defects(&ctx.store, &ctx.registry).await?;
    write(
        ctx.state_dir.join("probes.json"),
        serde_json::to_vec_pretty(&probes)?,
    )?;

    pin_first_run(ctx, EXPECTED_CORRUPT).await?;
    pin_repairs(ctx, &probes, &baseline).await?;
    pin_prune_window(ctx, &probes).await?;

    // The quarantine's contents were verified above; empty it like the
    // operator would, then require the store to still converge with no
    // actions at all.
    ctx.store.objects.delete_prefix("_lost_and_found").await?;
    let post_cleanup = ctx.scrub_logged("scrub-post-cleanup.log").await?;
    ensure(post_cleanup.is_all_zero(), || {
        format!("store did not stay converged after the prune sweeps: {post_cleanup}")
    })?;

    audit_catches(ctx, &probes.gate_layer_data()).await?;
    println!(
        "GATE corruption: PASS (counters pinned, {} end-states verified, blast radius clean, \
         decoys alive, prune sweeps pinned both sides of the window, audit teeth proven)",
        probes.gone_keys().len()
    );
    Ok(())
}

/// Audit self-test: the digest audit must actually detect corruption, or
/// every audit pass in these gates is vacuous. Corrupts one tagged layer at
/// `layer_key`, expects the audit to fail, restores, expects it to pass.
pub async fn audit_catches(ctx: &GateContext, layer_key: &str) -> GateResult<()> {
    let original = ctx.store.body(layer_key).await?.ok_or_else(|| {
        GateError::Failure("gate layer bytes missing before the audit self-test".into())
    })?;
    ctx.store
        .objects
        .put(layer_key, Bytes::from_static(b"corrupted layer bytes"))
        .await?;
    ensure(ctx.registry.audit_digests(1).await.is_err(), || {
        "the digest audit failed to detect corrupted layer bytes".to_string()
    })?;
    ctx.store
        .objects
        .put(layer_key, Bytes::from(original))
        .await?;
    ctx.registry.audit_digests(AUDIT_FLOOR).await
}

/// Run 1: every independent defect class must be counted exactly, and the
/// always-on job sweep must reap exactly the two config orphans.
pub async fn pin_first_run(ctx: &GateContext, expected_corrupt: u64) -> GateResult<()> {
    let run1_log = ctx
        .runner
        .run_logged(&["scrub"], &ctx.state_dir.join("scrub-1.log"))
        .await?;
    let run1: ScrubSummary = run1_log.parse()?;
    println!("{run1}");
    for (what, actual, expected) in [
        ("quarantined", run1.quarantined, EXPECTED_QUARANTINED),
        ("corrupt-deleted", run1.corrupt, expected_corrupt),
        ("failures", run1.failures, EXPECTED_FAILURES_RUN1),
    ] {
        ensure(actual == expected, || {
            format!("run 1 {what} {actual}, expected {expected}")
        })?;
    }
    ensure(run1.repairs >= EXPECTED_MIN_REPAIRS, || {
        format!(
            "run 1 repairs {}, expected at least {EXPECTED_MIN_REPAIRS}",
            run1.repairs
        )
    })?;

    // The always-on job sweep must have classified and reaped exactly the two
    // config orphans on the first run.
    for proof in [
        "found 1 orphan pending and 0 orphan dead-lettered replication",
        "found 0 orphan pending and 1 orphan dead-lettered cache",
    ] {
        ensure(run1_log.contains(proof), || {
            format!("scrub job sweep proof missing: '{proof}'")
        })?;
    }
    for (key, what) in [
        (ORPHAN_PENDING_JOB_KEY, "config-orphan pending job"),
        (ORPHAN_FAILED_JOB_KEY, "config-orphan dead letter"),
    ] {
        ensure(!ctx.store.exists(key).await?, || {
            format!("{what} survived the always-on scrub sweep")
        })?;
    }
    Ok(())
}

/// Fixpoint within bounded runs, per-artifact end states, blast-radius
/// snapshot diff, decoy survival, and both gate images still pullable.
async fn pin_repairs(ctx: &GateContext, probes: &Probes, baseline: &Snapshot) -> GateResult<()> {
    // Cascading repairs (a recreated link derives more state) must reach a
    // fixpoint within a bounded number of runs.
    let attempts = ctx.scrub_to_fixpoint("scrub-fix.log", 1).await?;
    println!("fixpoint after {attempts} runs");

    for link in probes.recreated_links() {
        ensure(ctx.store.exists(&link).await?, || {
            format!("link not recreated: {link}")
        })?;
    }
    for gone in probes.gone_keys() {
        ensure(!ctx.store.exists(&gone).await?, || {
            format!("defect artifact survived: {gone}")
        })?;
    }
    pin_quarantine(ctx, probes).await?;
    // Gate2's pin on the shared config blob is its per-referrer reference
    // entry, which a repair run must leave in place.
    ensure(
        ctx.store.exists(&probes.gate2_config_ref_entry()).await?,
        || "gate2's per-referrer config entry is missing".to_string(),
    )?;
    // Ownership boundary: scrub must have left every age-gated and
    // config-relative artifact for prune, all the way through the fixpoint.
    for (key, what) in probes.age_gated() {
        ensure(ctx.store.exists(&key).await?, || {
            format!("scrub crossed into prune's domain: {what} gone ({key})")
        })?;
    }
    if probes.multipart_seeded {
        ensure(ctx.store.multipart_count().await? >= 1, || {
            "scrub crossed into prune's domain: orphan multipart gone".to_string()
        })?;
    }

    // Blast radius: the diff against the pre-seed baseline may only touch
    // the seeded prefixes; anything else means scrub damaged innocent data.
    let after_repair = ctx.snapshot_to("snap-after-repair").await?;
    ensure_within(
        snapshot_diff(baseline, &after_repair),
        &probes.blast_prefixes(),
    )?;

    // Decoy survival: the fresh in-flight upload session must still be alive.
    let decoy = ctx
        .registry
        .upload_status(&probes.decoy_upload_path)
        .await?;
    ensure(decoy == StatusCode::NO_CONTENT, || {
        format!("decoy in-flight upload was damaged (status {decoy})")
    })?;

    pin_served(ctx, probes).await
}

/// Every alien key moved to the quarantine with its bytes.
pub async fn pin_quarantine(ctx: &GateContext, probes: &Probes) -> GateResult<()> {
    for alien in probes.aliens() {
        let quarantined = format!("_lost_and_found/{}", alien.key);
        let body = ctx.store.body(&quarantined).await?;
        ensure(body.as_deref() == Some(alien.body.as_bytes()), || {
            format!("quarantined bytes wrong for {}", alien.key)
        })?;
    }
    Ok(())
}

/// Fails if any of the `touched` keys is below none of the `prefixes`.
pub fn ensure_within(mut touched: Vec<String>, prefixes: &[String]) -> GateResult<()> {
    touched.retain(|key| !prefixes.iter().any(|prefix| key.starts_with(prefix)));
    ensure(touched.is_empty(), || {
        format!(
            "repairs touched keys outside the blast radius:\n{}",
            report_keys(&touched)
        )
    })
}

/// Both gate images are fully pullable, content-verified.
pub async fn pin_served(ctx: &GateContext, probes: &Probes) -> GateResult<()> {
    for (ns, layer_digest) in [
        (GATE_NS, &probes.gate_layer_digest),
        (GATE2_NS, &probes.gate2_layer_digest),
    ] {
        ctx.registry.manifest(ns, GATE_TAG).await?;
        let digest = format!("sha256:{layer_digest}");
        let bytes = ctx.registry.blob(ns, &digest).await?;
        ensure(sha256_hex(&bytes) == **layer_digest, || {
            format!("{ns} layer bytes corrupted")
        })?;
    }
    Ok(())
}

/// Seeds an upload of the former layout that nobody went on with for longer
/// than the default window of prune, and returns the key of its session.
pub async fn seed_aged_session(ctx: &GateContext) -> GateResult<String> {
    let old_ts = (Utc::now() - TimeDelta::hours(2))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let old_uuid = "33333333-0000-4000-8000-000000000000";
    let session_json = format!("v2/repositories/{GATE_NS}/_uploads/{old_uuid}/session.json");
    ctx.store
        .objects
        .put(
            &session_json,
            Bytes::from(format!(
                r#"{{"last_activity":"{old_ts}","committed_offset":18,"hash_state":""}}"#
            )),
        )
        .await?;
    ctx.store
        .objects
        .put(
            &format!("v2/repositories/{GATE_NS}/_uploads/{old_uuid}/data"),
            Bytes::from_static(b"stale upload bytes"),
        )
        .await?;
    Ok(session_json)
}

/// The prune window pinned on both sides, then the collector reclaiming the
/// bytes prune revoked.
async fn pin_prune_window(ctx: &GateContext, probes: &Probes) -> GateResult<()> {
    // Prune window pin: a session backdated past the window is reaped, the
    // fresh decoy survives.
    let session_json = seed_aged_session(ctx).await?;
    ctx.runner
        .run_logged(&["prune"], &ctx.state_dir.join("prune.log"))
        .await?;
    ensure(!ctx.store.exists(&session_json).await?, || {
        "prune kept an upload past the -u window".to_string()
    })?;
    let decoy = ctx
        .registry
        .upload_status(&probes.decoy_upload_path)
        .await?;
    ensure(decoy == StatusCode::NO_CONTENT, || {
        format!("prune reaped a fresh in-flight upload (status {decoy})")
    })?;

    // The window still shields every age-gated sweep.
    for (key, what) in probes.age_gated() {
        ensure(ctx.store.exists(&key).await?, || {
            format!("prune reaped a young artifact inside the -u window: {what} ({key})")
        })?;
    }
    if probes.multipart_seeded {
        ensure(ctx.store.multipart_count().await? >= 1, || {
            "prune aborted a young multipart inside the -u window".to_string()
        })?;
    }

    // Grant-only blobs are retention subjects: with a deleting policy but
    // inside the window, the in-flight shield alone must keep the grant.
    let retention_config = write_retention_config(ctx)?;
    ctx.runner
        .run_with_config(
            &retention_config,
            &["prune"],
            &ctx.state_dir.join("prune-retention.log"),
        )
        .await?;
    ensure(ctx.store.exists(&probes.grant_only_data()).await?, || {
        "the -u in-flight shield did not protect a young grant from a deleting retention policy"
            .to_string()
    })?;

    // Past the window everything the shields protected must be reaped: the
    // grant (under the deleting policy), the byteless entry, the multipart.
    // The pause pushes the fodder past a 1s window; this run also reaps the
    // decoy session, which was asserted alive above.
    sleep(SWEEP_AGE_PAUSE).await;
    ctx.runner
        .run_with_config(
            &retention_config,
            &["prune", "-u", "1s"],
            &ctx.state_dir.join("prune-aggressive.log"),
        )
        .await?;
    for (key, what) in [
        (probes.grant_only_ref(), "grant-only blob grant"),
        (probes.byteless_ref(), "byteless index entry"),
    ] {
        ensure(!ctx.store.exists(&key).await?, || {
            format!("{what} survived past the -u window ({key})")
        })?;
    }
    if probes.multipart_seeded {
        ensure(ctx.store.multipart_count().await? == 0, || {
            "orphan multipart survived past the -u window".to_string()
        })?;
    }

    // Prune only revokes the grant; the bytes are the collector's to
    // reclaim. Scrub (running with the gate config's zero grace) must now
    // collect the unreferenced bytes within the same bounded fixpoint.
    ctx.scrub_to_fixpoint("scrub-reclaim.log", 0).await?;
    ensure(!ctx.store.exists(&probes.grant_only_data()).await?, || {
        format!(
            "grant-only blob bytes survived the collector after revocation ({})",
            probes.grant_only_data()
        )
    })?;
    Ok(())
}

/// SIGKILL mid-scrub three times, then require convergence and full content
/// integrity.
pub async fn chaos(ctx: &GateContext) -> GateResult<()> {
    ctx.check_layout().await?;
    let mut backlog = CHAOS_BACKLOG;
    for round in 1..=CHAOS_ROUNDS {
        while !kill_mid_scrub(ctx, round, backlog).await? {
            println!("round {round}: the scrub outran its kill over {backlog} keys");
            backlog *= 2;
            ensure(backlog <= CHAOS_MAX_BACKLOG, || {
                format!("round {round} never killed a scrub mid-walk")
            })?;
        }
    }

    // After repeated mid-run kills the store must still converge and every
    // image must still verify.
    let runs = ctx.scrub_to_fixpoint("scrub-post-chaos.log", 0).await?;
    ctx.store
        .objects
        .delete_prefix("_lost_and_found/0-chaos")
        .await?;
    ctx.registry.audit_digests(AUDIT_FLOOR).await?;
    println!(
        "GATE chaos: PASS ({CHAOS_ROUNDS} mid-walk kills, converged after {runs} runs, content verified)"
    );
    Ok(())
}

/// Seeds `backlog` unknown keys, then kills a scrub once it has quarantined
/// the round's share of them; `false` when it got through them all first. The
/// keys sort ahead of the store's own, so an ordered walk starts on them.
async fn kill_mid_scrub(ctx: &GateContext, round: u16, backlog: usize) -> GateResult<bool> {
    let objects = &ctx.store.objects;
    let prefix = format!("0-chaos/{round}-{backlog}");
    stream::iter((0..backlog).map(Ok))
        .try_for_each_concurrent(CHAOS_SEED_CONCURRENCY, |index| {
            let key = format!("{prefix}/{index}");
            async move { objects.put(&key, Bytes::from_static(b"alien-chaos")).await }
        })
        .await?;

    let quarantine = format!("_lost_and_found/{prefix}");
    let share = round * CHAOS_KILL_STEP;
    let killed = ctx
        .runner
        .kill_scrub_when(&format!("gate-chaos-{round}-{backlog}"), async {
            while objects.list(&quarantine, share, None).await?.items.len() < usize::from(share) {
                sleep(CHAOS_POLL).await;
            }
            Ok(())
        })
        .await?;
    Ok(killed && !objects.list(&prefix, 1, None).await?.items.is_empty())
}

/// Push enough synthetic images through the API to clear the gate walk and
/// audit floors, independently of how many manifests the conformance suite
/// happens to leave. Run before the gates locally and in CI, on a store that
/// the server itself switched if it keeps blobs in place.
pub async fn populate(ctx: &GateContext, images: usize) -> GateResult<()> {
    for index in 0..images {
        let namespace = format!("conformance/pop-{index:02}");
        let layer = format!("populate-layer-{index}");
        ctx.registry
            .push_image(&namespace, GATE_TAG, layer.as_bytes())
            .await?;
    }
    ctx.check_layout().await?;
    if ctx.layout == BlobLayout::InPlace {
        ctx.store.backdate_switch(LAYOUT_KEY).await?;
    }
    println!("populated {images} images");
    Ok(())
}

/// The gate config plus a keep-tagged-only retention policy on the gate
/// repository: prune retains grant-only blobs by design when no policy is
/// configured, so gating the retention-grant sweep needs one to enforce.
/// Written under the state dir; absolute so the docker mode can mount it.
pub fn write_retention_config(ctx: &GateContext) -> GateResult<String> {
    let mut config = read_to_string(ctx.runner.config_path())?;
    config.push_str(
        "\n[repository.\"conformance\".retention_policy]\nrules = ['image.tag != null']\n",
    );
    let path = ctx.state_dir.join("config-retention.toml");
    write(&path, config)?;
    let absolute = canonicalize(&path)?;
    Ok(absolute.to_string_lossy().into_owned())
}

pub fn report_keys(keys: &[String]) -> String {
    let mut lines: Vec<&str> = keys
        .iter()
        .take(DIFF_REPORT_LIMIT)
        .map(String::as_str)
        .collect();
    if keys.len() > lines.len() {
        lines.push("...");
    }
    lines.join("\n")
}
