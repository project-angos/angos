//! The corruption gate of a store that keeps blobs in place: the defects every
//! store may have, then raw states of the keys this layout adds. A scrub finds
//! them, and the collector of the running server decides on what a client may
//! still read, so the gate waits for both.

use std::collections::BTreeSet;
use std::pin::pin;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use reqwest::StatusCode;
use tokio::time::{sleep, timeout};

use crate::error::{GateError, GateResult, ensure};
use crate::gates::{
    GateContext, SWEEP_AGE_PAUSE, audit_catches, ensure_within, pin_first_run, pin_quarantine,
    pin_served, report_keys, seed_aged_session, write_retention_config,
};
use crate::seed::{
    EXPECTED_CORRUPT, GATE_NS, GATE2_NS, Probes, blob_data_key, own_ref_key, seed_defects,
};
use crate::store::{sha256_hex, snapshot_diff};

/// The upload session that does not decode, beyond the corrupt records every
/// store is seeded with.
const EXPECTED_CORRUPT_SESSIONS: u64 = 1;
/// Longer than the collector waits out two requests a few times over, with the
/// short requests the gate configuration allows.
const HEAL_DEADLINE: Duration = Duration::from_mins(5);
const HEAL_PAUSE: Duration = Duration::from_secs(5);
/// Well below how long an upload may be idle with those requests.
const DECOY_LIFETIME: Duration = Duration::from_secs(4);

/// A key name nobody else takes: a `UUIDv7` made three days ago, long after
/// which no request can be behind it.
fn aged_id(n: u8) -> String {
    let at = (Utc::now() - TimeDelta::days(3)).timestamp_millis();
    format!("{at:012x}70008000{n:012x}")
}

fn data_key(id: &str) -> String {
    format!("v2/data/{}/{id}", &id[id.len() - 2..])
}

/// Where the keys of `namespace` about blob `digest` are, below `root`.
fn holder_dir(root: &str, digest: &str, namespace: &str) -> String {
    format!("{root}/sha256/{}/{digest}/{namespace}!", &digest[..2])
}

/// What only this layout can have wrong, by what has to become of it.
struct RawStates {
    /// A blob no manifest uses since long before the window.
    forgotten: String,
    /// One that 1.14 left behind when it deleted its manifest.
    former: String,
    /// The bytes of an upload whose session is lost.
    lost_data: String,
    /// A grant without bytes, as an incomplete backup leaves it.
    lost_grant: String,
    /// The mark of a collector that crashed, whose age only its key tells.
    closing: String,
    gone: Vec<String>,
}

/// Damage the store as crashes, backups and an older scrub do.
async fn seed_raw_states(ctx: &GateContext, probes: &Probes) -> GateResult<RawStates> {
    let objects = &ctx.store.objects;
    let mut keys: Vec<(String, &'static [u8])> = Vec::new();

    let body = b"forgotten-upload";
    let (forgotten, id) = (sha256_hex(body), aged_id(1));
    let own = holder_dir("v2/own", &forgotten, GATE_NS);
    keys.push((data_key(&id), body));
    keys.push((format!("{own}/{id}.grant.{id}.{}", body.len()), b""));
    keys.push((format!("{own}/{id}.condemned.{}", aged_id(2)), b""));

    let id = aged_id(3);
    let own = holder_dir("v2/own", &sha256_hex(b"never-restored"), GATE_NS);
    let lost_grant = format!("{own}/{id}.grant.{id}.14");
    keys.push((lost_grant.clone(), b""));

    let lost_data = data_key(&aged_id(4));
    keys.push((lost_data.clone(), b"bytes-of-a-lost-session"));

    let crashed = sha256_hex(b"crashed");
    let own = holder_dir("v2/own", &crashed, GATE_NS);
    let id = aged_id(5);
    keys.push((format!("{own}/{id}.pending.digest.7"), b""));
    keys.push((format!("{own}/{id}.condemned.{}", aged_id(6)), b""));
    let closing = format!("{own}/{id}.closing");
    keys.push((closing.clone(), b""));
    let reclaims = holder_dir("v2/own", &crashed, "");
    keys.push((format!("{reclaims}/{}.reclaim.digest", aged_id(7)), b""));
    let uses = holder_dir("v2/use", &crashed, GATE_NS);
    let deleted = sha256_hex(b"deleted-manifest");
    keys.push((format!("{uses}/sha256.{deleted}.{}", aged_id(8)), b""));

    // The push itself recorded a newer one.
    let uses = holder_dir("v2/use", &probes.gate2_layer_digest, GATE2_NS);
    let manifest = &probes.gate2_manifest_digest;
    keys.push((format!("{uses}/sha256.{manifest}.{}", aged_id(9)), b""));

    keys.push((format!("v2/up/{}/session", aged_id(10)), b"{"));
    keys.push(("v2/ns/conformance/emptied!uses".to_string(), b""));

    let gone = keys.iter().map(|(key, _)| key.clone()).collect();
    let body = b"left-by-a-former-delete";
    let former = sha256_hex(body);
    keys.push((blob_data_key(&former), body));
    keys.push((own_ref_key(&former), b""));
    for (key, body) in keys {
        objects.put(&key, Bytes::from_static(body)).await?;
    }

    // Without these keys nothing tells the collector that a manifest uses the
    // blobs.
    for digest in [&probes.gate_layer_digest, &probes.gate_config_digest] {
        let uses = holder_dir("v2/use", digest, GATE_NS);
        objects.delete_prefix(&uses).await?;
    }
    // 1.14 reads a manifest nowhere else.
    objects.delete(&probes.gate2_manifest_data()).await?;
    // A scrub of 1.14 quarantines the grants, whose keys it does not know.
    let own = holder_dir("v2/own", &probes.gate2_layer_digest, GATE2_NS);
    let taken = ctx.store.keys_under(&own).await?;
    ensure(!taken.is_empty(), || {
        "the pushed layer has no grant".to_string()
    })?;
    for name in taken {
        let key = format!("{own}/{name}");
        let destination = format!("_lost_and_found/{key}");
        objects.move_object(&key, &destination).await?;
    }

    Ok(RawStates {
        forgotten,
        former,
        lost_data,
        lost_grant,
        closing,
        gone,
    })
}

/// Full defect matrix on a store that keeps blobs in place: what a dry run
/// lists, the counters of the first run, the end states once scrub and
/// collector are done, the blast radius, and the prune window.
pub async fn corruption(ctx: &GateContext) -> GateResult<()> {
    ctx.check_layout().await?;
    let baseline = ctx.snapshot_to("snap-baseline").await?;
    let probes = seed_defects(&ctx.store, &ctx.registry).await?;
    let raw = seed_raw_states(ctx, &probes).await?;

    pin_dry_run(ctx, &raw).await?;
    let corrupt = EXPECTED_CORRUPT + EXPECTED_CORRUPT_SESSIONS;
    leaves_uploads_alone(ctx, pin_first_run(ctx, corrupt)).await?;

    heal(ctx, &probes, &raw).await?;
    pin_end_states(ctx, &probes, &raw).await?;
    pin_prune(ctx, &probes).await?;

    // Not a key of the other images changed, nor bytes that one of them reads.
    // New bytes are the gate's own, and those without a grant, of an upload that
    // came with a blob already there, are the collector's to delete.
    let after_repair = ctx.snapshot_to("snap-after-repair").await?;
    let mut radius = probes.blast_prefixes();
    radius.extend(["_jobs/", "v2/up/", "v2/ns/conformance/emptied!"].map(String::from));
    let crashed = sha256_hex(b"crashed");
    let never_restored = sha256_hex(b"never-restored");
    for digest in [
        &probes.gate_layer_digest,
        &probes.gate_config_digest,
        &probes.gate_manifest_digest,
        &probes.gate2_layer_digest,
        &probes.gate2_manifest_digest,
        &probes.orphan_digest,
        &probes.grant_only_digest,
        &probes.byteless_digest,
        &raw.forgotten,
        &raw.former,
        &crashed,
        &never_restored,
    ] {
        for namespace in [GATE_NS, GATE2_NS, ""] {
            radius.push(holder_dir("v2/own", digest, namespace));
            radius.push(holder_dir("v2/use", digest, namespace));
        }
    }
    radius.push(blob_data_key(&raw.former));
    radius.push(own_ref_key(&raw.former));
    let granted: BTreeSet<String> = baseline
        .keys()
        .filter_map(|key| granted_placement(key))
        .map(data_key)
        .collect();
    let touched: Vec<String> = snapshot_diff(&baseline, &after_repair)
        .into_iter()
        .filter(|key| !key.starts_with("v2/data/") || granted.contains(key))
        .collect();
    ensure_within(touched, &radius)?;

    ctx.store.objects.delete_prefix("_lost_and_found").await?;
    ctx.settle().await?;
    let post_cleanup = ctx.scrub_logged("scrub-post-cleanup.log").await?;
    ensure(post_cleanup.is_all_zero(), || {
        format!("store did not stay converged after the prune sweeps: {post_cleanup}")
    })?;

    let layer = granted_data(ctx, &probes.gate_layer_digest, GATE_NS).await?;
    audit_catches(ctx, &layer).await?;
    println!(
        "GATE corruption (blobs in place): PASS (counters pinned, {} raw states and the shared \
         defects healed, blast radius clean, unused blobs kept inside their window, audit teeth \
         proven)",
        raw.gone.len()
    );
    Ok(())
}

/// Requires that `run` leaves the uploads alone that clients open while it lasts.
/// One idle for as long as a request may last is refused, so on a slow machine
/// another takes its place in time.
async fn leaves_uploads_alone(
    ctx: &GateContext,
    run: impl Future<Output = GateResult<()>>,
) -> GateResult<()> {
    let mut run = pin!(run);
    loop {
        let decoy = ctx.registry.start_upload(GATE_NS).await?;
        let ended = timeout(DECOY_LIFETIME, run.as_mut()).await;
        let decoy = ctx.registry.upload_status(&decoy).await?;
        ensure(decoy == StatusCode::NO_CONTENT, || {
            format!("decoy in-flight upload was damaged (status {decoy})")
        })?;
        if let Ok(result) = ended {
            return result;
        }
    }
}

/// An operator sees what a run would free before it does.
async fn pin_dry_run(ctx: &GateContext, raw: &RawStates) -> GateResult<()> {
    let log = ctx
        .runner
        .run_logged(
            &["scrub", "--dry-run"],
            &ctx.state_dir.join("scrub-dry-corrupt.log"),
        )
        .await?;
    for freed in [
        format!("the collector release 'sha256:{}'", raw.forgotten),
        format!("at '{}', which nothing holds", raw.lost_data),
        format!("delete leftover key '{}'", raw.lost_grant),
    ] {
        let listed = log
            .lines()
            .any(|line| line.contains("DRY RUN: would") && line.contains(&freed));
        ensure(listed, || {
            format!("the dry run does not list what would go: '{freed}'")
        })?;
    }
    for key in [&raw.lost_data, &raw.lost_grant] {
        ensure(ctx.store.exists(key).await?, || {
            format!("a dry run deleted {key}")
        })?;
    }
    Ok(())
}

/// Scrubs until a run acts on nothing and every seeded state is gone, the
/// collector being done with what the runs told it.
async fn heal(ctx: &GateContext, probes: &Probes, raw: &RawStates) -> GateResult<()> {
    let started = Instant::now();
    // Some states are only old enough for a scrub once two requests could have
    // passed. The collector goes on with the others meanwhile.
    while ctx.store.exists(&raw.closing).await? && started.elapsed() < HEAL_DEADLINE {
        sleep(HEAL_PAUSE).await;
        ctx.scrub_logged("scrub-fix.log").await?;
    }
    loop {
        ctx.settle().await?;
        let summary = ctx.scrub_logged("scrub-fix.log").await?;
        let mut left = Vec::new();
        let seeded = raw.gone.iter().cloned().chain(probes.gone_keys());
        for key in seeded {
            if ctx.store.exists(&key).await? {
                left.push(key);
            }
        }
        if summary.is_all_zero() && left.is_empty() {
            println!("healed after {}s", started.elapsed().as_secs());
            return Ok(());
        }
        ensure(started.elapsed() < HEAL_DEADLINE, || {
            format!("never healed: {summary}\n{}", report_keys(&left))
        })?;
    }
}

async fn pin_end_states(ctx: &GateContext, probes: &Probes, raw: &RawStates) -> GateResult<()> {
    let store = &ctx.store;
    let record = probes.gate_revision_record();
    ensure(store.exists(&record).await?, || {
        format!("record not recreated: {record}")
    })?;
    for digest in [&probes.gate_layer_digest, &probes.gate_config_digest] {
        let uses = holder_dir("v2/use", digest, GATE_NS);
        let of_manifest = format!("sha256.{}.", probes.gate_manifest_digest);
        let recorded = store.keys_under(&uses).await?;
        ensure(
            recorded.iter().any(|key| key.contains(&of_manifest)),
            || format!("nothing tells that the recreated manifest uses {digest}"),
        )?;
    }
    let body = store.body(&probes.gate2_manifest_data()).await?;
    let restored = body.is_some_and(|body| sha256_hex(&body) == probes.gate2_manifest_digest);
    ensure(restored, || {
        "the body of a stored manifest did not come back".to_string()
    })?;
    let taken = store.keys_under("_lost_and_found/v2/own").await?;
    ensure(taken.is_empty(), || {
        format!("grants still quarantined:\n{}", report_keys(&taken))
    })?;
    pin_quarantine(ctx, probes).await?;
    pin_served(ctx, probes).await?;

    // A client was told lately that these are there, whatever a scrub thinks.
    pin_unused_kept(ctx, probes).await?;
    let own = holder_dir("v2/own", &raw.former, GATE_NS);
    let condemned = store.keys_under(&own).await?;
    ensure(
        condemned
            .iter()
            .any(|key| key.contains("legacy.condemned.")),
        || "the collector never looked at the blob 1.14 left behind".to_string(),
    )?;
    ensure(store.exists(&blob_data_key(&raw.former)).await?, || {
        "a blob went before its window ended".to_string()
    })
}

/// The blobs uploaded without a manifest are kept for the configured window,
/// from which no scrub, prune or policy takes anything.
async fn pin_unused_kept(ctx: &GateContext, probes: &Probes) -> GateResult<()> {
    for digest in [&probes.grant_only_digest, &probes.byteless_digest] {
        let name = format!("sha256:{digest}");
        let bytes = ctx.registry.blob(GATE_NS, &name).await?;
        ensure(sha256_hex(&bytes) == *digest, || {
            format!("the unused blob {digest} is damaged")
        })?;
    }
    Ok(())
}

/// Prune ends the uploads of the former layout and the multiparts of both, and
/// leaves the unused blobs to the collector even past its own window and with a
/// policy that deletes.
async fn pin_prune(ctx: &GateContext, probes: &Probes) -> GateResult<()> {
    let session = seed_aged_session(ctx).await?;
    if probes.multipart_seeded {
        let data = data_key(&aged_id(11));
        ctx.store.seed_orphan_multipart(&data).await?;
    }
    sleep(SWEEP_AGE_PAUSE).await;
    let config = write_retention_config(ctx)?;
    let log = ctx.state_dir.join("prune-aggressive.log");
    ctx.runner
        .run_with_config(&config, &["prune", "-u", "1s"], &log)
        .await?;
    ensure(!ctx.store.exists(&session).await?, || {
        "prune kept an upload past the -u window".to_string()
    })?;
    let multiparts = ctx.store.multipart_count().await?;
    ensure(multiparts == 0, || {
        format!("{multiparts} orphan multipart(s) survived past the -u window")
    })?;
    pin_unused_kept(ctx, probes).await?;
    pin_served(ctx, probes).await
}

/// The key of the bytes `namespace` reads for `digest`.
async fn granted_data(ctx: &GateContext, digest: &str, namespace: &str) -> GateResult<String> {
    let own = holder_dir("v2/own", digest, namespace);
    let keys = ctx.store.keys_under(&own).await?;
    keys.iter()
        .find_map(|key| {
            Some(match granted_placement(key)? {
                "digest" => blob_data_key(digest),
                id => data_key(id),
            })
        })
        .ok_or_else(|| GateError::Failure(format!("{namespace} holds no grant of {digest}")))
}

/// Where the bytes are that the grant `key` names: an upload's id, or `digest`
/// for the path of the former layout.
fn granted_placement(key: &str) -> Option<&str> {
    let (_, held) = key.split_once(".grant.")?;
    let (placement, _) = held.split_once('.')?;
    Some(placement)
}
