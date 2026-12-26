//! The rollback gate, with the 1.14.0 binary as it was published: a store that
//! 1.14 and this version take turns on, one that both serve at once, and a
//! switched one that a server without `in_place_blobs` serves, as after a
//! rollback from a later version to this one.
//!
//! It pins what clients get, and what a scrub of 1.14 makes of the store beside
//! what it makes of one that only 1.14 ever wrote to.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures_util::future::TryFutureExt;
use futures_util::stream::{self, StreamExt};
use reqwest::StatusCode;
use serde_json::json;
use tokio::time::sleep;
use tokio::{join, try_join};

use crate::error::{GateError, GateResult, ensure};
use crate::gates::report_keys;
use crate::pushed::{
    Expected, INDEX_DEADLINE, PART, Pushed, Upload, entries, large_layer, layer, lists_file,
    small_layer, wait_entries, wait_listed,
};
use crate::registry::RegistryClient;
use crate::site::{IDLE, Server, Site, Version};
use crate::store::sha256_hex;

const FIRST: &str = "app/former";
const SECOND: &str = "app/web";
const REFUSED: &str = "app/refused";
/// How long a request may take on the switched store, whose collector waits out
/// a few of them. No upload may stay idle longer there.
const SHORT_REQUESTS: u32 = 10;
const COLLECT_DEADLINE: Duration = Duration::from_mins(5);
const PAUSE: Duration = Duration::from_secs(3);
/// Clients of the shared store. Each stops at the first of the two.
const CLIENTS: usize = 4;
const TRAFFIC: Duration = Duration::from_secs(20);
const ROUNDS: usize = 100;

pub async fn rollback(state_dir: &Path) -> GateResult<()> {
    let started = Instant::now();
    try_join!(
        there_and_back(state_dir).map_err(|error| error.of_scenario("turns")),
        both_at_once(state_dir).map_err(|error| error.of_scenario("shared")),
        switched(state_dir).map_err(|error| error.of_scenario("switched"))
    )?;
    println!(
        "GATE rollback: PASS (took turns, shared a store, served a switched one, in {}s)",
        started.elapsed().as_secs()
    );
    Ok(())
}

/// What is left when 1.14 took over from another version.
struct Outbound {
    pushed: Pushed,
    /// What the maintenance of 1.14 did.
    repairs: BTreeSet<String>,
    /// A layer that no version can index.
    refused: Vec<u8>,
    /// An upload that 1.14 found open and did not touch.
    open: Upload,
}

/// 1.14, then `version`, then 1.14 again with its maintenance.
async fn outbound(site: &Site, version: Version) -> GateResult<Outbound> {
    let mut pushed = Pushed::default();
    let server = site.serve(Version::Former, "").await?;
    pushed.fill(&server.registry, FIRST).await?;
    let opened_by_former = open(&server.registry, FIRST, "opened by 1.14").await?;
    server.stop().await?;

    let server = site.serve(version, "").await?;
    let registry = &server.registry;
    pushed.verify(registry, "after 1.14 filled it").await?;
    pushed.close(registry, opened_by_former).await?;
    pushed.fill(registry, SECOND).await?;
    let refused = b"no archive, only text".repeat(100);
    pushed
        .push_image(registry, REFUSED, Some("text"), &[&refused])
        .await?;
    if let Version::Current = version {
        wait_refused(registry, &refused).await?;
    }
    let mut continued = open(registry, SECOND, "continued").await?;
    let scrubbed = open(registry, SECOND, "scrubbed").await?;
    let left_open = open(registry, SECOND, "left open").await?;
    let cancelled = open(registry, SECOND, "cancelled").await?;
    pushed.verify(registry, "before 1.14 is back").await?;
    server.stop().await?;

    let server = site.serve(Version::Former, "").await?;
    let registry = &server.registry;
    pushed.verify(registry, "once 1.14 is back").await?;
    for namespace in [FIRST, SECOND] {
        wait_listed(registry, namespace, &small_layer(namespace)?).await?;
    }
    let digest = sha256_hex(&refused);
    for ask in ["entries", "file?path=x", "details?path=x"] {
        let path = format!("/v2/{REFUSED}/_angos/layers/sha256:{digest}/{ask}");
        let status = registry.get(&path).await?.status;
        ensure(!status.is_server_error(), || {
            format!("1.14 answers {status} to {path}")
        })?;
    }
    continued.send_chunk(registry, PART).await?;
    pushed.close(registry, continued).await?;
    cancelled.cancel(registry).await?;
    pushed.fill(registry, "app/again").await?;

    let repairs = site.former_repairs().await?;
    site.run(Version::Former, IDLE, &["scrub"]).await?;
    let left = site.former_repairs().await?;
    ensure(left.is_empty(), || {
        format!("a scrub of 1.14 never ends: {left:?}")
    })?;
    pushed.verify(registry, "after a scrub of 1.14").await?;
    pushed.close(registry, scrubbed).await?;
    server.stop().await?;
    Ok(Outbound {
        pushed,
        repairs,
        refused,
        open: left_open,
    })
}

/// Opens an upload whose first chunk leaves S3 a part and a rest.
async fn open(registry: &RegistryClient, namespace: &str, name: &str) -> GateResult<Upload> {
    let content = layer(name, 2 * PART + 1_000)?;
    Upload::open(registry, namespace, content, PART + 7).await
}

async fn wait_refused(registry: &RegistryClient, layer: &[u8]) -> GateResult<()> {
    let refused = StatusCode::UNPROCESSABLE_ENTITY;
    wait_entries(registry, REFUSED, layer, |answer| answer.status == refused).await
}

/// 1.14, this version, 1.14, this version and 1.14 take turns, each with what
/// the other left, open uploads included.
async fn there_and_back(state_dir: &Path) -> GateResult<()> {
    let started = Instant::now();
    let pure = Site::try_new(state_dir, "pure", None).await?;
    let site = Site::try_new(state_dir, "turns", None).await?;
    let (pure, outbound) = try_join!(
        outbound(&pure, Version::Former).map_err(|error| error.of_scenario("pure")),
        outbound(&site, Version::Current)
    )?;
    let Outbound {
        mut pushed,
        repairs,
        refused,
        open,
    } = outbound;
    pin_repairs(&pure.repairs, &repairs)?;

    let store = &site.store;
    let listing_body = |layer: &[u8]| {
        let digest = sha256_hex(layer);
        format!("v2/layers/sha256/{}/{digest}/listing.json.gz", &digest[..2])
    };
    let (small, large) = (small_layer(SECOND)?, large_layer(SECOND)?);
    let id = open.path.rsplit('/').next().unwrap_or_default();
    let uploads = format!("v2/repositories/{SECOND}/_uploads");
    for key in [
        format!("meta/_lost_and_found/{}", listing_body(&small)),
        format!("blob/_lost_and_found/{uploads}/{id}/chunk/0"),
    ] {
        ensure(store.exists(&key).await?, || {
            format!("1.14 no longer puts away what this version has to do without: {key}")
        })?;
    }

    let server = site.serve(Version::Current, "").await?;
    let registry = &server.registry;
    pushed.verify(registry, "back on this version").await?;
    let answer = entries(registry, SECOND, &small).await?;
    ensure(lists_file(&answer), || {
        format!("a listing that 1.14 put away answers {}", answer.status)
    })?;
    wait_listed(registry, SECOND, &small).await?;
    // Nobody opens the other one.
    site.run(Version::Current, "", &["reconcile", "index"])
        .await?;
    let reconciled = Instant::now();
    let body = format!("meta/{}", listing_body(&large));
    while !store.exists(&body).await? {
        ensure(reconciled.elapsed() < INDEX_DEADLINE, || {
            "reconcile index did not bring a listing back".to_string()
        })?;
        sleep(PAUSE).await;
    }
    wait_refused(registry, &refused).await?;
    pushed.close(registry, open).await?;
    pushed.fill(registry, "app/back").await?;
    site.scrub(IDLE).await?;
    // As the documentation says.
    for part in ["blob", "meta"] {
        let quarantine = format!("{part}/_lost_and_found");
        store.objects.delete_prefix(&quarantine).await?;
    }
    pushed
        .verify(registry, "after this version's scrub")
        .await?;
    server.stop().await?;

    let server = site.serve(Version::Former, "").await?;
    pushed.verify(&server.registry, "on 1.14 once more").await?;
    server.stop().await?;
    let multiparts = store.multipart_count().await?;
    ensure(multiparts == 0, || {
        format!("{multiparts} uploads that ended are open in the bucket")
    })?;
    println!("rollback: took turns in {}s", started.elapsed().as_secs());
    Ok(())
}

/// The maintenance of 1.14 does the same with and without a time on this
/// version, but for the two kinds of keys that 1.14 does not know.
fn pin_repairs(pure: &BTreeSet<String>, repairs: &BTreeSet<String>) -> GateResult<()> {
    let known = |repair: &str| {
        let listing = repair.contains("'v2/layers/") && repair.ends_with("/listing.json.gz'");
        let chunk = repair.contains("/_uploads/") && repair.contains("/chunk/");
        repair.starts_with("quarantine") && (listing || chunk)
    };
    let differ: Vec<String> = pure
        .symmetric_difference(repairs)
        .filter(|repair| !known(repair))
        .cloned()
        .collect();
    ensure(differ.is_empty(), || {
        format!(
            "1.14 has other repairs after a time on this version:\n{}",
            report_keys(&differ)
        )
    })
}

/// Both versions at once, while each scrubs the store.
async fn both_at_once(state_dir: &Path) -> GateResult<()> {
    let started = Instant::now();
    let site = Site::try_new(state_dir, "shared", None).await?;
    let former = site.serve(Version::Former, "").await?;
    let current = site.serve(Version::Current, "").await?;
    let servers = [&former, &current];

    let busy = Cell::new(true);
    let clients = async {
        let clients: Vec<GateResult<Pushed>> = stream::iter(0..CLIENTS)
            .map(|client| traffic(servers, client))
            .buffer_unordered(CLIENTS)
            .collect()
            .await;
        busy.set(false);
        clients
    };
    let scrubs = async {
        while busy.get() {
            site.run(Version::Former, "", &["scrub"]).await?;
            site.scrub("").await?;
        }
        Ok::<_, GateError>(())
    };
    let (clients, scrubs) = join!(clients, scrubs);
    scrubs?;
    let mut pushed = Pushed::default();
    for client in clients {
        pushed.merge(client?);
    }

    pin_agreement(servers, &pushed, "after the traffic").await?;
    site.run(Version::Former, IDLE, &["scrub"]).await?;
    pin_agreement(servers, &pushed, "after a scrub of 1.14").await?;
    site.scrub(IDLE).await?;
    pin_agreement(servers, &pushed, "after this version's scrub").await?;
    former.stop().await?;
    current.stop().await?;
    let lapsed = site.logs_with("took over a lapsed claim")?;
    ensure(lapsed.is_empty(), || {
        format!("no process died, but a job's claim lapsed: {lapsed:?}")
    })?;
    println!(
        "rollback: shared a store, {} manifests, in {}s",
        pushed.manifests.len(),
        started.elapsed().as_secs()
    );
    Ok(())
}

/// Both serve what was pushed, and the same image of two pushed at once.
async fn pin_agreement(servers: [&Server; 2], pushed: &Pushed, when: &str) -> GateResult<()> {
    for server in servers {
        pushed.verify(&server.registry, when).await?;
    }
    for (namespace, tag) in pushed.contested.keys() {
        let path = format!("/v2/{namespace}/manifests/{tag}");
        let [one, other] = servers.map(|server| server.registry.get(&path));
        let (one, other) = try_join!(one, other)?;
        ensure(one.body == other.body, || {
            format!("{when}: the versions disagree on {path}")
        })?;
    }
    Ok(())
}

/// A client whose requests go to both servers: what one took, the other serves,
/// goes on with or deletes.
async fn traffic(servers: [&Server; 2], client: usize) -> GateResult<Pushed> {
    let started = Instant::now();
    let mut pushed = Pushed::default();
    let namespace = &format!("app/client-{client}");
    for round in 0..ROUNDS {
        if started.elapsed() > TRAFFIC {
            break;
        }
        // Each kind of round comes with either server first.
        let one = &servers[round / 5 % 2].registry;
        let other = &servers[(round / 5 + 1) % 2].registry;
        let tag = &format!("t{round}");
        let content = layer(&format!("{namespace} {tag}"), 1_000)?;
        let layers: &[&[u8]] = &[&content];
        let mut now = Pushed::default();
        match round % 5 {
            // Both take the same image.
            0 => {
                let mut twice = Pushed::default();
                try_join!(
                    now.push_image(one, namespace, Some(tag), layers),
                    twice.push_image(other, namespace, Some(tag), layers)
                )?;
            }
            // Each takes another image for one tag.
            1 => {
                let second = layer(&format!("{namespace} {tag} too"), 1_000)?;
                let second: &[&[u8]] = &[&second];
                let mut too = Pushed::default();
                let (first, second) = try_join!(
                    now.push_image(one, namespace, Some(tag), layers),
                    too.push_image(other, namespace, Some(tag), second)
                )?;
                let digests = [first, second]
                    .map(|image| image["digest"].as_str().unwrap_or_default().to_string());
                now.merge(too);
                let tagged = (namespace.clone(), tag.clone());
                now.manifests.remove(&tagged);
                now.contested.insert(tagged, digests);
            }
            2 => {
                let upload = Upload::open(one, namespace, content, 600).await?;
                now.close(other, upload).await?;
            }
            3 => {
                now.push_image(one, namespace, Some(tag), layers).await?;
                now.delete_tag(other, namespace, tag).await?;
            }
            _ => {
                now.push_image(one, namespace, Some(tag), layers).await?;
                now.delete_image(other, namespace, tag, &content).await?;
            }
        }
        for registry in [one, other] {
            for ((_, reference), body) in &now.manifests {
                let path = format!("/v2/{namespace}/manifests/{reference}");
                let right = Expected::Manifest(body).is_at(registry, &path).await?;
                ensure(right, || {
                    format!("round {round}: {path} is not what was pushed")
                })?;
            }
            for path in &now.gone {
                let gone = Expected::Gone.is_at(registry, path).await?;
                ensure(gone, || format!("round {round}: {path} is still there"))?;
            }
        }
        pushed.merge(now);
    }
    Ok(pushed)
}

/// A store that a process switched, served by one that was told not to.
async fn switched(state_dir: &Path) -> GateResult<()> {
    let started = Instant::now();
    let site = Site::try_new(state_dir, "switched", Some(SHORT_REQUESTS)).await?;
    let mut pushed = Pushed::default();
    let server = site.serve(Version::Former, "").await?;
    pushed.fill(&server.registry, FIRST).await?;
    let opened_by_former = open(&server.registry, FIRST, "opened by 1.14").await?;
    server.stop().await?;

    let switches = format!("in_place_blobs = true\ngc_window_secs = {SHORT_REQUESTS}");
    let server = site.serve(Version::Current, &switches).await?;
    pushed.verify(&server.registry, "after the switch").await?;
    pushed.fill(&server.registry, SECOND).await?;
    let opened_in_place = open(&server.registry, SECOND, "opened in place").await?;
    server.stop().await?;

    let follows = format!("in_place_blobs = false\ngc_window_secs = {SHORT_REQUESTS}");
    let server = site.serve(Version::Current, &follows).await?;
    let registry = &server.registry;
    pushed.close(registry, opened_in_place).await?;
    pushed.close(registry, opened_by_former).await?;
    pushed.verify(registry, "without the option").await?;
    // The collector waits minutes, until no process can have missed the switch.
    // This one was long ago.
    let switched_at = (Utc::now() - TimeDelta::hours(1)).to_rfc3339();
    let layout = Bytes::from(json!({"switched_at": switched_at}).to_string());
    site.store.objects.put("meta/v2/layout", layout).await?;
    pushed.fill(registry, "app/after").await?;
    for (source, namespace) in [(FIRST, "app/from-former"), (SECOND, "app/from-switched")] {
        pushed
            .mount(registry, source, &small_layer(source)?, namespace)
            .await?;
    }

    // Scrub tells the collector of the layers that 1.14 left behind.
    let collecting = Instant::now();
    loop {
        let summary = site.scrub("").await?;
        let left = bytes_of(&site, &pushed.unused).await?;
        if left.is_empty() && summary.is_all_zero() {
            break;
        }
        ensure(collecting.elapsed() < COLLECT_DEADLINE, || {
            format!("never collected: {summary}\n{}", report_keys(&left))
        })?;
        sleep(PAUSE).await;
    }
    pushed.verify(registry, "after the collector ran").await?;
    server.stop().await?;
    println!("rollback: collected in {}s", started.elapsed().as_secs());
    Ok(())
}

/// The bytes at the path 1.14 gives each of `layers`, and the grants that name
/// bytes elsewhere.
async fn bytes_of(site: &Site, layers: &BTreeSet<String>) -> GateResult<Vec<String>> {
    let mut found = Vec::new();
    for layer in layers {
        let hash = layer.trim_start_matches("sha256:");
        let place = format!("sha256/{}/{hash}", &hash[..2]);
        let bytes = format!("blob/v2/blobs/{place}/data");
        if site.store.exists(&bytes).await? {
            found.push(bytes);
        }
        let grants = format!("meta/v2/own/{place}");
        found.extend(site.store.keys_under(&grants).await?);
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    /// The scenarios run at once, and the error of a request is only its URL.
    #[tokio::test]
    async fn a_failed_request_tells_its_scenario_and_its_cause() {
        let nobody = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let registry = RegistryClient::new(format!("http://{nobody}"));

        let error = registry.get("/v2/").await.err().unwrap();

        let report = error.of_scenario("switched").report();
        assert!(
            report.contains("switched") && report.contains("Connection refused"),
            "{report}"
        );
    }
}
