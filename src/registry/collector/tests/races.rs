//! Runs the protocol's functions, and the collector's queued jobs, against each
//! other under every order their storage calls can take within a bound on
//! preemptions. A listing takes a step per directory or per key, and a task may
//! crash before any call, its last write lost or still to land. The clock stands
//! still, so a push that waits goes on once no other task can.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::env;
use std::rc::Rc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::io::empty;
use tokio::time::sleep;
use tokio::try_join;

use angos_oci::{Digest, Namespace};
use angos_storage::test_util::{Explorer, Gate, ListingStep, Task, World};

use super::{
    CACHE_INDEX, Crash, EVERY_HOLD, Held, IMAGE, LAYER, LAYER_DIGEST, LAYER_SHA512, MANIFEST,
    Missing, OTHER_IMAGE, OTHER_MANIFEST, OldReference, Site, close, keys, open, pushed,
};
use crate::command::maintenance::categorize::{KeyCategory, categorize};
use crate::jobs::Queue;
use crate::registry::Error;
use crate::registry::collector::GcJob;
use crate::registry::keys::{
    BlobId, DigestExt, GrantId, OwnEntry, Placement, ReclaimEntry, UniqueId,
};
use crate::registry::metadata_store::LinkKind;
use crate::registry::metadata_store::uses::Uses;
use crate::registry::push::{Push, Relied};
use crate::registry::test_utils::{put_blob_direct, start_upload};

/// Preemptions to allow beyond those each test asks for, to look deeper than
/// the test suite can afford to.
const DEEPER: &str = "ANGOS_EXPLORER_EXTRA_PREEMPTIONS";

fn deeper() -> usize {
    env::var(DEEPER).map_or(0, |extra| extra.parse().unwrap())
}

impl Site {
    /// All that [`Self::check`] depends on, alike for sites that differ only in
    /// the ids they drew: each is told by its rank and by whether it is young.
    async fn shape(&self) -> Result<String, String> {
        let blobs = self.blobs().await?;
        let mut lines: Vec<String> = blobs
            .iter()
            .map(|key| match categorize(key) {
                // Without the shard, which is as random as the id.
                KeyCategory::PlacedData { id } => Placement::Id(id).to_string(),
                _ => key.clone(),
            })
            .collect();
        lines.sort_unstable();
        for key in &blobs {
            if let KeyCategory::UploadSession { id } = categorize(key) {
                let (session, closed) = try_join!(
                    self.blob_store.in_place_session(id),
                    self.blob_store.closed_session(id),
                )
                .map_err(|e| e.to_string())?;
                let named = [session, closed].map(|session| session?.digest);
                lines.push(format!("{key} {named:?}"));
            }
        }
        for key in keys(self.metadata.as_ref()).await? {
            let young = self.metadata_store.key_may_be_in_flight(&key, self.now);
            lines.push(format!("{key} {}", young.await.map_err(|e| e.to_string())?));
        }
        let queued = self.jobs.list_pending(Queue::Gc, 1000).await;
        for key in queued.map_err(|e| e.to_string())? {
            let job = self.read_job(&key).await.map_err(|e| e.to_string())?;
            lines.push(serde_json::to_string(&job).map_err(|e| e.to_string())?);
        }
        lines.push(format!(
            "{:?} {:?}",
            self.without_layer.lock().unwrap(),
            self.uploaded.lock().unwrap()
        ));

        let drawn = lines.join("\n");
        let ids: BTreeMap<&str, UniqueId> = drawn
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter_map(|word| Some((word, word.parse().ok()?)))
            .collect();
        let mut shape = drawn.clone();
        for (rank, (word, id)) in ids.into_iter().enumerate() {
            let settings = &self.metadata_store.settings;
            let young = settings.may_be_in_flight(id.created_at(), self.now);
            shape = shape.replace(word, &format!("#{rank} {young}"));
        }
        Ok(shape)
    }
}

fn task(name: &str, run: impl Future<Output = Result<(), Error>> + 'static) -> Task {
    Task::new(name, async move { run.await.map_err(|e| e.to_string()) })
}

impl Site {
    /// The same registry a moment later, for one of two tasks that draw ids for
    /// one directory: those of the same moment have no order, and a schedule
    /// must not depend on chance.
    fn moment_later(&self) -> Self {
        self.after(TimeDelta::milliseconds(1))
    }
}

/// A task that runs the queued jobs of these kinds one after the other.
fn collect(name: &str, site: &Site, kinds: &'static [&'static str]) -> Task {
    let site = site.clone();
    task(name, async move {
        for kind in kinds {
            site.consume(kind).await?;
        }
        Ok(())
    })
}

/// Explore the tasks `build` makes over a site, for a listing that takes steps
/// of `listing_step`. A crash is tried with no other preemption, for it
/// multiplies the schedules, and a write it leaves lands anywhere in what the
/// others do.
async fn explore_by(
    listing_step: ListingStep,
    scenario: &str,
    max_preemptions: usize,
    build: impl AsyncFn(Site) -> Vec<Task>,
) {
    // Most schedules end alike, and checking the end costs most.
    let checked = Rc::new(RefCell::new(HashSet::new()));
    let mut schedules = 0;
    for (max_preemptions, max_crashes) in [(max_preemptions, 0), (0, 1)] {
        let explorer = Explorer {
            max_preemptions: Some(max_preemptions + deeper()),
            max_crashes,
        };
        schedules += explorer
            .run(async |gate: Gate| {
                let site = Site::in_memory(&gate, listing_step).await;
                let tasks = build(site.clone()).await;
                let checked = checked.clone();
                World::new(tasks, async move {
                    let mut site = site;
                    site.check_invariants().await?;
                    let end = (gate.crashed(), site.shape().await?);
                    let unseen = checked.borrow_mut().insert(end);
                    let crash = if gate.crashed() {
                        Crash::One
                    } else {
                        Crash::None
                    };
                    if unseen {
                        site.check(crash).await
                    } else {
                        Ok(())
                    }
                })
            })
            .await
            .unwrap_or_else(|failure| panic!("{scenario}, {listing_step:?}: {failure}"));
    }
    let ends = checked.borrow().len();
    eprintln!("{scenario}, {listing_step:?}: {schedules} schedules, {ends} ends");
}

/// [`explore_by`] every step a listing may take.
async fn explore(scenario: &str, max_preemptions: usize, build: impl AsyncFn(Site) -> Vec<Task>) {
    for listing_step in [ListingStep::Directory, ListingStep::Page(1)] {
        explore_by(listing_step, scenario, max_preemptions, &build).await;
    }
}

/// [`explore_by`] for every way to hold a blob. The step a listing takes makes
/// no difference between them, so one is enough for the finer one.
async fn explore_holds(
    scenario: &str,
    max_preemptions: usize,
    build: impl AsyncFn(Site, Held) -> Vec<Task>,
) {
    let mut variants = EVERY_HOLD
        .map(|held| (ListingStep::Directory, held))
        .to_vec();
    variants.push((ListingStep::Page(1), Held::InPlace));
    if deeper() > 0 {
        variants.push((ListingStep::Page(1), Held::AtDigest));
        variants.push((ListingStep::Page(1), Held::ByLegacyKey));
    }
    for (listing_step, held) in variants {
        let scenario = format!("{scenario}, held {held:?}");
        let build = async |site| build(site, held).await;
        explore_by(listing_step, &scenario, max_preemptions, build).await;
    }
}

/// Queue a leftover job for the bytes at `placement`, now due.
async fn queue_bytes(site: &Site, placement: Placement) {
    let bytes = GcJob::bytes(&LAYER_DIGEST, placement);
    site.collector.run_at(&bytes, site.now).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_push_races_the_evaluation_of_its_layer() {
    explore_holds("push and evaluate", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, held).await;
        let evaluate = GcJob::evaluate(&owner, &LAYER_DIGEST);
        site.collector.run_at(&evaluate, site.now).await.unwrap();
        let pusher = site.clone();
        vec![
            task(
                "push",
                async move { pusher.push_held(&owner, &MANIFEST).await },
            ),
            collect("collect", &site, &["gc.evaluate"]),
        ]
    })
    .await;
}

/// The manifest was deleted long ago and comes back while its layer goes. A
/// client that was told that the layer is there does not send it again.
#[tokio::test(start_paused = true)]
async fn a_client_told_of_a_layer_can_push_while_the_layer_is_closed() {
    explore_holds("ask, push, close and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.seed_dead_uses(&owner, &MANIFEST, held).await;
        site.condemn(&owner, grant.id()).await;
        let client = site.clone();
        vec![
            task("ask, push", async move {
                if client.advertised(&owner).await? {
                    client.push_held(&owner, &MANIFEST).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// Without asking first, the push may be refused, but not harmed.
#[tokio::test(start_paused = true)]
async fn a_push_races_the_close_of_its_layer_and_the_deletion_of_the_bytes() {
    explore_holds("push, close and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.seed_dead_uses(&owner, &MANIFEST, held).await;
        site.condemn(&owner, grant.id()).await;
        let pusher = site.clone();
        vec![
            task("push", async move {
                pusher.push(&owner, &MANIFEST, Missing::Accept).await?;
                Ok(())
            }),
            collect("collect", &site, &["gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// The same with an index, whose descriptors are layers in a registry cache.
#[tokio::test(start_paused = true)]
async fn a_push_of_an_index_of_layers_races_their_close() {
    explore("cache index, close and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, Held::InPlace).await;
        site.condemn(&owner, grant.id()).await;
        let pusher = site.clone();
        vec![
            task("push", async move {
                pusher.push(&owner, &CACHE_INDEX, Missing::Refuse).await?;
                Ok(())
            }),
            collect("collect", &site, &["gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// A client was told of the layer, whose close had begun before and so has to
/// replace the grant, as the push has. Meanwhile a job left by another
/// namespace looks whether the bytes can go, and finds that they cannot.
#[tokio::test(start_paused = true)]
async fn a_push_waits_for_a_look_at_the_bytes_of_its_layer() {
    explore_holds(
        "push, close and look at the bytes",
        1,
        async |site, held| {
            let owner = Namespace::try_new("owner").unwrap();
            let grant = site.seed(&owner, held).await;
            let close = GcJob::close(&owner, &LAYER_DIGEST, grant.id());
            site.collector.run_at(&close, site.now).await.unwrap();
            let closing = OwnEntry::Closing(grant.id());
            let store = &site.metadata_store;
            store
                .put_own(&owner, &LAYER_DIGEST, &closing)
                .await
                .unwrap();
            queue_bytes(&site, grant.placement()).await;
            let pusher = site.clone();
            vec![
                task("push", async move {
                    if pusher.push(&owner, &MANIFEST, Missing::Refuse).await? {
                        return Ok(());
                    }
                    // By now every job that can end has.
                    sleep(Duration::from_secs(1)).await;
                    let store = pusher.metadata_store.object_store();
                    let reclaims = store.list(&LAYER_DIGEST.reclaim_dir(), 1, None).await?;
                    if reclaims.items.is_empty() {
                        Err(Error::Internal("a layer held was refused".to_string()))
                    } else {
                        // One crashed, and is in the way for longer than a request.
                        Ok(())
                    }
                }),
                collect("close", &site, &["gc.close"]),
                collect("bytes", &site.moment_later(), &["gc.bytes"]),
            ]
        },
    )
    .await;
}

/// Two servers run one job when the first loses its lease, and either may be
/// the one that lets go of it.
#[tokio::test(start_paused = true)]
async fn a_push_races_two_runs_of_one_close() {
    explore_holds("push and two closes", 1, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.condemn(&owner, grant.id()).await;
        let pusher = site.clone();
        vec![
            task("push", async move {
                pusher.push(&owner, &MANIFEST, Missing::Refuse).await?;
                Ok(())
            }),
            collect("close", &site, &["gc.close"]),
            collect("close again", &site.moment_later(), &["gc.close"]),
        ]
    })
    .await;
}

/// A close that saw no use may stop there while a push announces its own and
/// another run of the job finds it. The push must not rely on the grant that
/// the stalled run is about to delete, whether the other one replaced it or
/// could not, for a job was looking whether the bytes can go.
#[tokio::test(start_paused = true)]
async fn a_push_outlives_a_stalled_close_after_another_run_of_it() {
    for looked_at in [false, true] {
        let scenario = format!("stalled close, close again and push, bytes looked at: {looked_at}");
        explore_holds(&scenario, 1, async |site, held| {
            let owner = Namespace::try_new("owner").unwrap();
            let grant = site.seed(&owner, held).await;
            site.condemn(&owner, grant.id()).await;
            let reclaim = ReclaimEntry {
                nonce: UniqueId::at(site.now),
                placement: grant.placement(),
            };
            let stalled = collect("stalled close", &site, &["gc.close"]);
            let push = async move {
                let store = &site.metadata_store;
                let pushed = pushed(&owner, &MANIFEST, Missing::Refuse);
                let push = Push::announce(&site.collector, &pushed, site.now).await?;
                if looked_at {
                    store.put_reclaim(&LAYER_DIGEST, &reclaim).await?;
                }
                site.close(&owner, grant.id()).await?;
                if looked_at {
                    store.delete_reclaim(&LAYER_DIGEST, &reclaim).await?;
                }
                let relied = push.rely(site.now).await?;
                if !relied.iter().all(Relied::is_held) {
                    return push.withdraw().await;
                }
                push.store(&relied, site.now).await?;
                push.publish().await?;
                Ok(())
            };
            vec![stalled, task("push", push)]
        })
        .await;
    }
}

/// The blob is used, so every reader finds it, whatever replaces its grant.
#[tokio::test(start_paused = true)]
async fn a_reader_finds_a_layer_whose_grant_is_being_replaced() {
    explore_holds("read, close and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.condemn(&owner, grant.id()).await;
        let closing = OwnEntry::Closing(grant.id());
        let store = &site.metadata_store;
        store
            .put_own(&owner, &LAYER_DIGEST, &closing)
            .await
            .unwrap();
        queue_bytes(&site, grant.placement()).await;
        let reader = site.clone();
        vec![
            task("read", async move {
                if reader.readable(&owner).await? {
                    Ok(())
                } else {
                    Err(Error::Internal("a layer in use is not found".to_string()))
                }
            }),
            collect("collect", &site, &["gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// What a client was just told of stays, though the close may have found the
/// layer condemned for long enough before.
#[tokio::test(start_paused = true)]
async fn a_client_told_of_a_layer_can_read_it_while_the_layer_is_closed() {
    explore_holds("ask, read and close", 3, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.condemn(&owner, grant.id()).await;
        let client = site.clone();
        vec![
            task("ask, read", async move {
                if client.advertised(&owner).await? && !client.readable(&owner).await? {
                    return Err(Error::Internal("the layer is not found".to_string()));
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.close"]),
        ]
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_mount_races_the_close_of_its_source_and_the_deletion_of_the_bytes() {
    explore_holds("mount, close and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.condemn(&owner, grant.id()).await;
        let client = site.clone();
        vec![
            task("mount", async move {
                let guest = Namespace::try_new("guest").unwrap();
                if client.mount(&guest, &owner).await?.is_some() {
                    client.push_held(&guest, &MANIFEST).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// A hold may move from a namespace still to be listed to one already listed,
/// so that no listing of the holders ever shows it.
#[tokio::test(start_paused = true)]
async fn a_hold_that_moves_between_namespaces_races_the_deletion_of_the_bytes() {
    explore_holds("mount, delete and bytes", 2, async |site, held| {
        let source = Namespace::try_new("zzz").unwrap();
        let grant = site.seed(&source, held).await;
        // Of a third namespace, left by its close.
        queue_bytes(&site, grant.placement()).await;
        site.leave_to_sweeper(&source).await;
        let mover = site.clone();
        vec![
            task("move", async move {
                let destination = Namespace::try_new("aaa").unwrap();
                if mover.mount(&destination, &source).await?.is_some() {
                    mover.push_held(&destination, &MANIFEST).await?;
                    mover.delete_blob(&source).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.bytes"]),
        ]
    })
    .await;
}

/// The second mount copies the grant that the first one is making.
#[tokio::test(start_paused = true)]
async fn two_mounts_race_the_deletion_of_the_bytes() {
    explore_holds("two mounts and bytes", 1, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        let mut tasks = Vec::new();
        for (name, source) in [("first", "owner"), ("second", "first")] {
            let site = site.clone();
            tasks.push(task(name, async move {
                site.mount(
                    &Namespace::try_new(name).unwrap(),
                    &Namespace::try_new(source).unwrap(),
                )
                .await?;
                Ok(())
            }));
        }
        tasks.push(task("collect", async move {
            site.delete_blob(&owner).await?;
            site.reclaim(grant.placement()).await
        }));
        tasks
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_finished_upload_races_the_deletion_of_the_bytes_it_would_share() {
    for uploader in ["guest", "owner"] {
        let scenario = format!("upload of the {uploader}, close and bytes");
        explore_holds(&scenario, 2, async |site, held| {
            let owner = Namespace::try_new("owner").unwrap();
            let grant = site.seed(&owner, held).await;
            site.condemn(&owner, grant.id()).await;
            let uploader = Namespace::try_new(uploader).unwrap();
            let id = site.upload(&uploader).await;
            let client = site.clone();
            vec![
                task("upload", async move {
                    client.finish_upload(&uploader, id).await?;
                    client.push_held(&uploader, &MANIFEST).await
                }),
                collect("collect", &site, &["gc.close", "gc.bytes"]),
            ]
        })
        .await;
    }
}

/// The body is all of the layer, which the store has already. Whoever held it may
/// let it go meanwhile, but only once the bytes went too does the client have to
/// send the layer again, which then is stored.
#[tokio::test(start_paused = true)]
async fn an_upload_of_a_stored_layer_races_the_deletion_of_its_bytes() {
    for (uploader, steps) in [
        ("test-repo/guest", &["gc.close"][..]),
        ("test-repo/guest", &["gc.close", "gc.bytes"]),
        ("test-repo/owner", &["gc.close", "gc.bytes"]),
    ] {
        let scenario = format!("whole layer of {uploader} and {steps:?}");
        explore(&scenario, 1, async |site| {
            let owner = Namespace::try_new("test-repo/owner").unwrap();
            let grant = site.seed(&owner, Held::InPlace).await;
            site.condemn(&owner, grant.id()).await;
            let uploader = Namespace::try_new(uploader).unwrap();
            let registry = site.registry();
            let session_id = start_upload(&registry, &uploader).await;
            let (client, bytes) = (site.clone(), grant.placement().path(&LAYER_DIGEST));
            vec![
                task("upload", async move {
                    let upload = || close(&registry, &uploader, &session_id, &LAYER_DIGEST, LAYER);
                    match upload().await {
                        Err(Error::ReclamationInProgress(e)) => {
                            let there = client.blob_store.object_store().exists(&bytes).await?;
                            let store = client.metadata_store.object_store();
                            let reclaims = store.list(&LAYER_DIGEST.reclaim_dir(), 1, None).await?;
                            // A job that crashed is in the way for longer than a request.
                            if there && reclaims.items.is_empty() {
                                return Err(Error::ReclamationInProgress(e));
                            }
                            upload().await?;
                        }
                        closed => closed?,
                    }
                    client.push_held(&uploader, &MANIFEST).await
                }),
                collect("collect", &site, steps),
            ]
        })
        .await;
    }
}

/// Another namespace gets the layer meanwhile, so one of two requests that close
/// the same upload may find it stored and give up what the upload wrote, while
/// the other makes just that the blob. The one that comes too late answers that
/// the layer is there, unless the other is still sending it.
#[tokio::test(start_paused = true)]
async fn two_closing_requests_of_one_upload_race_a_grant_on_its_blob() {
    for (chunk, rest, max_preemptions) in [(LAYER, &b""[..], 2), (b"", LAYER, 1)] {
        let scenario = format!("two closes after {} bytes and a grant", chunk.len());
        let step = ListingStep::Directory;
        explore_by(step, &scenario, max_preemptions, async |site| {
            let [owner, guest] = ["test-repo/owner", "test-repo/guest"]
                .map(|name| Namespace::try_new(name).unwrap());
            for namespace in [&owner, &guest] {
                site.metadata_store.set_uses_known(namespace).await.unwrap();
            }
            let stored = Placement::Id(BlobId::from(UniqueId::at(site.long_ago())));
            site.write_layer(stored).await.unwrap();
            site.leave_to_sweeper(&guest).await;
            let registry = site.registry();
            let session_id = open(&registry, &owner, chunk).await;
            let close = async move |site: Site| match close(
                &registry,
                &owner,
                &session_id,
                &LAYER_DIGEST,
                rest,
            )
            .await
            {
                Err(Error::RangeNotSatisfiable) if !rest.is_empty() => Ok(()),
                Ok(()) if !site.readable(&owner).await? => {
                    Err(Error::Internal("the layer is not found".to_string()))
                }
                closed => closed,
            };
            let (first, second) = (close.clone(), site.moment_later());
            vec![
                task("close", async move { first(site).await }),
                task("grant, then close", async move {
                    let (store, size) = (&second.metadata_store, LAYER.len() as u64);
                    store.put_grant(&guest, &LAYER_DIGEST, stored, size).await?;
                    close(second).await
                }),
            ]
        })
        .await;
    }
}

/// The mount may answer with the grant there already, but only if that lasts.
#[tokio::test(start_paused = true)]
async fn a_mount_races_the_close_of_the_grant_it_may_answer_with() {
    explore_holds("mount again and close", 2, async |site, held| {
        let (owner, source) = (
            Namespace::try_new("owner").unwrap(),
            Namespace::try_new("source").unwrap(),
        );
        let grant = site.seed(&owner, held).await;
        site.seed(&source, held).await;
        site.push_held(&source, &MANIFEST).await.unwrap();
        site.condemn(&owner, grant.id()).await;
        let client = site.clone();
        vec![
            task("mount", async move {
                if client.mount(&owner, &source).await?.is_some() {
                    client.push_held(&owner, &MANIFEST).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.close"]),
        ]
    })
    .await;
}

/// The answer to an upload was lost, and the client deletes the blob before it
/// repeats the closing request.
#[tokio::test(start_paused = true)]
async fn a_repeated_closing_request_races_the_deletion_of_its_blob() {
    explore("finish again, delete and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.metadata_store.set_uses_known(&owner).await.unwrap();
        let id = site.upload(&owner).await;
        site.finish_upload(&owner, id).await.unwrap();
        // Of a grant that a former repetition made.
        queue_bytes(&site, Placement::Id(id)).await;
        let (client, deleted) = (site.clone(), owner.clone());
        vec![
            task("finish again", async move {
                if client.finish_again(&owner, id).await? {
                    // Another client may have deleted it since.
                    client.push(&owner, &MANIFEST, Missing::Refuse).await?;
                }
                Ok(())
            }),
            task("delete", async move {
                match site.delete_blob(&deleted).await {
                    Ok(()) | Err(Error::BlobReferenced) => {}
                    Err(e) => return Err(e),
                }
                site.consume("gc.bytes").await
            }),
        ]
    })
    .await;
}

/// One closes the upload as the layer, which a second namespace then shares, the
/// other as what the upload held before its last bytes or as the layer by its
/// other name, which it deletes. The sweeper comes last, and must not look for
/// the grants on the bytes under the digest of the one refused.
#[tokio::test(start_paused = true)]
async fn two_closing_requests_of_different_digests_race_each_other() {
    let (first, rest) = LAYER.split_at(9);
    let of_the_first = Digest::sha256_of_bytes(first);
    for (chunk, rest, other) in [(first, rest, &of_the_first), (LAYER, b"", &LAYER_SHA512)] {
        let scenario = format!("close as the layer and as {other}");
        explore(&scenario, 2, async |site| {
            let [owner, guest] = ["test-repo/owner", "test-repo/guest"]
                .map(|name| Namespace::try_new(name).unwrap());
            for namespace in [&owner, &guest] {
                site.metadata_store.set_uses_known(namespace).await.unwrap();
            }
            let registry = site.registry();
            let session_id = open(&registry, &owner, chunk).await;
            let refused = |closed: Result<(), Error>| match closed {
                Ok(()) => Ok(false),
                Err(Error::RangeNotSatisfiable | Error::DigestInvalid) => Ok(true),
                Err(e) => Err(e),
            };
            let (client, uploaded_to) = (site.clone(), owner.clone());
            let (server, upload) = (registry.clone(), session_id.clone());
            let other = other.clone();
            vec![
                task("close, mount and push", async move {
                    let closed = close(&server, &uploaded_to, &upload, &LAYER_DIGEST, rest).await;
                    if !refused(closed)? && client.mount(&guest, &uploaded_to).await?.is_some() {
                        client.push_held(&guest, &MANIFEST).await?;
                    }
                    Ok(())
                }),
                task("close as another and delete", async move {
                    let closed = close(&registry, &owner, &session_id, &other, empty()).await;
                    if !refused(closed)? {
                        let collector = &site.collector;
                        collector.delete_blob(&owner, &other, site.now).await?;
                    }
                    Ok(())
                }),
            ]
        })
        .await;
    }
}

/// A client that repeats its closing request too early is answered as the first
/// one, wherever that is and even if its server died there.
#[tokio::test(start_paused = true)]
async fn a_closing_request_races_its_own_repetition() {
    explore("close and close again", 2, async |site| {
        let owner = Namespace::try_new("test-repo/owner").unwrap();
        site.metadata_store.set_uses_known(&owner).await.unwrap();
        let registry = site.registry();
        let session_id = open(&registry, &owner, LAYER).await;
        [
            (site.clone(), "close"),
            (site.moment_later(), "close again"),
        ]
        .map(|(client, name)| {
            let (registry, owner) = (registry.clone(), owner.clone());
            let session_id = session_id.clone();
            task(name, async move {
                close(&registry, &owner, &session_id, &LAYER_DIGEST, empty()).await?;
                client.push_held(&owner, &MANIFEST).await
            })
        })
        .into()
    })
    .await;
}

/// The next push relies on what the first one keeps, even while the grant is
/// being replaced; and so does the one that pushes `again` a manifest deleted a
/// moment ago, whose reference for 1.14 is still there.
#[tokio::test(start_paused = true)]
async fn a_blob_delete_races_the_pushes_of_manifests_naming_it() {
    for (pushes, again, max_preemptions) in [(1, false, 2), (2, false, 1), (1, true, 2)] {
        let scenario = format!("blob delete and {pushes} pushes, again: {again}");
        explore_holds(&scenario, max_preemptions, async |site, held| {
            let owner = Namespace::try_new("owner").unwrap();
            site.seed(&owner, held).await;
            if again {
                site.push_held(&owner, &MANIFEST).await.unwrap();
                site.delete_manifest(&owner, &MANIFEST).await.unwrap();
            }
            let (pusher, pushed_to) = (site.clone(), owner.clone());
            let refused = Rc::new(Cell::new(false));
            let push_refused = refused.clone();
            vec![
                task("push", async move {
                    let accepted = pusher.push(&pushed_to, &MANIFEST, Missing::Refuse).await?;
                    refused.set(!accepted);
                    if accepted && pushes == 2 {
                        pusher.push_held(&pushed_to, &OTHER_MANIFEST).await?;
                    }
                    Ok(())
                }),
                task("delete", async move {
                    let deleted = site.delete_blob(&owner).await;
                    match (deleted, site.readable(&owner).await?) {
                        (Ok(()), false) | (Err(Error::BlobReferenced), true) => Ok(()),
                        // The push is replacing the grant it still found.
                        (Ok(()) | Err(Error::BlobReferenced), _) if site.used(&owner).await? => {
                            Ok(())
                        }
                        // It was, and came too late.
                        (Err(Error::BlobReferenced), false) if push_refused.get() => Ok(()),
                        outcome => Err(Error::Internal(format!("the delete ends as {outcome:?}"))),
                    }
                }),
            ]
        })
        .await;
    }
}

/// A server that has yet to learn of the switch announces a manifest by the
/// reference alone. The collector may start as soon as that push has ended, in
/// the middle of the delete too.
#[tokio::test(start_paused = true)]
async fn a_blob_delete_is_refused_from_a_push_of_the_former_layout_to_its_manifest() {
    explore_holds("blob delete and former push", 3, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, held).await;
        let manifest = put_blob_direct(&site.blob_store, &IMAGE.body).await;
        let link = LinkKind::ReferencedBy(manifest.clone());
        site.metadata_store
            .insert_reference(&owner, &LAYER_DIGEST, &link)
            .await
            .unwrap();
        site.set_switched(Utc::now()).await.unwrap();
        let (pusher, pushed_to) = (site.clone(), owner.clone());
        vec![
            task("former push", async move {
                pusher
                    .metadata_store
                    .put_revision(&pushed_to, &manifest, None, None, None)
                    .await?;
                pusher.set_switched(DateTime::UNIX_EPOCH).await?;
                Ok(())
            }),
            task("delete", async move {
                match site.delete_blob(&owner).await {
                    Err(Error::BlobReferenced) if site.readable(&owner).await? => Ok(()),
                    outcome => Err(Error::Internal(format!("the delete ends as {outcome:?}"))),
                }
            }),
        ]
    })
    .await;
}

/// The client had the layer kept by asking for it, so its close replaces the
/// grant that the request is deleting; or it did so earlier, and the run that
/// closes it for that stopped at the marker.
#[tokio::test(start_paused = true)]
async fn a_blob_delete_races_the_replacement_of_its_grant() {
    for (scenario, closing) in [
        ("ask, delete and close", false),
        ("delete and close again", true),
    ] {
        explore_holds(scenario, 2, async |site, held| {
            let owner = Namespace::try_new("owner").unwrap();
            let grant = site.seed(&owner, held).await;
            if closing {
                let close = GcJob::close(&owner, &LAYER_DIGEST, grant.id());
                site.collector.run_at(&close, site.now).await.unwrap();
                let closing = OwnEntry::Closing(grant.id());
                let store = &site.metadata_store;
                store
                    .put_own(&owner, &LAYER_DIGEST, &closing)
                    .await
                    .unwrap();
            } else {
                site.condemn(&owner, grant.id()).await;
            }
            let client = site.clone();
            vec![
                task("ask, delete", async move {
                    client.advertised(&owner).await?;
                    match client.delete_blob(&owner).await {
                        Ok(()) if client.readable(&owner).await? => {
                            Err(Error::Internal("a deleted blob is readable".to_string()))
                        }
                        Ok(()) | Err(Error::BlobReferenced | Error::BlobUnknown) => Ok(()),
                        Err(e) => Err(e),
                    }
                }),
                collect("collect", &site, &["gc.close"]),
            ]
        })
        .await;
    }
}

/// Either may finish what the other began, and none claims that the blob is gone
/// before it is.
#[tokio::test(start_paused = true)]
async fn two_deletes_of_one_blob_race_each_other() {
    explore_holds("two blob deletes", 1, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, held).await;
        // Without 1.14's reference beside it, which would multiply the schedules.
        site.seed_dead_uses(&owner, &MANIFEST, Held::InPlace).await;
        let sites = [
            ("delete", site.clone()),
            ("delete too", site.moment_later()),
        ];
        sites
            .into_iter()
            .map(|(name, site)| {
                let owner = owner.clone();
                task(name, async move {
                    match site.delete_blob(&owner).await {
                        Ok(()) if site.readable(&owner).await? => {
                            Err(Error::Internal("a deleted blob is readable".to_string()))
                        }
                        Ok(()) | Err(Error::BlobUnknown) => Ok(()),
                        Err(e) => Err(e),
                    }
                })
            })
            .collect()
    })
    .await;
}

/// A mount that the source outlived long enough has a grant of its own, and
/// what the delete queued finds it.
#[tokio::test(start_paused = true)]
async fn a_blob_delete_and_its_follow_up_race_a_mount() {
    explore_holds("mount, delete, close and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, held).await;
        let (client, source) = (site.clone(), owner.clone());
        vec![
            task("mount", async move {
                let guest = Namespace::try_new("guest").unwrap();
                if client.mount(&guest, &source).await?.is_some() {
                    client.push_held(&guest, &MANIFEST).await?;
                }
                Ok(())
            }),
            task("delete", async move {
                site.delete_blob(&owner).await?;
                site.consume("gc.close").await?;
                site.consume("gc.bytes").await
            }),
        ]
    })
    .await;
}

impl Site {
    /// Whether a push may be using the layer.
    async fn used(&self, namespace: &Namespace) -> Result<bool, Error> {
        let uses = self
            .metadata_store
            .uses(namespace, &LAYER_DIGEST, self.now)
            .await?;
        Ok(!matches!(uses, Uses::Dead(_)))
    }
}

impl Site {
    /// Store the layer and `OTHER_MANIFEST` as 1.14 did long ago when a manifest
    /// alone held it.
    async fn seed_old_image(&self, owner: &Namespace) {
        let store = &self.metadata_store;
        store.set_uses_known(owner).await.unwrap();
        self.write_layer(Placement::Digest).await.unwrap();
        self.seed_old_reference(owner, &OTHER_MANIFEST).await;
        put_blob_direct(&self.blob_store, &OTHER_IMAGE.body).await;
        store
            .put_revision(owner, &OTHER_MANIFEST, None, None, None)
            .await
            .unwrap();
    }
}

/// The blob has no grant, only the reference of a manifest being deleted, and
/// a client that was told of it pushes another manifest.
#[tokio::test(start_paused = true)]
async fn a_push_adopting_a_referenced_layer_races_its_deletion() {
    explore("push, delete and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed_old_image(&owner).await;
        let (pusher, pushed_to) = (site.clone(), owner.clone());
        vec![
            task("push", async move {
                pusher.push(&pushed_to, &MANIFEST, Missing::Accept).await?;
                Ok(())
            }),
            task("delete", async move {
                site.delete_manifest(&owner, &OTHER_MANIFEST).await?;
                site.consume("gc.manifest_gone").await?;
                site.consume("gc.bytes").await
            }),
        ]
    })
    .await;
}

/// The layer has no grant either, and a client is told that it is there while
/// the only manifest that says so goes.
#[tokio::test(start_paused = true)]
async fn a_client_told_of_a_referenced_layer_can_push_while_its_manifest_is_deleted() {
    explore("ask, push, delete and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed_old_image(&owner).await;
        let (client, told) = (site.clone(), owner.clone());
        vec![
            task("ask, push", async move {
                if client.advertised(&told).await? {
                    client.push_held(&told, &MANIFEST).await?;
                }
                Ok(())
            }),
            task("delete", async move {
                site.delete_manifest(&owner, &OTHER_MANIFEST).await?;
                site.consume("gc.manifest_gone").await?;
                site.consume("gc.bytes").await
            }),
        ]
    })
    .await;
}

/// A mirror stores a manifest again before it has its layer, which makes the
/// manifest's old reference a hold, and a client mounts the layer by it.
#[tokio::test(start_paused = true)]
async fn a_mount_by_a_revived_reference_races_the_deletion_of_the_bytes() {
    explore("mirror, mount and bytes", 2, async |site| {
        let mirror = Namespace::try_new("mirror").unwrap();
        site.metadata_store.set_uses_known(&mirror).await.unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        site.seed_dead_uses(&mirror, &MANIFEST, Held::AtDigest)
            .await;
        queue_bytes(&site, Placement::Digest).await;
        let client = site.clone();
        vec![
            task("mirror, then mount", async move {
                client.push(&mirror, &MANIFEST, Missing::Accept).await?;
                let guest = Namespace::try_new("guest").unwrap();
                if client.mount(&guest, &mirror).await?.is_some() {
                    client.push_held(&guest, &MANIFEST).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.bytes"]),
        ]
    })
    .await;
}

/// A manifest may be the layer of another one. Its body comes back to the path
/// that every push of it shares, while a job left by its deletion looks there.
#[tokio::test(start_paused = true)]
async fn a_manifest_pushed_again_and_mounted_races_the_deletion_of_its_body() {
    explore("manifest again, mount and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        queue_bytes(&site, Placement::Digest).await;
        let client = site.clone();
        vec![
            task("push again, then mount", async move {
                client.push_held(&owner, &LAYER_DIGEST).await?;
                let guest = Namespace::try_new("guest").unwrap();
                if client.mount(&guest, &owner).await?.is_some() {
                    client.push_held(&guest, &MANIFEST).await?;
                }
                Ok(())
            }),
            collect("collect", &site, &["gc.bytes"]),
        ]
    })
    .await;
}

/// Its body lies where every push of the manifest writes it, and where a job
/// left by an earlier deletion of the manifest looks.
#[tokio::test(start_paused = true)]
async fn the_body_of_a_manifest_pushed_again_races_the_deletion_of_the_former_one() {
    explore("manifest again and bytes", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        queue_bytes(&site, Placement::Digest).await;
        let client = site.clone();
        vec![
            task("push again", async move {
                client.push_held(&owner, &LAYER_DIGEST).await
            }),
            collect("collect", &site, &["gc.bytes"]),
        ]
    })
    .await;
}

/// The default configuration accepts a manifest whose layer comes later. An
/// upload is evaluated only long after, but a close may be left from the
/// evaluation of an earlier hold.
#[tokio::test(start_paused = true)]
async fn a_layer_that_comes_after_its_manifest_races_the_collector() {
    explore("push, upload and collect", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.metadata_store.set_uses_known(&owner).await.unwrap();
        let id = site.upload(&owner).await;
        let evaluate = GcJob::evaluate(&owner, &LAYER_DIGEST);
        site.collector.run_at(&evaluate, site.now).await.unwrap();
        let (pusher, uploader) = (site.clone(), site.clone());
        let pushed_to = owner.clone();
        vec![
            task("push", async move {
                pusher.push(&pushed_to, &MANIFEST, Missing::Accept).await?;
                Ok(())
            }),
            task(
                "upload",
                async move { uploader.finish_upload(&owner, id).await },
            ),
            collect("collect", &site, &["gc.evaluate"]),
        ]
    })
    .await;
}

/// Each evaluates the layer once the other's keys may be there or not.
#[tokio::test(start_paused = true)]
async fn a_manifest_deleted_and_pushed_again_races_its_follow_up() {
    explore_holds("delete, push and follow up", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        site.seed(&owner, held).await;
        site.push_held(&owner, &MANIFEST).await.unwrap();
        let (pusher, pushed_to) = (site.clone(), owner.clone());
        vec![
            task("push again", async move {
                pusher.push_held(&pushed_to, &MANIFEST).await
            }),
            task("delete", async move {
                site.delete_manifest(&owner, &MANIFEST).await?;
                site.consume("gc.manifest_gone").await
            }),
        ]
    })
    .await;
}

/// 1.14 stored `first` before its layer, so nothing but the grant tells of it.
/// The walk that has it tell may run twice at once, when a server loses its
/// lease, or beside an evaluation that finds the layer unused. The manifest
/// pushed meanwhile goes again, or it would keep the layer whatever they do.
#[tokio::test(start_paused = true)]
async fn learning_what_former_manifests_use_races_a_push_and_another_step() {
    const OTHER_STEPS: [&[&str]; 2] = [&["gc.learn"], &["gc.evaluate", "gc.evaluate"]];
    for steps in OTHER_STEPS {
        let scenario = format!("learn, {} and push", steps.join(", "));
        explore(&scenario, 1, async |site| {
            let owner = Namespace::try_new("owner").unwrap();
            site.write_layer(Placement::Digest).await.unwrap();
            let store = &site.metadata_store;
            store.grant(&owner, &LAYER_DIGEST).await.unwrap();
            site.seed_former_manifest(&owner, "first", OldReference::Missing)
                .await;
            let learn = GcJob::Learn {
                namespace: owner.clone(),
            };
            for job in [learn, GcJob::evaluate(&owner, &LAYER_DIGEST)] {
                site.collector.run_at(&job, site.now).await.unwrap();
            }
            let pusher = site.clone();
            vec![
                collect("learn", &site, &["gc.learn"]),
                collect("other steps", &site.moment_later(), steps),
                task("push and delete", async move {
                    pusher.push_held(&owner, &MANIFEST).await?;
                    pusher.delete_manifest(&owner, &MANIFEST).await
                }),
            ]
        })
        .await;
    }
}

/// A close found the layer unused, for `first` told nobody. The grant was
/// condemned long ago, so nothing but the walk keeps it.
#[tokio::test(start_paused = true)]
async fn learning_what_a_former_manifest_uses_races_the_close_of_its_layer() {
    explore("learn, close and bytes", 3, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        let store = &site.metadata_store;
        store.grant(&owner, &LAYER_DIGEST).await.unwrap();
        site.seed_former_manifest(&owner, "first", OldReference::Missing)
            .await;
        site.condemn(&owner, GrantId::Legacy).await;
        let learn = GcJob::Learn { namespace: owner };
        site.collector.run_at(&learn, site.now).await.unwrap();
        vec![
            collect("learn", &site, &["gc.learn"]),
            collect("close", &site, &["gc.close", "gc.close", "gc.bytes"]),
        ]
    })
    .await;
}

/// The push is one of `first` again, which it would have tell of its layer had
/// it not been refused. The walk that meets its use is the last one of the
/// namespace.
#[tokio::test(start_paused = true)]
async fn learning_what_former_manifests_use_races_a_push_that_is_taken_back() {
    explore("learn and take a push back", 2, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        site.write_layer(Placement::Digest).await.unwrap();
        let store = &site.metadata_store;
        store.grant(&owner, &LAYER_DIGEST).await.unwrap();
        let first = site
            .seed_former_manifest(&owner, "first", OldReference::Missing)
            .await;
        let learn = GcJob::Learn {
            namespace: owner.clone(),
        };
        site.collector.run_at(&learn, site.now).await.unwrap();
        let (evaluate, due) = (
            GcJob::evaluate(&owner, &LAYER_DIGEST),
            site.now + site.metadata_store.settings.gc_window(),
        );
        site.collector.run_at(&evaluate, due).await.unwrap();
        let client = site.clone();
        vec![
            task("push", async move {
                let pushed = pushed(&owner, &first, Missing::Refuse);
                let push = Push::announce(&client.collector, &pushed, client.now).await?;
                push.withdraw().await
            }),
            collect("learn", &site, &["gc.learn"]),
        ]
    })
    .await;
}

/// A grant that is wanted stays readable while a job looks whether its bytes
/// can go, which it does for the grant's whole replacement.
#[tokio::test(start_paused = true)]
async fn a_replaced_grant_races_the_deletion_of_the_bytes() {
    explore_holds("replace and bytes", 2, async |site, held| {
        let owner = Namespace::try_new("owner").unwrap();
        let grant = site.seed(&owner, held).await;
        site.push_held(&owner, &MANIFEST).await.unwrap();
        site.condemn(&owner, grant.id()).await;
        let closing = OwnEntry::Closing(grant.id());
        let store = &site.metadata_store;
        store
            .put_own(&owner, &LAYER_DIGEST, &closing)
            .await
            .unwrap();
        queue_bytes(&site, grant.placement()).await;
        vec![
            collect("close", &site, &["gc.close"]),
            collect("bytes", &site, &["gc.bytes"]),
        ]
    })
    .await;
}

/// A session's own bytes go when nothing took them, which only its data's id
/// tells.
#[tokio::test(start_paused = true)]
async fn two_runs_of_one_deletion_race_a_mount() {
    explore("two bytes and mount", 1, async |site| {
        let owner = Namespace::try_new("owner").unwrap();
        let id = BlobId::from(UniqueId::generate());
        let placement = Placement::Id(id);
        site.write_layer(placement).await.unwrap();
        let store = &site.metadata_store;
        store.set_uses_known(&owner).await.unwrap();
        let size = LAYER.len() as u64;
        store
            .put_grant(&owner, &LAYER_DIGEST, placement, size)
            .await
            .unwrap();
        queue_bytes(&site, placement).await;
        let client = site.clone();
        vec![
            task("mount, then delete the source", async move {
                let guest = Namespace::try_new("guest").unwrap();
                if client.mount(&guest, &owner).await?.is_some() {
                    client.push_held(&guest, &MANIFEST).await?;
                }
                client.delete_blob(&owner).await
            }),
            collect("bytes", &site, &["gc.bytes"]),
            collect("bytes again", &site.moment_later(), &["gc.bytes"]),
        ]
    })
    .await;
}
