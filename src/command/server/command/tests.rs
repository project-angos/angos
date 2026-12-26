use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use tempfile::{NamedTempFile, TempDir};
use tokio::time::{sleep, timeout};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use angos_oci::Namespace;

use crate::command::bootstrap::{self, StoreContext};
use crate::command::server::command::ServiceListener;
use crate::command::server::listeners::tls::tests::{build_config, init_crypto_provider};
use crate::command::server::{Command, ServerContext};
use crate::configuration::Configuration;
use crate::jobs::Queue;
use crate::jobs::store::{ClaimMode, JobEnvelope, JobStore, job_pending_path};
use crate::metrics_provider::initialize_metrics;
use crate::registry::blob_store::in_place_upload::InPlaceSession;
use crate::registry::collector::GcJob;
use crate::registry::keys::{BlobId, LAYOUT_KEY, LOST_AND_FOUND_PREFIX, Placement, UniqueId};
use crate::registry::metadata_store::layout::LayoutAccess;
use crate::registry::test_utils::{put_blob_direct, switch_to_in_place_blobs};
use crate::test_fixtures::configuration::parse_config;
use crate::test_fixtures::events::create_test_event;

// These tests build real filesystem stores, so the returned `TempDir` values
// must be kept alive for as long as the config is used. `extra` is appended
// after the `[global]` section, so it may extend it or add new tables.
fn tempdir_config(extra: &str) -> (Configuration, TempDir, TempDir) {
    initialize_metrics();
    let blobs = TempDir::new().unwrap();
    let meta = TempDir::new().unwrap();
    let toml = format!(
        r#"
        [blob_store.fs]
        root_dir = "{blobs}"

        [metadata_store.fs]
        root_dir = "{meta}"

        [cache.memory]

        [server]
        bind_address = "127.0.0.1"
        port = 8080

        [global]
        update_pull_time = false

        {extra}
    "#,
        blobs = blobs.path().display(),
        meta = meta.path().display(),
    );
    (parse_config(&toml).unwrap(), blobs, meta)
}

fn create_config_with_webhook(url: &str) -> (Configuration, TempDir, TempDir) {
    tempdir_config(&format!(
        r#"
        event_webhooks = ["test_hook"]

        [event_webhook.test_hook]
        url = "{url}"
        policy = "optional"
        events = ["manifest.push"]
    "#
    ))
}

/// The live context of a command built from an insecure-listener config.
fn context(command: &Command) -> Arc<ServerContext> {
    let ServiceListener::Insecure(listener) = &command.listener else {
        panic!("test commands listen insecurely");
    };
    listener.context.load_full()
}

#[tokio::test]
async fn test_hot_reload_adds_and_removes_webhook_via_command() {
    let has_dispatcher = |command: &Command| context(command).registry.event_dispatcher().is_some();
    let (config, _blobs, _meta) = tempdir_config("");
    let command = Command::try_new(&config).await.unwrap();
    assert!(!has_dispatcher(&command));

    let (with_hook, _hook_blobs, _hook_meta) =
        create_config_with_webhook("https://example.com/webhook");
    command.notify_config_change(&with_hook).await.unwrap();
    assert!(has_dispatcher(&command));

    command.notify_config_change(&config).await.unwrap();
    assert!(!has_dispatcher(&command));
}

/// Each generation delivers to its own webhook: a request the old context
/// started is not redirected by the reload, and the new one never reaches the
/// old URL (each server expects exactly one delivery).
#[tokio::test]
async fn test_hot_reload_inflight_old_dispatcher_still_works() {
    let server_old = MockServer::start().await;
    let server_new = MockServer::start().await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server_old)
        .await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server_new)
        .await;

    let (config_old, _blobs_old, _meta_old) = create_config_with_webhook(&server_old.uri());
    let command = Command::try_new(&config_old).await.unwrap();

    let old_context = context(&command);

    let (config_new, _blobs_new, _meta_new) = create_config_with_webhook(&server_new.uri());
    command.notify_config_change(&config_new).await.unwrap();

    old_context
        .registry
        .dispatch_events(&[create_test_event()])
        .await
        .unwrap();

    let new_context = context(&command);
    new_context
        .registry
        .dispatch_events(&[create_test_event()])
        .await
        .unwrap();
}

#[tokio::test]
async fn test_command_shutdown_drains_in_flight_async_delivery() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
        .expect(1)
        .mount(&server)
        .await;

    let (config, _blobs, _meta) = create_config_with_webhook(&server.uri());
    let command = Command::try_new(&config).await.unwrap();

    let context = context(&command);
    context
        .registry
        .dispatch_events(&[create_test_event()])
        .await
        .unwrap();
    drop(context);

    command.shutdown_with_timeout(Duration::from_secs(10)).await;

    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        1,
        "Command::shutdown() must drain in-flight async webhook deliveries"
    );
}

fn create_tls_config() -> (
    Configuration,
    TempDir,
    TempDir,
    (NamedTempFile, NamedTempFile, NamedTempFile),
) {
    let (_, temp_files) = build_config(false);
    let (config, blobs, meta) = tempdir_config(&format!(
        r#"
        [server.tls]
        server_certificate_bundle = "{cert}"
        server_private_key = "{key}"
    "#,
        cert = temp_files.0.path().display(),
        key = temp_files.1.path().display(),
    ));

    (config, blobs, meta, temp_files)
}

#[tokio::test]
async fn test_notify_config_change_insecure_to_tls_does_not_fail() {
    init_crypto_provider();

    let (insecure_config, _blobs, _meta) = tempdir_config("");
    let command = Command::try_new(&insecure_config).await.unwrap();

    let (tls_config, _tls_blobs, _tls_meta, _temp_files) = create_tls_config();
    let result = command.notify_config_change(&tls_config).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn test_notify_config_change_tls_to_insecure_does_not_fail() {
    init_crypto_provider();

    let (tls_config, _tls_blobs, _tls_meta, _temp_files) = create_tls_config();
    let command = Command::try_new(&tls_config).await.unwrap();

    let (insecure_config, _blobs, _meta) = tempdir_config("");
    let result = command.notify_config_change(&insecure_config).await;

    assert!(result.is_ok());
}

/// Refuses `refused` after its registry is built, then checks that the running
/// loops stay installed, that none started on the refused queue, and that the
/// refused store did not switch.
async fn assert_refused_without_new_loops(command: &Command, refused: &Configuration) {
    let StoreContext { metadata_store, .. } =
        bootstrap::maintenance_context(refused, /* dry_run= */ false)
            .await
            .unwrap();
    let refused_queue = JobStore::new(&metadata_store, "test", ClaimMode::Atomic);
    // An index loop claims this on its first poll and dead-letters the kind.
    refused_queue
        .enqueue(JobEnvelope::try_new(Queue::Index, "test.foreign", "lock", &()).unwrap())
        .await
        .unwrap();
    let running = command.in_process_loops.load_full();

    assert!(command.notify_config_change(refused).await.is_err());

    assert!(
        Arc::ptr_eq(&running, &command.in_process_loops.load_full()),
        "a refused reload must keep the running loops"
    );
    sleep(Duration::from_millis(500)).await;
    assert_eq!(
        refused_queue.count_pending(Queue::Index, 0).await.unwrap(),
        1,
        "no loop may drain the queue of a refused configuration"
    );
    let store = metadata_store.object_store();
    assert!(!store.exists(LAYOUT_KEY).await.unwrap());
}

#[tokio::test]
async fn a_reload_refused_by_the_server_context_starts_no_loops() {
    let (config, _blobs, _meta) = tempdir_config("");
    let command = Command::try_new(&config).await.unwrap();

    let (colliding, _colliding_blobs, _colliding_meta) = tempdir_config(
        r#"
        in_place_blobs = true

        [auth.identity.ci]
        username = "github-actions"
        password = "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHQ"

        [auth.oidc.github-actions]
        issuer = "https://token.actions.githubusercontent.com"
    "#,
    );
    assert_refused_without_new_loops(&command, &colliding).await;
}

#[tokio::test]
async fn a_reload_refused_by_its_certificate_starts_no_loops() {
    init_crypto_provider();
    let (config, _blobs, _meta, _temp_files) = create_tls_config();
    let command = Command::try_new(&config).await.unwrap();

    let (missing_cert, _missing_blobs, _missing_meta) = tempdir_config(
        r#"
        in_place_blobs = true

        [server.tls]
        server_certificate_bundle = "/nonexistent/cert.pem"
        server_private_key = "/nonexistent/key.pem"
    "#,
    );
    assert_refused_without_new_loops(&command, &missing_cert).await;
}

/// Wait until `done` holds, for as long as a loop may take to get there.
async fn wait_for(what: &str, done: impl AsyncFn() -> bool) {
    let waited = timeout(Duration::from_secs(20), async {
        while !done().await {
            sleep(Duration::from_millis(20)).await;
        }
    });
    waited.await.unwrap_or_else(|_| panic!("not {what}"));
}

/// `angos worker` leaves the gc queue to the servers, so they drain it even
/// where it drains the others.
#[tokio::test]
async fn every_server_keeps_a_switched_store_clean() {
    for extra in ["", "[global.job_queue]"] {
        let (config, _blobs, _meta) = tempdir_config(extra);
        let StoreContext {
            blob_store,
            metadata_store,
            ..
        } = bootstrap::maintenance_context(&config, /* dry_run= */ false)
            .await
            .unwrap();
        switch_to_in_place_blobs(&metadata_store).await;
        let (blobs, meta) = (blob_store.object_store(), metadata_store.object_store());

        let orphan = put_blob_direct(&blob_store, b"orphan").await;
        let bytes = GcJob::Bytes {
            digest: orphan.clone(),
            placement: Placement::Digest,
        };
        let envelope = JobEnvelope::try_new(Queue::Gc, "gc.bytes", "gc.orphan", &bytes).unwrap();
        let queue = JobStore::new(&metadata_store, "test", ClaimMode::Atomic);
        queue.enqueue(envelope).await.unwrap();
        // As a scrub of 1.14, which knows no such queue, leaves it.
        let [job] = &queue.list_pending(Queue::Gc, 2).await.unwrap()[..] else {
            panic!("one job");
        };
        let job = job_pending_path(Queue::Gc.as_str(), job);
        let taken = format!("{LOST_AND_FOUND_PREFIX}/{job}");
        meta.move_object(&job, &taken).await.unwrap();

        let abandoned = BlobId::from(UniqueId::at(DateTime::UNIX_EPOCH));
        let namespace = Namespace::try_new("app").unwrap();
        let mut session = InPlaceSession::try_new(&namespace, None).unwrap();
        session.last_activity = DateTime::UNIX_EPOCH;
        blob_store
            .put_in_place_session(abandoned, &session)
            .await
            .unwrap();

        let command = Command::try_new(&config).await.unwrap();
        wait_for("restored and drained", async || {
            blob_store.size(&orphan).await.is_err()
        })
        .await;
        wait_for("swept", async || {
            !blobs.exists(&abandoned.session_path()).await.unwrap()
        })
        .await;

        // Its loops end with it.
        command.shutdown_with_timeout(Duration::from_secs(10)).await;
        let envelope = JobEnvelope::try_new(Queue::Gc, "gc.bytes", "gc.late", &bytes).unwrap();
        queue.enqueue(envelope).await.unwrap();
        sleep(Duration::from_millis(300)).await;
        assert_eq!(queue.count_pending(Queue::Gc, 0).await.unwrap(), 1);
    }
}

/// The default stays on the layout of 1.14, which knows nothing of what a
/// switched store needs done.
#[tokio::test]
async fn a_store_switches_with_the_server_that_is_told_to() {
    let (mut config, _blobs, _meta) = tempdir_config("");
    let StoreContext { metadata_store, .. } =
        bootstrap::maintenance_context(&config, /* dry_run= */ false)
            .await
            .unwrap();
    let store = metadata_store.object_store();
    let command = Command::try_new(&config).await.unwrap();

    let queue = JobStore::new(&metadata_store, "test", ClaimMode::Atomic);
    let job = JobEnvelope::try_new(Queue::Gc, "test.foreign", "lock", &()).unwrap();
    queue.enqueue(job).await.unwrap();
    sleep(Duration::from_millis(500)).await;
    assert_eq!(queue.count_pending(Queue::Gc, 0).await.unwrap(), 1);
    assert!(!store.exists(LAYOUT_KEY).await.unwrap());

    config.global.in_place_blobs = LayoutAccess::Switch;
    command.notify_config_change(&config).await.unwrap();
    wait_for("switched", async || store.exists(LAYOUT_KEY).await.unwrap()).await;
    // The loops that began then dead-letter the foreign job.
    wait_for("drained", async || {
        queue.count_pending(Queue::Gc, 0).await.unwrap() == 0
    })
    .await;
}
