use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use angos_mtls_client::Pem;
use wiremock::matchers::{body_json, header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::common::{
    build_dispatcher, create_test_event, create_test_webhook_config, single_hook_dispatcher,
};
use crate::configuration::RegexPattern;
use crate::event_webhook::config::DeliveryPolicy;
use crate::event_webhook::dispatcher::EventDispatcher;
use crate::metrics_provider::{initialize_metrics, metrics_provider};

/// The client carries the webhook's TLS settings: an unreadable CA bundle
/// fails the dispatcher instead of being ignored.
#[test]
fn an_unreadable_ca_bundle_fails_the_dispatcher() {
    let mut config = create_test_webhook_config(
        "https://example.com/webhook",
        DeliveryPolicy::Optional,
        None,
        0,
    );
    config.tls.server_ca_bundle = Some(Pem::File(PathBuf::from("/nonexistent/ca.pem")));
    let webhooks = HashMap::from([("hook".to_string(), config)]);
    assert!(EventDispatcher::try_new(webhooks, Vec::new(), HashMap::new()).is_err());
}

#[tokio::test]
async fn dispatch_sends_post_with_json_body_and_event_kind_header() {
    let server = MockServer::start().await;
    let event = create_test_event();
    let expected_body = serde_json::to_value(&event).unwrap();

    Mock::given(method("POST"))
        .and(body_json(&expected_body))
        .and(header("content-type", "application/json"))
        .and(header("X-Registry-Event", "manifest.push"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let dispatcher = single_hook_dispatcher(
        "test-hook",
        &server.uri(),
        DeliveryPolicy::Required,
        None,
        0,
    );
    let result = dispatcher.dispatch(&event).await;
    assert!(result.is_ok());
}

/// An event reaches the webhooks its repository names, else the global ones,
/// so a webhook no list names never fires.
#[tokio::test]
async fn dispatch_reaches_only_the_webhooks_the_repository_enables() {
    initialize_metrics();
    let (audit, slack, unused) = (
        MockServer::start().await,
        MockServer::start().await,
        MockServer::start().await,
    );
    for (server, deliveries) in [(&audit, 1), (&slack, 1), (&unused, 0)] {
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(deliveries)
            .mount(server)
            .await;
    }
    let webhooks = [("audit", &audit), ("slack", &slack), ("unused", &unused)]
        .into_iter()
        .map(|(name, server)| {
            let config =
                create_test_webhook_config(&server.uri(), DeliveryPolicy::Required, None, 0);
            (name.to_string(), config)
        })
        .collect();
    let dispatcher = EventDispatcher::try_new(
        webhooks,
        vec!["slack".to_string()],
        HashMap::from([("docker-hub".to_string(), vec!["audit".to_string()])]),
    )
    .unwrap();

    // `docker-hub` names its own; a namespace under no repository gets the global.
    let named = create_test_event();
    let mut unmatched = create_test_event();
    unmatched.repository = String::new();
    dispatcher.dispatch(&named).await.unwrap();
    dispatcher.dispatch(&unmatched).await.unwrap();
}

#[tokio::test]
async fn dispatch_skips_webhook_for_non_matching_repository() {
    let server = MockServer::start().await;
    let event = create_test_event(); // repository = "docker-hub"

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let mut webhooks = HashMap::new();
    let mut config = create_test_webhook_config(&server.uri(), DeliveryPolicy::Required, None, 0);
    config.repository_filter = Some(vec![RegexPattern::compile("^internal/.*").unwrap()]);
    webhooks.insert("test-hook".to_string(), config);

    let dispatcher = build_dispatcher(webhooks);
    let result = dispatcher.dispatch(&event).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn dispatch_records_delivery_metrics() {
    let server = MockServer::start().await;
    let event = create_test_event();

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let dispatcher = single_hook_dispatcher(
        "metrics-hook",
        &server.uri(),
        DeliveryPolicy::Required,
        None,
        0,
    );
    let counter = metrics_provider()
        .event_webhook_deliveries
        .with_label_values(&["metrics-hook", "manifest.push", "success"]);
    let histogram = metrics_provider()
        .event_webhook_delivery_duration
        .with_label_values(&["metrics-hook", "manifest.push"]);
    let (before, samples_before) = (counter.get(), histogram.get_sample_count());

    dispatcher.dispatch(&event).await.unwrap();

    assert_eq!(counter.get(), before + 1);
    assert_eq!(histogram.get_sample_count(), samples_before + 1);

    // Both must be exported by the same registry /metrics serves.
    let payload = metrics_provider().gather().unwrap();
    let text = String::from_utf8(payload).unwrap();
    assert!(text.contains("event_webhook_deliveries_total"), "{text}");
    assert!(
        text.contains("event_webhook_delivery_duration_seconds"),
        "{text}"
    );
}

#[tokio::test]
async fn dispatch_delivers_to_all_endpoints_despite_required_failure() {
    let failing = MockServer::start().await;
    let succeeding = MockServer::start().await;
    let event = create_test_event();

    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&failing)
        .await;

    // Regardless of endpoint iteration order, the succeeding hook must get its
    // delivery even though the failing required hook errors the dispatch.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&succeeding)
        .await;

    let mut webhooks = HashMap::new();
    webhooks.insert(
        "failing-hook".to_string(),
        create_test_webhook_config(&failing.uri(), DeliveryPolicy::Required, None, 0),
    );
    webhooks.insert(
        "succeeding-hook".to_string(),
        create_test_webhook_config(&succeeding.uri(), DeliveryPolicy::Required, None, 0),
    );
    let dispatcher = build_dispatcher(webhooks);

    let result = dispatcher.dispatch(&event).await;
    assert!(
        result.is_err(),
        "the failing required hook must surface an error"
    );
}

/// One event's synchronous webhooks are delivered together, so the client
/// waits for the slowest rather than for their sum.
#[tokio::test]
async fn dispatch_delivers_to_the_endpoints_concurrently() {
    let delay = Duration::from_secs(1);
    let mut webhooks = HashMap::new();
    let mut servers = Vec::new();
    for name in ["first-hook", "second-hook"] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(delay))
            .expect(1)
            .mount(&server)
            .await;
        webhooks.insert(
            name.to_string(),
            create_test_webhook_config(&server.uri(), DeliveryPolicy::Required, None, 0),
        );
        servers.push(server);
    }
    let dispatcher = build_dispatcher(webhooks);

    let start = Instant::now();
    let result = dispatcher.dispatch(&create_test_event()).await;
    let elapsed = start.elapsed();

    assert!(result.is_ok(), "{result:?}");
    assert!(
        elapsed < 2 * delay,
        "two deliveries in turn take at least {:?}, took {elapsed:?}",
        2 * delay
    );
}
