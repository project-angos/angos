use std::collections::HashMap;
use std::num::NonZeroU64;

use reqwest::Client;
use url::Url;

use angos_oci::{Digest, Namespace, Reference};

use crate::event_webhook::config::{DeliveryPolicy, EventWebhookConfig};
use crate::event_webhook::dispatcher::{EventDispatcher, WebhookEndpoint};
use crate::event_webhook::event::{Event, EventKind, EventSubject};
use crate::metrics_provider;
use angos_mtls_client::ClientTls;
use angos_secret::Secret;

const TEST_DIGEST: &str = "sha256:abc1230000000000000000000000000000000000000000000000000000000000";

pub fn build_dispatcher(webhooks: HashMap<String, EventWebhookConfig>) -> EventDispatcher {
    metrics_provider::initialize_metrics();
    // Every webhook enabled for every repository: most tests exercise delivery alone.
    let global: Vec<String> = webhooks.keys().cloned().collect();
    EventDispatcher::try_new(webhooks, global, HashMap::new())
        .expect("dispatcher should build in tests")
}

/// Dispatcher over exactly one webhook registered as `name`; the remaining
/// parameters mirror [`create_test_webhook_config`].
pub fn single_hook_dispatcher(
    name: &str,
    url: &str,
    policy: DeliveryPolicy,
    token: Option<&str>,
    max_retries: u32,
) -> EventDispatcher {
    let mut webhooks = HashMap::new();
    webhooks.insert(
        name.to_string(),
        create_test_webhook_config(url, policy, token, max_retries),
    );
    build_dispatcher(webhooks)
}

pub fn create_test_event() -> Event {
    let digest: Digest = TEST_DIGEST.parse().expect("test digest should parse");
    Event::new(
        EventSubject::ManifestPush {
            digest: digest.clone(),
            reference: Reference::Digest(digest),
        },
        &Namespace::try_new("library/nginx").expect("test namespace should parse"),
        "docker-hub",
        None,
    )
}

pub fn build_endpoint(config: EventWebhookConfig) -> WebhookEndpoint {
    WebhookEndpoint {
        client: Client::new(),
        max_retries: config.max_retries(),
        url: config.url,
        policy: config.policy,
        token: config.token,
        signing_secret: config.signing_secret,
        events: config.events,
        repository_filter: config.repository_filter,
    }
}

pub fn create_test_webhook_config(
    url: &str,
    policy: DeliveryPolicy,
    token: Option<&str>,
    max_retries: u32,
) -> EventWebhookConfig {
    EventWebhookConfig {
        url: Url::parse(url).unwrap(),
        policy,
        token: token.map(|t| Secret::new(t.to_string())),
        signing_secret: None,
        timeout_ms: NonZeroU64::new(5000).unwrap(),
        max_retries: Some(max_retries),
        events: vec![EventKind::ManifestPush],
        repository_filter: None,
        tls: ClientTls::default(),
    }
}
