use std::collections::HashMap;

use chrono::Utc;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use angos_secret::Secret;

use crate::event_webhook::config::DeliveryPolicy;
use crate::event_webhook::dispatcher::compute_signature;
use crate::event_webhook::dispatcher::tests::common::{
    build_dispatcher, create_test_event, create_test_webhook_config,
};

/// The one request a webhook with these secrets receives for an event.
async fn delivered(token: Option<&str>, signing_secret: Option<&str>) -> Request {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let mut config = create_test_webhook_config(&server.uri(), DeliveryPolicy::Required, token, 0);
    config.signing_secret = signing_secret.map(|secret| Secret::new(secret.to_string()));

    build_dispatcher(HashMap::from([("test-hook".to_string(), config)]))
        .dispatch(&create_test_event())
        .await
        .unwrap();

    let mut requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    requests.remove(0)
}

fn header<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    request
        .headers
        .get(name)
        .map(|value| value.to_str().unwrap())
}

/// The vector `doc/reference/event-webhooks.md` publishes for receivers.
#[test]
fn signature_matches_the_published_test_vector() {
    assert_eq!(
        compute_signature("test-secret", "1735689600", b"hello world").unwrap(),
        "ea7c7ad47c4234dfc969f0364c8e2e0bfdaea8328d82339d6e3eefcad0e44bac"
    );
}

#[tokio::test]
async fn a_signed_delivery_carries_its_timestamp_and_the_signature_over_it() {
    let request = delivered(Some("bearer"), Some("signing")).await;

    assert_eq!(header(&request, "Authorization"), Some("Bearer bearer"));
    let timestamp = header(&request, "X-Registry-Timestamp").unwrap();
    let sent_at: i64 = timestamp.parse().unwrap();
    let age = Utc::now().timestamp() - sent_at;
    assert!((0..60).contains(&age), "sent {age}s ago");
    let signature = compute_signature("signing", timestamp, &request.body).unwrap();
    assert_eq!(
        header(&request, "X-Registry-Signature-256"),
        Some(format!("sha256={signature}").as_str())
    );
}

/// The token alone signs nothing, so neither header suggests it does.
#[tokio::test]
async fn a_delivery_without_a_signing_secret_is_unsigned() {
    for (token, authorization) in [(None, None), (Some("bearer"), Some("Bearer bearer"))] {
        let request = delivered(token, None).await;

        assert_eq!(header(&request, "Authorization"), authorization);
        assert_eq!(header(&request, "X-Registry-Signature-256"), None);
        assert_eq!(header(&request, "X-Registry-Timestamp"), None);
    }
}
