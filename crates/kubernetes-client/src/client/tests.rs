use std::fs;
use std::time::Duration;

use rcgen::{CertificateParams, KeyPair};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::spawn;
use tokio::sync::mpsc::channel;
use tokio::time::{Instant, sleep, timeout};
use url::Url;
use wiremock::matchers::{header, method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::object::Kind;

fn external(server: &MockServer) -> Client {
    Client::try_new(&Connection::External {
        api_server: Url::parse(&server.uri()).unwrap(),
        namespace: "registry".to_string(),
        tls: Box::default(),
    })
    .unwrap()
}

fn named(kind: Kind, name: &str) -> Query {
    Query {
        kind,
        selector: Selector::Name(name.to_string()),
    }
}

/// Newline-delimited watch events, as the API server streams them.
fn events(lines: &[Value]) -> String {
    let mut body = String::new();
    for line in lines {
        body.push_str(&line.to_string());
        body.push('\n');
    }
    body
}

#[tokio::test]
async fn in_cluster_lists_in_its_namespace_with_the_current_token() {
    let server = MockServer::start().await;
    let dir = tempdir().unwrap();
    let ca = CertificateParams::new(vec![])
        .unwrap()
        .self_signed(&KeyPair::generate().unwrap())
        .unwrap();
    fs::write(dir.path().join("ca.crt"), ca.pem()).unwrap();
    fs::write(dir.path().join("namespace"), "angos\n").unwrap();
    fs::write(dir.path().join("token"), "first\n").unwrap();
    let client =
        Client::from_service_account(dir.path(), Url::parse(&server.uri()).unwrap()).unwrap();

    let list = json!({
        "metadata": {"resourceVersion": "7"},
        "items": [{"metadata": {"name": "creds"}, "data": {"password": "aHVudGVyMg=="}}],
    });
    for token in ["first", "second"] {
        Mock::given(method("GET"))
            .and(path("/api/v1/namespaces/angos/secrets"))
            .and(query_param("fieldSelector", "metadata.name=creds"))
            .and(header("authorization", format!("Bearer {token}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(&list))
            .expect(1)
            .mount(&server)
            .await;
    }

    let secrets = client.list(&named(Kind::Secret, "creds")).await.unwrap();
    assert_eq!(secrets.resource_version, "7");
    assert_eq!(secrets.items[0].data["password"].expose(), b"hunter2");

    // The kubelet rotates the token in place.
    fs::write(dir.path().join("token"), "second").unwrap();
    client.list(&named(Kind::Secret, "creds")).await.unwrap();
}

/// A `ConfigMap`'s `data` is text and its `binaryData` base64, and the items
/// come back in name order, the order discovered snippets merge in.
#[tokio::test]
async fn config_maps_decode_both_maps_and_sort_by_name() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/namespaces/registry/configmaps"))
        .and(query_param("labelSelector", "angos.dev/config=main"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "metadata": {"resourceVersion": "3"},
            "items": [
                {"metadata": {"name": "20-team"}, "data": {"team.toml": "[global]"}},
                {"metadata": {"name": "10-base"}, "binaryData": {"base.toml": "W3NlcnZlcl0="}},
            ],
        })))
        .mount(&server)
        .await;

    let query = Query {
        kind: Kind::ConfigMap,
        selector: Selector::Labels("angos.dev/config=main".to_string()),
    };
    let list = external(&server).list(&query).await.unwrap();

    let names: Vec<&str> = list.items.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, ["10-base", "20-team"]);
    assert_eq!(list.items[0].data["base.toml"].expose(), b"[server]");
    assert_eq!(list.items[1].data["team.toml"].expose(), b"[global]");
}

/// A watch resumes from the last version it saw, bookmarks included, and once
/// that version expires it relists and reports a change it may have missed.
#[tokio::test]
async fn watch_resumes_from_the_last_version_and_relists_once_expired() {
    let server = MockServer::start().await;
    let watch = |version: &str| {
        Mock::given(method("GET"))
            .and(path("/api/v1/namespaces/registry/secrets"))
            .and(query_param("watch", "true"))
            .and(query_param("resourceVersion", version))
    };
    watch("10")
        .respond_with(ResponseTemplate::new(200).set_body_string(events(&[
            json!({"type": "MODIFIED", "object": {"metadata": {"resourceVersion": "11"}}}),
            json!({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "12"}}}),
        ])))
        .mount(&server)
        .await;
    watch("12")
        .respond_with(ResponseTemplate::new(200).set_body_string(events(&[json!({
            "type": "ERROR",
            "object": {"kind": "Status", "code": 410, "message": "too old resource version"},
        })])))
        .mount(&server)
        .await;
    watch("20")
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/namespaces/registry/secrets"))
        .and(query_param_is_missing("watch"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "metadata": {"resourceVersion": "20"},
            "items": [],
        })))
        .mount(&server)
        .await;

    let client = external(&server);
    let (changed, mut signals) = channel(8);
    let task = spawn(async move {
        let query = named(Kind::Secret, "creds");
        client
            .watch_changes(&query, "10".to_string(), &changed)
            .await;
    });

    for change in ["the modification", "the relist"] {
        let received = timeout(Duration::from_secs(10), signals.recv()).await;
        assert!(matches!(received, Ok(Some(()))), "no change for {change}");
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while !server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|request| {
            request
                .url
                .query_pairs()
                .any(|(key, value)| key == "resourceVersion" && value == "20")
        })
    {
        assert!(
            Instant::now() < deadline,
            "the watch never resumed at the relisted version"
        );
        sleep(Duration::from_millis(50)).await;
    }
    task.abort();
}
