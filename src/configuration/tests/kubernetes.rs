use angos_kubernetes_client::{Connection, Kind, Query, Selector};
use serde_json::{Value, json};
use url::Url;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::configuration::loader::{Loader, Watch};
use crate::configuration::{Error, ServerConfig};
use crate::test_fixtures::configuration::config_toml;

fn loader(server: &MockServer, sources: &[&str]) -> Loader {
    Loader {
        sources: sources
            .iter()
            .map(|source| source.parse().unwrap())
            .collect(),
        connection: Connection::External {
            api_server: Url::parse(&server.uri()).unwrap(),
            namespace: "registry".to_string(),
            tls: Box::default(),
        },
    }
}

async fn serve(
    server: &MockServer,
    kind: Kind,
    selector: (&str, &str),
    version: &str,
    items: Value,
) {
    Mock::given(method("GET"))
        .and(path(format!(
            "/api/v1/namespaces/registry/{}",
            kind.plural()
        )))
        .and(query_param(selector.0, selector.1))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "metadata": {"resourceVersion": version},
            "items": items,
        })))
        .mount(server)
        .await;
}

/// Discovered objects merge in name order, then key order, after the sources
/// before them, and a reference reaches into an array of tables.
#[tokio::test]
async fn kubernetes_sources_merge_in_order_and_references_resolve() {
    let server = MockServer::start().await;
    let config = config_toml(
        r#"
        [[repository.hub.upstream]]
        url = "https://registry-1.docker.io"
        username = "ci"
        password = { from_secret = "hub", key = "password" }
    "#,
    );
    serve(
        &server,
        Kind::ConfigMap,
        ("fieldSelector", "metadata.name=angos-config"),
        "1",
        json!([{"metadata": {"name": "angos-config"}, "data": {"config.toml": config}}]),
    )
    .await;
    serve(
        &server,
        Kind::Secret,
        ("labelSelector", "angos.dev/config=main"),
        "2",
        json!([
            {"metadata": {"name": "20-late"}, "data": {"a.toml": "W3NlcnZlcl0KcG9ydCA9IDkwMDI="}},
            {"metadata": {"name": "10-early"}, "data": {
                "a.toml": "W3NlcnZlcl0KcG9ydCA9IDkwMDE=",
                "b.toml": "W2dsb2JhbF0KdXBkYXRlX3B1bGxfdGltZSA9IHRydWU=",
            }},
        ]),
    )
    .await;
    serve(
        &server,
        Kind::Secret,
        ("fieldSelector", "metadata.name=hub"),
        "3",
        json!([{"metadata": {"name": "hub"}, "data": {"password": "aHVudGVyMg=="}}]),
    )
    .await;

    let snapshot = loader(
        &server,
        &[
            "configmap:angos-config/config.toml",
            "secret-selector:angos.dev/config=main",
        ],
    )
    .load()
    .await
    .unwrap();

    let config = snapshot.configuration;
    let ServerConfig::Insecure(listener) = config.server else {
        panic!("expected an insecure listener");
    };
    assert_eq!(listener.port, 9002, "20-late merges after 10-early");
    assert!(config.global.update_pull_time);
    let upstream = &config.repository["hub"].upstream[0];
    let basic_auth = upstream.basic_auth.as_ref().expect("credentials");
    assert_eq!(basic_auth.password.expose(), "hunter2");

    let watch = |kind, selector, version: &str| Watch::Kubernetes {
        query: Query { kind, selector },
        resource_version: version.to_string(),
    };
    assert_eq!(
        snapshot.watches,
        [
            watch(
                Kind::ConfigMap,
                Selector::Name("angos-config".to_string()),
                "1"
            ),
            watch(Kind::Secret, Selector::Name("hub".to_string()), "3"),
            watch(
                Kind::Secret,
                Selector::Labels("angos.dev/config=main".to_string()),
                "2"
            ),
        ]
    );
}

#[tokio::test]
async fn a_missing_object_or_key_fails_the_load() {
    let server = MockServer::start().await;
    serve(
        &server,
        Kind::ConfigMap,
        ("fieldSelector", "metadata.name=angos-config"),
        "1",
        json!([{"metadata": {"name": "angos-config"}, "data": {
            "config.toml": config_toml(r#"
                [auth.token_service]
                secret_key = { from_secret = "absent", key = "signing-key" }
            "#),
        }}]),
    )
    .await;
    serve(
        &server,
        Kind::Secret,
        ("fieldSelector", "metadata.name=absent"),
        "2",
        json!([]),
    )
    .await;

    for source in [
        "configmap:angos-config/other.toml",
        "configmap:angos-config/config.toml",
    ] {
        let result = loader(&server, &[source]).load().await;
        assert!(
            matches!(result, Err(Error::NotReadable(_))),
            "{source}: {:?}",
            result.map(|_| ())
        );
    }
}
