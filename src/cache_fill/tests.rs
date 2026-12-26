use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use url::Url;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use angos_cache::Config as CacheConfig;
use angos_mtls_client::ClientTls;
use angos_oci::{Digest, Namespace};

use crate::cache_fill::{CACHE_ACTOR, CacheFillJobHandler, build_envelope};
use crate::event_webhook::config::{DeliveryPolicy, EventWebhookConfig};
use crate::event_webhook::dispatcher::EventDispatcher;
use crate::event_webhook::event::EventKind;
use crate::jobs::store::JobHandler;
use crate::registry::Error as RegistryError;
use crate::registry::Repository;
use crate::registry::blob_store::BlobStore;
use crate::registry::collector::Collector;
use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository::Config;
use crate::registry::repository_resolver::RepositoryResolver;
use crate::registry::test_utils::{
    FsTestStack, fs_test_stack, put_blob_direct, single_repo_resolver, test_job_store,
};
use crate::test_fixtures::client::test_client_config;

/// A resolver over `mirror`, a pull-through repository of `upstream`.
async fn mirror(upstream: &MockServer) -> Arc<RepositoryResolver> {
    let config = Config {
        upstream: vec![test_client_config(upstream.uri())],
        ..Default::default()
    };
    let cache_backend = CacheConfig::Memory.to_backend().unwrap();
    let repository = Repository::try_new(
        "mirror",
        &config,
        &cache_backend,
        DEFAULT_MAX_MANIFEST_SIZE_BYTES,
    )
    .await
    .unwrap();
    single_repo_resolver("mirror", repository)
}

/// An upstream serving `content` as the blob `mirror/app` pulls.
async fn upstream_serving(content: &[u8]) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!(
            "/v2/app/blobs/{}",
            Digest::sha256_of_bytes(content)
        )))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(content))
        .mount(&server)
        .await;
    server
}

fn collector_over(blob_store: &Arc<BlobStore>, metadata_store: &Arc<MetadataStore>) -> Collector {
    let jobs = test_job_store(metadata_store);
    Collector::new(blob_store.clone(), metadata_store.clone(), jobs)
}

/// A fill makes the blob visible to the namespace and emits one `blob.push`
/// with the internal `cache` actor.
#[tokio::test]
async fn cache_fill_emits_blob_push_with_internal_actor() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let webhook = EventWebhookConfig {
        url: Url::parse(&server.uri()).unwrap(),
        policy: DeliveryPolicy::Required,
        token: None,
        signing_secret: None,
        timeout_ms: 5_000,
        max_retries: Some(0),
        events: vec![EventKind::BlobPush],
        repository_filter: None,
        tls: ClientTls::default(),
    };
    let mut webhooks = HashMap::new();
    webhooks.insert("cache-hook".to_string(), webhook);
    let dispatcher =
        EventDispatcher::try_new(webhooks, vec!["cache-hook".to_string()], HashMap::new())
            .expect("dispatcher build");

    let FsTestStack {
        dir: _dir,
        metadata_store,
        blob_store,
    } = fs_test_stack();
    let content = b"upstream blob bytes";
    let upstream = upstream_serving(content).await;
    let namespace = Namespace::try_new("mirror/app").unwrap();
    let digest = Digest::sha256_of_bytes(content);

    let handler = CacheFillJobHandler::new(
        mirror(&upstream).await,
        collector_over(&blob_store, &metadata_store),
        Some(Arc::new(dispatcher)),
        u64::MAX,
    );
    let envelope = build_envelope(&namespace, &digest).unwrap();
    handler.execute(&envelope).await.expect("cache fill");

    assert!(
        metadata_store.owns(&namespace, &digest).await.unwrap(),
        "the fill must grant the namespace a reference"
    );

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1, "the fill must emit one event");
    let event: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(event["kind"], "blob.push");
    assert_eq!(event["digest"], digest.to_string());
    assert_eq!(
        event["actor"]["internal"], CACHE_ACTOR,
        "cache-fill events must carry the internal actor; got {event}"
    );
}

/// Bytes another namespace stored are no proof the upstream holds them, so a
/// fill the upstream cannot serve grants nothing.
#[tokio::test]
async fn a_fill_grants_no_stored_bytes_the_upstream_does_not_serve() {
    let stack = fs_test_stack();
    let upstream = MockServer::start().await;
    let digest = put_blob_direct(&stack.blob_store, b"another tenant's private layer").await;
    let namespace = Namespace::try_new("mirror/app").unwrap();

    let handler = CacheFillJobHandler::new(
        mirror(&upstream).await,
        collector_over(&stack.blob_store, &stack.metadata_store),
        None,
        u64::MAX,
    );
    let result = handler.fill(&namespace, &digest).await;

    assert!(
        matches!(result, Err(RegistryError::BlobUnknown)),
        "got: {result:?}"
    );
    assert!(
        !stack
            .metadata_store
            .can_read(&namespace, &digest)
            .await
            .unwrap(),
        "the namespace must not read bytes its upstream never served"
    );
}

/// The upstream's declared length is refused against `max_blob_size` before a
/// byte is staged.
#[tokio::test]
async fn a_fill_refuses_a_blob_past_max_blob_size() {
    let stack = fs_test_stack();
    let content = b"nine byte";
    let upstream = upstream_serving(content).await;
    let namespace = Namespace::try_new("mirror/app").unwrap();
    let digest = Digest::sha256_of_bytes(content);

    let handler = CacheFillJobHandler::new(
        mirror(&upstream).await,
        collector_over(&stack.blob_store, &stack.metadata_store),
        None,
        8,
    );
    let result = handler.fill(&namespace, &digest).await;

    assert!(
        matches!(result, Err(RegistryError::BlobBodyTooLarge { limit: 8 })),
        "got: {result:?}"
    );
    assert!(
        stack.blob_store.size(&digest).await.is_err(),
        "a refused fill must store nothing"
    );
}
