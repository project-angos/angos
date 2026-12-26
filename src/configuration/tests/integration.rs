use std::io::Write;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use angos_cache::Config as CacheConfig;
use angos_kubernetes_client::Connection;
use angos_mtls_client::Pem;
use tempfile::NamedTempFile;

use crate::configuration::listeners::ClientAuth;
use crate::configuration::loader::Loader;
use crate::configuration::source::Source;
use crate::configuration::{Error, ServerConfig};
use crate::policy::AccessMode;
use crate::registry::blob_store::{BlobStoreConfig, FsBackendConfig};
use crate::registry::metadata_store::layout::LayoutAccess;
use crate::replication::ReplicationMode;
use crate::test_fixtures::configuration::parse_config;

#[test]
fn test_load_minimal_config() {
    let config = r#"
    [server]
    bind_address = "0.0.0.0"

    [blob_store.fs]
    root_dir = "/var/lib/registry"
    "#;

    let config = parse_config(config).unwrap();

    assert_eq!(
        config.global.max_concurrent_requests,
        NonZeroUsize::new(64).unwrap()
    );
    assert!(!config.global.update_pull_time);

    let ServerConfig::Insecure(server_config) = config.server else {
        panic!("Expected Insecure server config");
    };

    let bind_address = server_config.bind_address.to_string();
    assert_eq!(bind_address, "0.0.0.0".to_string());
    assert_eq!(server_config.port, 8000);
    assert_eq!(server_config.query_timeout.get(), 3600);
    assert_eq!(server_config.query_timeout_grace_period.get(), 60);

    assert_eq!(config.cache, CacheConfig::Memory);
    assert_eq!(
        config.blob_store,
        BlobStoreConfig::FS(FsBackendConfig {
            root_dir: PathBuf::from("/var/lib/registry"),
            sync_to_disk: false,
        })
    );

    assert!(config.auth.identity.is_empty());
    assert!(config.repository.is_empty());
    assert!(config.observability.is_none());
}

/// A `[blob_store]` is mandatory: defaulting to the working directory would
/// write blobs to a container's ephemeral layer and lose them on restart.
#[test]
fn a_configuration_without_a_blob_store_is_refused() {
    let error = parse_config(
        r#"
    [server]
    bind_address = "0.0.0.0"
    "#,
    )
    .expect_err("a configuration naming no storage must not load");

    assert!(
        format!("{error}").contains("blob_store"),
        "the error must name the missing section, got: {error}"
    );
}

#[test]
fn an_empty_blob_store_root_is_refused() {
    let error = parse_config(
        r#"
    [server]
    bind_address = "0.0.0.0"

    [blob_store.fs]
    root_dir = ""
    "#,
    )
    .expect_err("an empty root_dir must not load");

    assert!(
        format!("{error}").contains("root_dir"),
        "the error must name the offending key, got: {error}"
    );
}

#[test]
fn test_repository_config() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [auth.webhook.repo-auth]
    url = "https://auth.example.com/authorize"
    timeout_ms = 1000

    [event_webhook.repo-events]
    url = "https://events.example.com/hook"
    policy = "optional"
    events = ["manifest.push"]

    [repository.myapp]
    immutable_tags = true
    immutable_tags_exclusions = ["dev"]
    authorization_webhook = "repo-auth"
    event_webhooks = ["repo-events"]

    [[repository.myapp.upstream]]
    url = "https://registry.example.com"
    max_redirect = 3
    username = "mirror"
    password = "secret"

    [repository.myapp.access_policy]
    default = "allow"
    rules = ["identity.username == 'admin'"]

    [repository.myapp.retention_policy]
    rules = ["image.tag == 'latest'"]
    "#;

    let config = parse_config(config).unwrap();
    assert_eq!(config.repository.len(), 1);
    let repo = &config.repository["myapp"];
    assert_eq!(repo.upstream.len(), 1);
    assert_eq!(repo.upstream[0].url, "https://registry.example.com");
    assert_eq!(repo.upstream[0].max_redirect, 3);
    let auth = repo.upstream[0].basic_auth.as_ref().unwrap();
    assert_eq!(auth.username, "mirror");
    assert_eq!(auth.password.expose(), "secret");
    let access_policy = repo.access_policy.as_ref().unwrap();
    assert_eq!(access_policy.default, Some(AccessMode::Allow));
    assert_eq!(access_policy.rules.len(), 1);
    assert_eq!(repo.retention_policy.rules.len(), 1);
    assert!(repo.immutable_tags);
    assert_eq!(repo.immutable_tags_exclusions.len(), 1);
    assert_eq!(repo.immutable_tags_exclusions[0].as_source(), "dev");
    assert_eq!(repo.authorization_webhook.as_deref(), Some("repo-auth"));
    assert_eq!(repo.event_webhooks, ["repo-events"]);
}

#[test]
fn test_repository_downstream_config() {
    // Downstream tables must parse through the full Configuration, including
    // the repository map visitor and the flattened RegistryClientConfig.
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [[repository.myapp.downstream]]
    name = "instance-b"
    url = "https://angos-eu.example.com"
    username = "replicator"
    password = "s3cret"
    mode = "event-only"
    namespace_filter = ["^nginx/.*"]
    max_concurrent_pushes = 8
    prune = true
    "#;

    let config = parse_config(config).unwrap();
    let repo = &config.repository["myapp"];
    assert_eq!(repo.downstream.len(), 1);
    let downstream = &repo.downstream[0];
    assert_eq!(downstream.name, "instance-b");
    assert_eq!(downstream.client.url, "https://angos-eu.example.com");
    let auth = downstream.client.basic_auth.as_ref().unwrap();
    assert_eq!(auth.username, "replicator");
    assert_eq!(auth.password.expose(), "s3cret");
    assert_eq!(downstream.mode, ReplicationMode::EventOnly);
    assert_eq!(downstream.namespace_filter.len(), 1);
    assert_eq!(downstream.namespace_filter[0].as_source(), "^nginx/.*");
    assert_eq!(downstream.max_concurrent_pushes, NonZeroUsize::new(8));
    assert!(downstream.prune);
}

#[test]
fn test_repository_downstream_rejects_partial_mtls() {
    // The mTLS-pairing validation must fire through the full parse too.
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [[repository.myapp.downstream]]
    name = "instance-b"
    url = "https://angos-eu.example.com"
    client_certificate = "cert.pem"
    "#;

    let result = parse_config(config);
    assert!(
        result.is_err(),
        "partial mTLS in a downstream must be rejected at full-config parse"
    );
}

#[test]
fn test_invalid_toml_format() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server
    bind_address = "0.0.0.0"
    "#;

    let result = parse_config(config);
    assert!(matches!(result, Err(Error::InvalidFormat(_))), "{result:?}");
}

#[test]
fn test_tls_config_with_client_ca() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"
    port = 8443

    [server.tls]
    server_certificate_bundle = "server.pem"
    server_private_key = "server.key"
    client_ca_bundle = "ca.pem"
    "#;

    let config = parse_config(config).unwrap();
    match config.server {
        ServerConfig::Tls(tls_config) => {
            assert_eq!(
                tls_config.tls.server_certificate_bundle,
                Pem::File(PathBuf::from("server.pem"))
            );
            assert_eq!(
                tls_config.tls.server_private_key,
                Pem::File(PathBuf::from("server.key"))
            );
            assert_eq!(
                tls_config.tls.client_ca_bundle,
                Some(Pem::File(PathBuf::from("ca.pem")))
            );
            assert_eq!(tls_config.tls.client_auth, ClientAuth::Optional);
        }
        ServerConfig::Insecure(_) => panic!("Expected TLS server config"),
    }
}

#[tokio::test]
async fn test_load_from_file() {
    let config_content = r#"
    [server]
    bind_address = "127.0.0.1"
    port = 8080

    [global]
    max_concurrent_requests = 8

    [blob_store.fs]
    root_dir = "/data/registry"
    "#;

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(config_content.as_bytes()).unwrap();
    temp_file.flush().unwrap();

    let loader = Loader {
        sources: vec![Source::File(temp_file.path().to_path_buf())],
        connection: Connection::InCluster,
    };
    let config = loader.load().await.unwrap().configuration;
    assert_eq!(
        config.global.max_concurrent_requests,
        NonZeroUsize::new(8).unwrap()
    );

    match config.server {
        ServerConfig::Insecure(server_config) => {
            assert_eq!(server_config.bind_address.to_string(), "127.0.0.1");
            assert_eq!(server_config.port, 8080);
        }
        ServerConfig::Tls(_) => panic!("Expected Insecure server config"),
    }
}

#[tokio::test]
async fn test_load_from_nonexistent_file() {
    let loader = Loader {
        sources: vec![Source::File("/nonexistent/path/to/config.toml".into())],
        connection: Connection::InCluster,
    };
    let result = loader.load().await.map(|snapshot| snapshot.configuration);
    assert!(matches!(result, Err(Error::NotReadable(_))), "{result:?}");
}

// No storage backend gates the durable queue at config time; the startup
// claim-support probe enforces the real precondition.
#[test]
fn job_queue_accepted() {
    let config = r#"
    [server]
    bind_address = "0.0.0.0"

    [global.job_queue]

    [blob_store.s3]
    bucket = "blob-bucket"
    region = "us-east-1"
    endpoint = "https://s3.amazonaws.com"
    access_key_id = "key"
    secret_key = "secret"
    "#;

    assert!(
        parse_config(config).is_ok(),
        "durable queue must be accepted"
    );
}

#[test]
fn event_webhook_valid_global_reference_loads() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [global]
    event_webhooks = ["my-hook"]

    [event_webhook.my-hook]
    url = "https://example.com/hook"
    policy = "optional"
    events = ["manifest.push"]
    "#;

    let config = parse_config(config).unwrap();
    assert!(config.event_webhook.contains_key("my-hook"));
}

#[test]
fn event_webhook_empty_events_list_fails_load() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [event_webhook.silent]
    url = "https://example.com/hook"
    policy = "required"
    events = []
    "#;

    let result = parse_config(config);
    let err = result.expect_err("event webhook with empty events list must fail to load");
    assert!(
        err.to_string().contains("silent"),
        "Error must identify the offending webhook by name: {err}"
    );
}

/// A `[server.tls]` section that does not parse must fail the load: falling
/// back to plaintext would silently downgrade a registry asked to serve TLS.
#[test]
fn incomplete_tls_section_is_rejected_rather_than_downgraded() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [server.tls]
    server_certificate_bundle = "server.pem"
    "#;

    let result = parse_config(config);

    assert!(
        matches!(result, Err(Error::InvalidFormat(_))),
        "a partial TLS section must be an error, got {result:?}"
    );
}

/// The `client_auth` cross-check is only reachable if a failed TLS parse is an
/// error rather than a fallback.
#[test]
fn required_client_auth_without_a_ca_bundle_is_rejected() {
    let config = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [server]
    bind_address = "0.0.0.0"

    [server.tls]
    server_certificate_bundle = "server.pem"
    server_private_key = "server.key"
    client_auth = "required"
    "#;

    let result = parse_config(config);

    let Err(Error::InvalidFormat(message)) = result else {
        panic!("expected a format error, got {result:?}");
    };
    assert!(
        message.contains("client_ca_bundle"),
        "the error must name the missing key: {message}"
    );
}

#[test]
fn the_collector_waits_out_the_longest_request() {
    const FS: &str = "[blob_store.fs]\nroot_dir = \"/var/lib/registry\"";
    let windows = |global: &str, server: &str, stores: &str| {
        let config = format!(
            r#"
            [global]
            {global}

            [server]
            bind_address = "0.0.0.0"
            {server}

            {stores}
            "#
        );
        parse_config(&config).map(|config| {
            (
                config.request_window_secs().get(),
                config.gc_window_secs().get(),
            )
        })
    };
    let short = "query_timeout = 10\nquery_timeout_grace_period = 5";
    let tls = "[server.tls]\nserver_certificate_bundle = \"server.pem\"\n\
               server_private_key = \"server.key\"";
    let s3 = |store: &str, timeouts: &str| {
        format!(
            r#"
            [{store}.s3]
            access_key_id = "key"
            secret_key = "secret"
            endpoint = "http://localhost:9000"
            region = "region"
            bucket = "bucket"
            {timeouts}
            "#
        )
    };
    let blobs = |timeouts: &str| s3("blob_store", timeouts);

    let day = 86_400;
    assert_eq!(
        windows("", "", FS).unwrap(),
        (3660, day),
        "3600 s, and 60 s of grace"
    );
    assert_eq!(windows("", tls, FS).unwrap(), (3660, day));
    assert_eq!(windows("", short, FS).unwrap(), (15, day));
    let presigned = "operation_timeout_secs = 5\npresign_ttl_secs = 600";
    assert_eq!(windows("", short, &blobs(presigned)).unwrap(), (600, day));
    let quick = "operation_timeout_secs = 5\npresign_ttl_secs = 5";
    assert_eq!(windows("", short, &blobs(quick)).unwrap(), (15, day));
    // One call that S3 answers late may still delete what it names.
    let slow = "operation_timeout_secs = 700\npresign_ttl_secs = 5";
    assert_eq!(windows("", short, &blobs(slow)).unwrap(), (700, day));
    let apart = "[metadata_store.fs]\nroot_dir = \"/var/lib/metadata\"";
    let slow_blobs = format!("{}\n{apart}", blobs(slow));
    assert_eq!(windows("", short, &slow_blobs).unwrap(), (700, day));
    let default = blobs("presign_ttl_secs = 5");
    assert_eq!(windows("", short, &default).unwrap(), (900, day));
    let metadata = format!("{FS}\n{}", s3("metadata_store", slow));
    assert_eq!(windows("", short, &metadata).unwrap(), (700, day));
    assert_eq!(
        windows("gc_window_secs = 7200", "", FS).unwrap(),
        (3660, 7200)
    );
    assert_eq!(windows("gc_window_secs = 1", "", FS).unwrap(), (3660, 3660));
    assert!(windows("gc_window_secs = 0", "", FS).is_err());
}

#[test]
fn a_store_switches_to_in_place_blobs_only_on_request() {
    let in_place = |global: &str| {
        let config = format!(
            r#"
            [global]
            {global}

            [server]
            bind_address = "0.0.0.0"

            [blob_store.fs]
            root_dir = "/var/lib/registry"
            "#
        );
        parse_config(&config).map(|config| config.global.in_place_blobs)
    };
    assert_eq!(in_place("").unwrap(), LayoutAccess::Keep);
    assert_eq!(
        in_place("in_place_blobs = false").unwrap(),
        LayoutAccess::Keep
    );
    assert_eq!(
        in_place("in_place_blobs = true").unwrap(),
        LayoutAccess::Switch
    );
}
