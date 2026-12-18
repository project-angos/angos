use std::fs;

use angos_kubernetes_client::Connection;
use tempfile::TempDir;

use crate::configuration::loader::Loader;
use crate::configuration::source::Source;
use crate::configuration::{Configuration, Error, ServerConfig};
use crate::test_fixtures::configuration::{MINIMAL_CONFIG_TOML, config_toml};

/// Writes `documents` into a scratch directory and loads them as one merged
/// configuration, in the order given.
async fn load_merged(documents: &[&str]) -> (TempDir, Result<Configuration, Error>) {
    let dir = TempDir::new().expect("scratch dir");
    let mut sources = Vec::with_capacity(documents.len());
    for (index, document) in documents.iter().enumerate() {
        let path = dir.path().join(format!("config-{index}.toml"));
        fs::write(&path, document).expect("write config");
        sources.push(Source::File(path));
    }
    let loader = Loader {
        sources,
        connection: Connection::InCluster,
    };
    let result = loader.load().await.map(|snapshot| snapshot.configuration);
    (dir, result)
}

/// The reason merging exists: concatenating the documents instead would repeat
/// the `[global.access_policy]` header, which is a TOML error.
#[tokio::test]
async fn overlay_adds_rules_to_an_access_policy_the_base_opened() {
    let base = config_toml(
        r#"
        [global.access_policy]
        default = "deny"
    "#,
    );
    let overlay = r#"
        [global.access_policy]
        rules = ["request.action in ['healthz', 'readyz']"]
    "#;

    let (_dir, result) = load_merged(&[&base, overlay]).await;
    let config = result.expect("merged config loads");

    assert_eq!(config.global.access_policy.rules.len(), 1);
}

#[tokio::test]
async fn later_files_win_over_earlier_ones() {
    let overlay = r"
        [server]
        port = 9443
    ";

    let (_dir, result) = load_merged(&[MINIMAL_CONFIG_TOML, overlay]).await;
    let config = result.expect("merged config loads");

    let ServerConfig::Insecure(server) = config.server else {
        panic!("expected an insecure listener");
    };
    assert_eq!(server.port, 9443);
}

/// Validation runs on the merged whole, so a fragment that is not a
/// configuration on its own is still accepted as an overlay.
#[tokio::test]
async fn a_fragment_alone_is_rejected_but_merges_cleanly() {
    let fragment = r"
        [global]
        update_pull_time = true
    ";

    let (_dir, alone) = load_merged(&[fragment]).await;
    assert!(
        matches!(alone, Err(Error::InvalidFormat(_))),
        "a fragment without [server] is not a configuration, got {alone:?}"
    );

    let (_dir, merged) = load_merged(&[MINIMAL_CONFIG_TOML, fragment]).await;
    assert!(merged.expect("merged config loads").global.update_pull_time);
}

#[tokio::test]
async fn a_syntax_error_names_the_file_it_came_from() {
    let (_dir, result) = load_merged(&[MINIMAL_CONFIG_TOML, "this is not = = toml"]).await;

    let Err(Error::InvalidFormat(message)) = result else {
        panic!("expected a format error, got {result:?}");
    };
    assert!(
        message.contains("config-1.toml"),
        "must name the offending file: {message}"
    );
}

/// A merged tree has no single source to quote, so the error names the key path
/// and the files instead of a line and column.
#[tokio::test]
async fn a_semantic_error_names_the_key_path_and_the_sources() {
    let overlay = r#"
        [server]
        port = "not-a-number"
    "#;

    let (_dir, result) = load_merged(&[MINIMAL_CONFIG_TOML, overlay]).await;

    let Err(Error::InvalidFormat(message)) = result else {
        panic!("expected a format error, got {result:?}");
    };
    assert!(
        message.contains("merged from"),
        "must list the source files: {message}"
    );
    assert!(
        message.contains("config-0.toml") && message.contains("config-1.toml"),
        "must name every source: {message}"
    );
}

/// Single-file loads keep the source excerpt, which merged loads cannot have.
#[tokio::test]
async fn a_single_file_error_still_reports_line_and_column() {
    let invalid = r#"
        [blob_store.fs]
        root_dir = "/tmp/test"

        [server]
        bind_address = "0.0.0.0"
        port = "not-a-number"
    "#;

    let (_dir, result) = load_merged(&[invalid]).await;

    let Err(Error::InvalidFormat(message)) = result else {
        panic!("expected a format error, got {result:?}");
    };
    assert!(
        message.contains("line") && message.contains("column"),
        "single-file errors keep their span: {message}"
    );
}

#[tokio::test]
async fn loading_no_files_at_all_is_an_error() {
    let (_dir, result) = load_merged(&[]).await;

    assert!(
        matches!(result, Err(Error::NotReadable(_))),
        "expected a NotReadable error, got {result:?}"
    );
}
