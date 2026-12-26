use std::fs;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angos_kubernetes_client::Connection;
use async_trait::async_trait;
use serde_json::json;
use tempfile::tempdir;
use tokio::spawn;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;
use url::Url;
use wiremock::matchers::{method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::configuration::ServerConfig;
use crate::configuration::source::Source;
use crate::test_fixtures::configuration::MINIMAL_CONFIG_TOML;

/// Reports the port of every configuration it is handed.
struct PortRecorder(UnboundedSender<u16>);

#[async_trait]
impl ConfigNotifier for PortRecorder {
    async fn notify_config_change(&self, config: &Configuration) -> bool {
        let port = match &config.server {
            ServerConfig::Insecure(listener) => listener.port,
            ServerConfig::Tls(listener) => listener.base.port,
        };
        let _ = self.0.send(port);
        true
    }
}

fn config_map(document: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "metadata": {"resourceVersion": "1"},
        "items": [{"metadata": {"name": "angos-config"}, "data": {"config.toml": document}}],
    }))
}

/// A watched object's change reloads the configuration, and a reload that
/// fails is retried: no further change would come to fix it here.
#[tokio::test]
async fn a_change_reloads_and_a_failed_reload_is_retried() {
    let server = MockServer::start().await;
    let configmaps = "/api/v1/namespaces/registry/configmaps";
    let list = || {
        Mock::given(method("GET"))
            .and(path(configmaps))
            .and(query_param_is_missing("watch"))
    };
    list()
        .respond_with(config_map(MINIMAL_CONFIG_TOML))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    list()
        .respond_with(config_map("not = = toml"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    list()
        .respond_with(config_map(
            &MINIMAL_CONFIG_TOML.replace("port = 8000", "port = 9000"),
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(configmaps))
        .and(query_param("resourceVersion", "1"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{}\n",
            json!({"type": "MODIFIED", "object": {"metadata": {"resourceVersion": "2"}}})
        )))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(configmaps))
        .and(query_param("watch", "true"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let loader = Loader {
        sources: vec![
            "configmap:angos-config/config.toml"
                .parse::<Source>()
                .unwrap(),
        ],
        connection: Connection::External {
            api_server: Url::parse(&server.uri()).unwrap(),
            namespace: "registry".to_string(),
            tls: Box::default(),
        },
    };
    let snapshot = loader.load().await.unwrap();
    let (ports, mut reloaded) = unbounded_channel();
    let task = spawn(reload_on_change(
        loader,
        snapshot.watches,
        Arc::new(PortRecorder(ports)),
    ));

    let port = timeout(Duration::from_secs(15), reloaded.recv()).await;
    assert_eq!(port, Ok(Some(9000)));
    task.abort();
}

/// Repeats `edit` until a reload reports `port`: a file watch may start after
/// the first edit.
async fn reload_until(reloaded: &mut UnboundedReceiver<u16>, port: u16, mut edit: impl FnMut()) {
    for _ in 0..10 {
        edit();
        let seen = timeout(Duration::from_secs(2), async {
            while let Some(seen) = reloaded.recv().await {
                if seen == port {
                    return;
                }
            }
        })
        .await;
        if seen.is_ok() {
            return;
        }
    }
    panic!("no reload reported port {port}");
}

/// Lays `override.toml` out the way the kubelet mounts a `ConfigMap` key, or
/// updates it the way the kubelet does, by swapping the `..data` symlink.
#[cfg(unix)]
fn mount(directory: &Path, version: &str, document: &str) {
    let data = directory.join(version);
    fs::create_dir(&data).unwrap();
    fs::write(data.join("override.toml"), document).unwrap();
    symlink(version, directory.join("..data_tmp")).unwrap();
    fs::rename(directory.join("..data_tmp"), directory.join("..data")).unwrap();
    let link = directory.join("override.toml");
    if !link.exists() {
        symlink("..data/override.toml", link).unwrap();
    }
}

/// An edited file reloads the configuration, and so does a mounted `ConfigMap`,
/// which swaps a symlink instead of writing the file. A certificate file the
/// configuration names is watched too.
#[cfg(unix)]
#[tokio::test]
async fn an_edited_or_remounted_file_reloads() {
    let root = tempdir().unwrap();
    let mounted = root.path().join("mounted");
    fs::create_dir(&mounted).unwrap();
    mount(&mounted, "..v0", "");
    let config = root.path().join("config.toml");
    let certificate = root.path().join("tls").join("server.crt");
    let key = root.path().join("tls").join("server.key");
    let document = |port: u16| {
        format!(
            "{}\n[server.tls]\nserver_certificate_bundle = {:?}\nserver_private_key = {:?}\n",
            MINIMAL_CONFIG_TOML.replace("port = 8000", &format!("port = {port}")),
            certificate.display().to_string(),
            key.display().to_string(),
        )
    };
    fs::write(&config, document(8000)).unwrap();

    let loader = Loader {
        sources: vec![
            Source::File(config.clone()),
            Source::File(mounted.join("override.toml")),
        ],
        connection: Connection::InCluster,
    };
    let snapshot = loader.load().await.unwrap();
    let watched = Vec::from(
        [
            config.clone(),
            mounted.join("override.toml"),
            certificate.clone(),
            key.clone(),
        ]
        .map(Watch::File),
    );
    assert_eq!(snapshot.watches, watched);
    let (ports, mut reloaded) = unbounded_channel();
    let task = spawn(reload_on_change(
        loader,
        snapshot.watches,
        Arc::new(PortRecorder(ports)),
    ));

    reload_until(&mut reloaded, 9000, || {
        fs::write(&config, document(9000)).unwrap();
    })
    .await;
    let mut version = 0;
    reload_until(&mut reloaded, 9001, || {
        version += 1;
        mount(
            &mounted,
            &format!("..v{version}"),
            "[server]\nport = 9001\n",
        );
    })
    .await;
    task.abort();
}
