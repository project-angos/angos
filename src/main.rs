#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]

use std::fmt::Display;
use std::future::Future;
use std::path::PathBuf;
use std::process::exit;
use std::sync::Arc;
use std::time::Duration;

use angos_kubernetes_client::Connection;
use angos_mtls_client::{ClientTls, MtlsIdentity, Pem};
use argh::FromArgs;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{KeyValue, global};
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{RandomIdGenerator, Sampler, SdkTracerProvider};
use rustls::crypto::aws_lc_rs::default_provider;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::signal::ctrl_c;
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::spawn;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::layer as fmt_layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use url::Url;

use crate::command::{
    argon, bootstrap, maintenance, prune, reconcile, scanner, scrub, server, validate, worker,
};
use crate::configuration::loader::{Loader, Snapshot, Watch};
use crate::configuration::reloader::reload_on_change;
use crate::configuration::source::Source;
use crate::configuration::{Configuration, ObservabilityConfig};
use crate::metrics_provider::initialize_metrics;

mod auth;
mod cache_fill;
mod command;
mod configuration;
mod event_webhook;
mod identity;
mod jobs;
mod layer;
mod metrics_provider;
mod policy;
mod registry;
mod replication;
mod scan;

#[cfg(test)]
pub mod test_fixtures;

fn set_tracing(
    config: Option<ObservabilityConfig>,
) -> Result<Option<SdkTracerProvider>, configuration::Error> {
    let tracing_config = config.and_then(|config| config.tracing);
    let provider = if let Some(tracing_config) = tracing_config {
        let resource = Resource::builder()
            .with_service_name(env!("CARGO_PKG_NAME"))
            .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
            .build();

        let Ok(otlp_exporter) = SpanExporter::builder()
            .with_tonic()
            .with_endpoint(&tracing_config.endpoint)
            .with_timeout(Duration::from_secs(10))
            .build()
        else {
            return Err(configuration::Error::Initialization(
                "Failed to create OTLP exporter".to_string(),
            ));
        };

        let tracer_provider = SdkTracerProvider::builder()
            .with_batch_exporter(otlp_exporter)
            .with_id_generator(RandomIdGenerator::default())
            .with_resource(resource)
            .with_sampler(Sampler::TraceIdRatioBased(
                tracing_config.sampling_rate.into(),
            ))
            .build();

        // Clone before registering globally so the caller retains a handle to shut
        // down the batch exporter and flush in-flight spans before the process exits.
        global::set_tracer_provider(tracer_provider.clone());
        Some(tracer_provider)
    } else {
        None
    };

    // An absent layer is a no-op in the stack.
    let telemetry = provider
        .as_ref()
        .map(|provider| tracing_opentelemetry::layer().with_tracer(provider.tracer("angos")));
    let _ = tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(fmt_layer().json())
        .with(telemetry)
        .try_init();

    Ok(provider)
}

#[derive(FromArgs, PartialEq, Debug)]
/// An OCI-compliant and docker-compatible registry service
struct GlobalArguments {
    #[argh(option, short = 'c')]
    /// a configuration source, repeatable to merge several with later ones
    /// winning: a file path, `configmap:NAME/KEY`, `secret:NAME/KEY`,
    /// `configmap-selector:SELECTOR` or `secret-selector:SELECTOR`; defaults to
    /// `config.toml`
    config: Vec<Source>,

    #[argh(option)]
    /// the Kubernetes API server to read configuration sources from, instead
    /// of the in-cluster one the pod's service account reaches
    kubernetes_api_server: Option<Url>,

    #[argh(option)]
    /// the namespace of the configuration sources, required with
    /// `--kubernetes-api-server`
    kubernetes_namespace: Option<String>,

    #[argh(option)]
    /// a CA bundle trusted for `--kubernetes-api-server`, beside the system's
    kubernetes_ca: Option<PathBuf>,

    #[argh(option)]
    /// a client certificate to authenticate to `--kubernetes-api-server` with
    kubernetes_client_certificate: Option<PathBuf>,

    #[argh(option)]
    /// the private key of `--kubernetes-client-certificate`
    kubernetes_client_key: Option<PathBuf>,

    #[argh(subcommand)]
    subcommand: SubCommand,
}

impl GlobalArguments {
    /// The in-cluster service account, unless `--kubernetes-api-server` names
    /// another API server; the other connection flags only apply to that one.
    fn kubernetes_connection(&mut self) -> Result<Connection, String> {
        let Some(api_server) = self.kubernetes_api_server.take() else {
            if self.kubernetes_namespace.is_some()
                || self.kubernetes_ca.is_some()
                || self.kubernetes_client_certificate.is_some()
                || self.kubernetes_client_key.is_some()
            {
                return Err("--kubernetes-namespace, --kubernetes-ca, \
                    --kubernetes-client-certificate and --kubernetes-client-key \
                    require --kubernetes-api-server"
                    .to_string());
            }
            return Ok(Connection::InCluster);
        };
        if !matches!(api_server.scheme(), "http" | "https") {
            return Err(format!(
                "--kubernetes-api-server {api_server} is not an http or https URL"
            ));
        }
        let namespace = self
            .kubernetes_namespace
            .take()
            .ok_or("--kubernetes-api-server requires --kubernetes-namespace")?;
        let identity = match (
            self.kubernetes_client_certificate.take(),
            self.kubernetes_client_key.take(),
        ) {
            (Some(certificate), Some(private_key)) => Some(MtlsIdentity {
                certificate: Pem::File(certificate),
                private_key: Pem::File(private_key),
            }),
            (None, None) => None,
            _ => {
                return Err(
                    "--kubernetes-client-certificate and --kubernetes-client-key \
                    must be given together"
                        .to_string(),
                );
            }
        };
        Ok(Connection::External {
            api_server,
            namespace,
            tls: Box::new(ClientTls {
                server_ca_bundle: self.kubernetes_ca.take().map(Pem::File),
                identity,
            }),
        })
    }
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(subcommand)]
enum SubCommand {
    Argon(argon::Options),
    Prune(prune::Options),
    Reconcile(reconcile::Options),
    Scrub(scrub::Options),
    Serve(server::Options),
    Scanner(scanner::Options),
    Validate(validate::Options),
    Worker(worker::Options),
}

fn main() {
    if default_provider().install_default().is_err() {
        eprintln!("Failed to install rustls crypto provider");
        exit(1);
    }

    let mut arguments: GlobalArguments = argh::from_env();
    let connection = match arguments.kubernetes_connection() {
        Ok(connection) => connection,
        Err(e) => {
            eprintln!("{e}");
            exit(1);
        }
    };
    let sources = if arguments.config.is_empty() {
        vec![Source::File(PathBuf::from("config.toml"))]
    } else {
        arguments.config
    };
    let loader = Loader {
        sources,
        connection,
    };
    initialize_metrics();
    let exit_code = match arguments.subcommand {
        SubCommand::Argon(_) => match argon::run() {
            Ok(()) => 0,
            Err(err) => {
                eprintln!("Argon error: {err}");
                1
            }
        },
        SubCommand::Scanner(options) => scanner_main(&options, &loader),
        SubCommand::Validate(_) => match load_before_runtime(&loader, loader.load()) {
            Some(_) => {
                println!("The configuration is valid");
                0
            }
            None => 1,
        },
        subcommand => registry_main(subcommand, loader),
    };
    if exit_code != 0 {
        exit(exit_code);
    }
}

/// Loads before the runtime the configuration sizes exists, on a throwaway one,
/// since Kubernetes sources are fetched over HTTP.
fn load_before_runtime<T>(
    loader: &Loader,
    load: impl Future<Output = Result<T, configuration::Error>>,
) -> Option<T> {
    let runtime = match RuntimeBuilder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("Failed to create Tokio runtime: {e}");
            return None;
        }
    };
    runtime
        .block_on(load)
        .inspect_err(|e| {
            let sources: Vec<String> = loader.sources.iter().map(ToString::to_string).collect();
            eprintln!(
                "Failed to load configuration from {}: {e}",
                sources.join(", ")
            );
        })
        .ok()
}

/// Every subcommand but password hashing, validation and the scanner service runs against a
/// registry's whole configuration, on a runtime sized by it.
fn registry_main(subcommand: SubCommand, loader: Loader) -> i32 {
    let Some(Snapshot {
        configuration: config,
        watches,
    }) = load_before_runtime(&loader, loader.load())
    else {
        return 1;
    };
    let runtime = match RuntimeBuilder::new_multi_thread()
        .worker_threads(config.global.max_concurrent_requests.get())
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("Failed to create Tokio runtime: {e}");
            return 1;
        }
    };
    let observability = config.observability.clone();
    runtime.block_on(traced(
        observability,
        run_command(subcommand, config, loader, watches),
    ))
}

/// The scanner service runs on a scanner host, so it reads its own section
/// and the observability settings alone, not a registry's configuration.
fn scanner_main(options: &scanner::Options, loader: &Loader) -> i32 {
    let Some(document) = load_before_runtime(loader, loader.load_section::<scanner::Document>())
    else {
        return 1;
    };
    let runtime = match RuntimeBuilder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("Failed to create Tokio runtime: {e}");
            return 1;
        }
    };
    runtime.block_on(traced(document.observability, async {
        tokio::select! {
            result = scanner::run(options, document.scanner) => report("Scanner", result),
            // Scans in flight end with the runtime, which kills their scanners;
            // the registry retries their jobs.
            () = shutdown_signal() => {
                info!("Shutting down scanner service");
                0
            }
        }
    }))
}

/// Runs `command` under the configured tracing and flushes its spans on the
/// way out.
async fn traced(
    observability: Option<ObservabilityConfig>,
    command: impl Future<Output = i32>,
) -> i32 {
    let tracer_provider = match set_tracing(observability) {
        Ok(p) => p,
        Err(err) => {
            eprintln!("Failed to set up tracing: {err}");
            return 1;
        }
    };
    let exit_code = command.await;
    if let Some(provider) = tracer_provider
        && let Err(err) = provider.shutdown()
    {
        eprintln!("Failed to flush tracer provider: {err}");
    }
    exit_code
}

async fn run_command(
    subcommand: SubCommand,
    config: Configuration,
    loader: Loader,
    watches: Vec<Watch>,
) -> i32 {
    match subcommand {
        SubCommand::Prune(prune_options) => {
            report("Prune", prune::run(&prune_options, &config).await)
        }
        SubCommand::Reconcile(reconcile_options) => report(
            "Reconcile",
            reconcile::run(&reconcile_options, &config).await,
        ),
        SubCommand::Scrub(scrub_options) => report("Scrub", run_scrub(scrub_options, config).await),
        SubCommand::Serve(_) => report("Server", run_server(config, loader, watches).await),
        SubCommand::Argon(_) | SubCommand::Scanner(_) | SubCommand::Validate(_) => 0,
        SubCommand::Worker(worker_options) => report(
            "Worker",
            run_worker(worker_options, config, loader, watches).await,
        ),
    }
}

fn report(label: &str, result: Result<(), impl Display>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(err) => {
            error!("{label} error: {err}");
            1
        }
    }
}

async fn run_scrub(
    options: scrub::Options,
    config: Configuration,
) -> Result<(), maintenance::Error> {
    let mut scrub = scrub::Command::try_new(&options, &config).await?;
    scrub.run().await
}

async fn run_worker(
    worker_options: worker::Options,
    config: Configuration,
    loader: Loader,
    watches: Vec<Watch>,
) -> Result<(), bootstrap::Error> {
    let worker = Arc::new(worker::Command::try_new(&worker_options, &config).await?);
    spawn(reload_on_change(loader, watches, worker.clone()));

    tokio::select! {
        () = worker.run() => Ok(()),
        () = shutdown_signal() => {
            info!("Shutdown signal received, draining in-flight jobs");
            worker
                .shutdown_with_timeout(Duration::from_secs(config.global.shutdown_drain_secs))
                .await;
            info!("Graceful shutdown complete");
            Ok(())
        }
    }
}

async fn run_server(
    config: Configuration,
    loader: Loader,
    watches: Vec<Watch>,
) -> Result<(), server::Error> {
    let server = Arc::new(server::Command::try_new(&config).await?);
    spawn(reload_on_change(loader, watches, server.clone()));

    tokio::select! {
        result = server.run() => result,
        () = shutdown_signal() => {
            info!("Shutdown signal received, draining in-flight requests");
            server
                .shutdown_with_timeout(Duration::from_secs(config.global.shutdown_drain_secs))
                .await;
            info!("Graceful shutdown complete");
            Ok(())
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = ctrl_c();

    #[cfg(unix)]
    match signal(SignalKind::terminate()) {
        Ok(mut sigterm) => {
            tokio::select! {
                _ = ctrl_c => {}
                _ = sigterm.recv() => {}
            }
        }
        Err(e) => {
            warn!("Failed to register SIGTERM handler, falling back to ctrl-c only: {e}");
            let _ = ctrl_c.await;
        }
    }

    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}
