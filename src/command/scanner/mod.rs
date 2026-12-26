//! The `angos scanner` subcommand: a stateless scanner service. A scan job's
//! handler posts an image's coordinates to `/scan`; the service pulls the
//! image with its own registry identity, runs the named scanner, and answers
//! with the SARIF report. It reads the `[scanner]` section alone.

mod config;
mod tool;

pub use config::ScannerConfig;
use tokio::spawn;
pub use tool::Scanner;

use std::convert::Infallible;
use std::io::Error as IoError;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use argh::FromArgs;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::HeaderValue;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, Semaphore};
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

use angos_secret::Secret;

use crate::command::scanner::tool::PullCredentials;
use crate::configuration::ObservabilityConfig;
use crate::scan::{SARIF_MEDIA_TYPE, ScanImagePayload};

/// A scan request names one image; cap the read well above that so a hostile
/// body cannot exhaust memory.
const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// How often the service pulls the database of a scanner that owns one.
const DATABASE_REFRESH: Duration = Duration::from_hours(24);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("no [scanner] configuration section is present")]
    MissingConfig,
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("scanner '{scanner}' failed: {message}")]
    Scanner {
        scanner: &'static str,
        message: String,
    },
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "scanner",
    description = "Run the scanner service that answers scan jobs with SARIF reports"
)]
pub struct Options {
    #[argh(positional)]
    /// scanner to run on each requested image: `grype` or `trivy`
    pub scanner: Scanner,
}

/// What the service reads out of a configuration: its own section and the
/// observability settings it shares with the registry.
#[derive(Deserialize)]
pub struct Document {
    pub scanner: Option<ScannerConfig>,
    pub observability: Option<ObservabilityConfig>,
}

struct Service {
    scanner: Scanner,
    token: Secret<String>,
    registry_authority: String,
    plain_http: bool,
    credentials: Option<PullCredentials>,
    scans: Arc<Semaphore>,
    scan_timeout: Duration,
    /// Held shared by a scan and exclusively while the database is replaced.
    database: RwLock<()>,
}

pub async fn run(options: &Options, config: Option<ScannerConfig>) -> Result<(), Error> {
    let config = config.ok_or(Error::MissingConfig)?;
    let url = config.registry.url.trim_end_matches('/');
    let authority = url
        .split_once("://")
        .map_or(url, |(_, rest)| rest)
        .to_string();
    let permits = if options.scanner.serial() {
        if config.max_concurrent_scans.get() > 1 {
            warn!(
                "{} runs one scan at a time; max_concurrent_scans = {} is ignored",
                options.scanner.as_str(),
                config.max_concurrent_scans
            );
        }
        1
    } else {
        config.max_concurrent_scans.get()
    };
    let credentials = config
        .registry
        .basic_auth
        .map(|auth| options.scanner.credentials(&authority, auth))
        .transpose()?;
    let service = Arc::new(Service {
        scanner: options.scanner,
        token: config.token,
        registry_authority: authority,
        plain_http: config.registry.url.starts_with("http://"),
        credentials,
        scans: Arc::new(Semaphore::new(permits)),
        scan_timeout: Duration::from_secs(config.timeout_secs),
        database: RwLock::new(()),
    });
    if service.scanner.owns_database() {
        update_database(&service).await?;
        spawn(refresh_database(service.clone()));
    }
    let address = format!("{}:{}", config.bind_address, config.port);
    let address: SocketAddr = address
        .parse()
        .map_err(|e| Error::Invalid(format!("invalid bind address {address}: {e}")))?;
    serve(address, service).await
}

async fn serve(address: SocketAddr, service: Arc<Service>) -> Result<(), Error> {
    let listener = TcpListener::bind(address).await?;
    info!(
        "scanner service for {} listening on {address}",
        service.scanner.as_str()
    );
    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                warn!("Failed to accept a scanner connection: {e}");
                continue;
            }
        };
        spawn(serve_connection(stream, service.clone()));
    }
}

async fn serve_connection<S>(stream: S, service: Arc<Service>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let handler = service_fn(move |request| handle(service.clone(), request));
    // The timer arms hyper's 30-second `header_read_timeout`, inert without one.
    if let Err(e) = http1::Builder::new()
        .timer(TokioTimer::new())
        .serve_connection(TokioIo::new(stream), handler)
        .await
    {
        debug!("scanner connection error: {e}");
    }
}

/// Pulls the scanner's database, keeping scans out while it is replaced.
async fn update_database(service: &Service) -> Result<(), Error> {
    let _exclusive = service.database.write().await;
    service.scanner.update_database().await?;
    info!("Updated the {} database", service.scanner.as_str());
    Ok(())
}

/// Refreshes the database once a day; a failed refresh keeps the previous
/// database and is retried the next day.
async fn refresh_database(service: Arc<Service>) {
    loop {
        sleep(DATABASE_REFRESH).await;
        if let Err(e) = update_database(&service).await {
            error!(
                "Failed to refresh the {} database: {e}",
                service.scanner.as_str()
            );
        }
    }
}

async fn handle(
    service: Arc<Service>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if request.method() != Method::POST || request.uri().path() != "/scan" {
        return Ok(text_response(StatusCode::NOT_FOUND, ""));
    }
    if !bearer_valid(
        service.token.expose(),
        request.headers().get("authorization"),
    ) {
        return Ok(text_response(StatusCode::UNAUTHORIZED, ""));
    }
    let body = match Limited::new(request.into_body(), MAX_REQUEST_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => return Ok(text_response(StatusCode::BAD_REQUEST, "")),
    };
    let Ok(payload) = serde_json::from_slice::<ScanImagePayload>(&body) else {
        return Ok(text_response(
            StatusCode::BAD_REQUEST,
            "expected {namespace, digest}",
        ));
    };

    let image = format!(
        "{}/{}@{}",
        service.registry_authority, payload.namespace, payload.digest
    );
    let _database = service.database.read().await;
    let Ok(_permit) = service.scans.acquire().await else {
        return Ok(text_response(StatusCode::SERVICE_UNAVAILABLE, ""));
    };
    match service
        .scanner
        .scan(
            &image,
            service.plain_http,
            service.credentials.as_ref(),
            service.scan_timeout,
        )
        .await
    {
        Ok(report) => {
            info!("Scanned {image}");
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", SARIF_MEDIA_TYPE)
                .body(Full::new(Bytes::from(report)))
                .unwrap_or_else(|_| text_response(StatusCode::INTERNAL_SERVER_ERROR, "")))
        }
        Err(e) => {
            error!("Scan of {image} failed: {e}");
            Ok(text_response(StatusCode::BAD_GATEWAY, &e.to_string()))
        }
    }
}

/// `Authorization: Bearer <token>`, compared in constant time.
fn bearer_valid(token: &str, header: Option<&HeaderValue>) -> bool {
    let Some(presented) = header
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
    else {
        return false;
    };
    let (a, b) = (presented.as_bytes(), token.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn text_response(status: StatusCode, text: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(text.to_owned())))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use hyper::header::HeaderValue;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
    use tokio::spawn;
    use tokio::sync::{RwLock, Semaphore};
    use tokio::time::timeout;

    use angos_secret::Secret;

    use super::{Scanner, Service, bearer_valid, serve_connection};

    /// A client stalling inside its request head loses its connection, so it
    /// cannot hold one without ever presenting the token.
    #[tokio::test(start_paused = true)]
    async fn a_client_stalling_in_its_request_head_is_dropped() {
        let service = Arc::new(Service {
            scanner: Scanner::Grype,
            token: Secret::new("s3cret".to_string()),
            registry_authority: "registry.example.com".to_string(),
            plain_http: false,
            credentials: None,
            scans: Arc::new(Semaphore::new(1)),
            scan_timeout: Duration::from_secs(1),
            database: RwLock::new(()),
        });
        let (mut client, server) = duplex(1024);
        spawn(serve_connection(server, service));
        client
            .write_all(b"POST /scan HTTP/1.1\r\nHost:")
            .await
            .unwrap();
        timeout(Duration::from_mins(1), client.read_to_end(&mut Vec::new()))
            .await
            .expect("the stalled connection must be closed")
            .unwrap();
    }

    #[test]
    fn bearer_check_accepts_the_token_alone() {
        let good = HeaderValue::from_static("Bearer s3cret");
        assert!(bearer_valid("s3cret", Some(&good)));
        assert!(!bearer_valid("other", Some(&good)));
        assert!(!bearer_valid("s3cret", None));
        assert!(!bearer_valid(
            "s3cret",
            Some(&HeaderValue::from_static("Basic s3cret"))
        ));
    }
}
