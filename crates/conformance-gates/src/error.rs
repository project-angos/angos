use std::error::Error as StdError;
use std::fmt::Write as _;
use std::io::Error as IoError;

use angos_s3_client::Error as S3Error;
use angos_storage::Error as StorageError;
use reqwest::Error as HttpError;
use serde_json::Error as JsonError;
use thiserror::Error;

pub type GateResult<T> = Result<T, GateError>;

/// Everything that can stop a gate: a failed assertion about the store or
/// registry (`Failure`), a broken environment contract, or an infrastructure
/// error from one of the harness's own dependencies. What such an error says is
/// in [`GateError::report`] alone.
#[derive(Debug, Error)]
pub enum GateError {
    #[error("GATE FAILURE: {0}")]
    Failure(String),
    #[error("environment: {0}")]
    Environment(String),
    #[error("io")]
    Io(#[from] IoError),
    #[error("http")]
    Http(#[from] HttpError),
    #[error("storage")]
    Storage(#[from] StorageError),
    #[error("s3 client")]
    S3(#[from] S3Error),
    #[error("json")]
    Json(#[from] JsonError),
    #[error("scenario '{name}'")]
    Scenario {
        name: &'static str,
        source: Box<GateError>,
    },
}

impl GateError {
    /// `name` is that of the scenario's site, whose logs are below `STATE_DIR`.
    pub fn of_scenario(self, name: &'static str) -> Self {
        Self::Scenario {
            name,
            source: Box::new(self),
        }
    }

    /// The error with everything that caused it.
    pub fn report(&self) -> String {
        let mut report = self.to_string();
        let mut cause = self.source();
        while let Some(error) = cause {
            let _ = write!(report, ": {error}");
            cause = error.source();
        }
        report
    }
}

/// Assert a gate condition, producing the failure message lazily.
pub fn ensure(cond: bool, msg: impl FnOnce() -> String) -> GateResult<()> {
    if cond {
        Ok(())
    } else {
        Err(GateError::Failure(msg()))
    }
}
