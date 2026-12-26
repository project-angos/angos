use std::io::{Error as IoError, ErrorKind};

use angos_s3_client::Error as S3Error;
use thiserror::Error as ThisError;

/// Storage-level failures only; consumers map them to their domain errors.
#[derive(Clone, Debug, PartialEq, ThisError)]
pub enum Error {
    #[error("object not found")]
    NotFound,

    /// Another append, or a finish, already took this offset of the upload.
    #[error("upload offset already taken")]
    UploadConflict,

    #[error("storage backend error: {0}")]
    Backend(String),
}

impl From<IoError> for Error {
    fn from(error: IoError) -> Self {
        if error.kind() == ErrorKind::NotFound {
            Error::NotFound
        } else {
            Error::Backend(error.to_string())
        }
    }
}

impl From<S3Error> for Error {
    fn from(error: S3Error) -> Self {
        match error {
            S3Error::NotFound(_) => Error::NotFound,
            other => Error::Backend(other.to_string()),
        }
    }
}
