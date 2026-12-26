use std::error::Error as StdError;
use std::fmt;
use std::io::{Error as IoError, ErrorKind};

#[derive(Debug, Clone, PartialEq)]
pub enum Error {
    Configuration(String),
    Io(String),
    NotFound(String),
    /// `replayed` when the client had sent the request before and was told that it
    /// did nothing. A proxy can say that of a request it let through, so this one
    /// may have met its own effect.
    PreconditionFailed {
        replayed: bool,
    },
    /// The backend answered with a refusal no retry can change: a denied
    /// action, a malformed request, a rejected checksum. Separate from
    /// [`Error::Io`] because the backend is healthy, so a run of these must
    /// not open the circuit breaker.
    Rejected(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Error::Configuration(msg) => write!(f, "Configuration error: {msg}"),
            Error::Io(e) => write!(f, "IO error: {e}"),
            Error::NotFound(e) => write!(f, "Not found: {e}"),
            Error::PreconditionFailed { .. } => write!(f, "Precondition failed"),
            Error::Rejected(e) => write!(f, "Rejected: {e}"),
        }
    }
}

impl StdError for Error {}

impl From<IoError> for Error {
    fn from(err: IoError) -> Self {
        if err.kind() == ErrorKind::NotFound {
            Error::NotFound(err.to_string())
        } else {
            Error::Io(err.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_io_error_keeps_not_found_apart() {
        let missing: Error = IoError::new(ErrorKind::NotFound, "missing").into();
        assert!(matches!(missing, Error::NotFound(_)));
        let denied: Error = IoError::new(ErrorKind::PermissionDenied, "denied").into();
        assert!(matches!(denied, Error::Io(_)));
    }
}
