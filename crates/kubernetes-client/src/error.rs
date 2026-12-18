#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The API server cannot be reached as configured: no in-cluster service
    /// account, or an unusable certificate.
    #[error("{0}")]
    Connection(String),
    /// A request failed or was refused, or its response could not be read.
    #[error("{0}")]
    Request(String),
}
