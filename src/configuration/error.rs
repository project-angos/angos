use angos_kubernetes_client::Error as KubernetesError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("initialization error: {0}")]
    Initialization(String),
    #[error("invalid configuration format: {0}")]
    InvalidFormat(String),
    #[error("unable to read configuration: {0}")]
    NotReadable(String),
    #[error("unable to read configuration from Kubernetes: {0}")]
    Kubernetes(#[from] KubernetesError),
}
