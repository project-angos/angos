use angos_mtls_client::ClientTls;
use url::Url;

/// How the API server is reached, and the one namespace objects are read from.
#[derive(Debug)]
pub enum Connection {
    /// The pod's service account: its token, CA bundle and namespace.
    InCluster,
    /// An API server reached from outside the cluster, authenticated by the
    /// client certificate in `tls` when one is set.
    External {
        api_server: Url,
        namespace: String,
        tls: Box<ClientTls>,
    },
}
