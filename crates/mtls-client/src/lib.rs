use std::borrow::Cow;
use std::fs;
use std::io::Result as IoResult;
use std::path::PathBuf;

use reqwest::{Certificate, Client, ClientBuilder, Identity};
use rustls::RootCertStore;
use rustls_native_certs::CertificateResult;
use serde::Deserialize;
use tracing::warn;

use angos_secret::Secret;

/// PEM material given in place when the value starts with a PEM header, and
/// otherwise the path of the file holding it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Hash)]
#[serde(from = "String")]
pub enum Pem {
    Inline(Secret<String>),
    File(PathBuf),
}

impl Pem {
    /// The PEM bytes, read from disk for [`Pem::File`].
    ///
    /// # Errors
    ///
    /// Returns the error of reading the file.
    pub fn read(&self) -> IoResult<Cow<'_, [u8]>> {
        match self {
            Self::Inline(pem) => Ok(Cow::Borrowed(pem.expose().as_bytes())),
            Self::File(path) => fs::read(path).map(Cow::Owned),
        }
    }
}

impl From<String> for Pem {
    fn from(value: String) -> Self {
        if value.trim_start().starts_with("-----BEGIN ") {
            Self::Inline(Secret::new(value))
        } else {
            Self::File(PathBuf::from(value))
        }
    }
}

/// The TLS settings of an outbound client, flattened into its config section:
/// a CA bundle trusted for the server, and the identity presented for mTLS.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Hash)]
#[serde(try_from = "ClientTlsFields")]
pub struct ClientTls {
    pub server_ca_bundle: Option<Pem>,
    pub identity: Option<MtlsIdentity>,
}

/// A client certificate with its private key, never one without the other.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MtlsIdentity {
    pub certificate: Pem,
    pub private_key: Pem,
}

#[derive(Deserialize)]
struct ClientTlsFields {
    server_ca_bundle: Option<Pem>,
    /// `client_certificate` is the registry clients' spelling of the key.
    #[serde(alias = "client_certificate")]
    client_certificate_bundle: Option<Pem>,
    client_private_key: Option<Pem>,
}

impl TryFrom<ClientTlsFields> for ClientTls {
    type Error = String;

    fn try_from(fields: ClientTlsFields) -> Result<Self, Self::Error> {
        let identity = match (fields.client_certificate_bundle, fields.client_private_key) {
            (Some(certificate), Some(private_key)) => Some(MtlsIdentity {
                certificate,
                private_key,
            }),
            (None, None) => None,
            _ => {
                return Err(
                    "both client_certificate_bundle (or client_certificate) and \
                            client_private_key are required for mTLS"
                        .to_string(),
                );
            }
        };
        Ok(Self {
            server_ca_bundle: fields.server_ca_bundle,
            identity,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BasicAuth {
    pub username: String,
    pub password: Secret<String>,
}

impl BasicAuth {
    /// Refuses one half without the other rather than running anonymous.
    ///
    /// # Errors
    ///
    /// Returns an error when only one of `username` and `password` is set.
    pub fn from_pair(
        username: Option<String>,
        password: Option<Secret<String>>,
    ) -> Result<Option<Self>, String> {
        match (username, password) {
            (Some(username), Some(password)) => Ok(Some(Self { username, password })),
            (None, None) => Ok(None),
            _ => Err("both username and password are required for basic auth".to_string()),
        }
    }
}

/// Builds `builder` as a rustls client trusting [`trusted_roots`] and presenting
/// the configured identity.
///
/// # Errors
///
/// Returns an error when a configured certificate or key file cannot be read
/// or parsed, or when the HTTP client cannot be built.
pub fn build_client(builder: ClientBuilder, tls: &ClientTls) -> Result<Client, String> {
    let mut builder = builder
        .use_rustls_tls()
        .tls_certs_only(trusted_roots(tls.server_ca_bundle.as_ref())?);
    if let Some(identity) = &tls.identity {
        builder = builder.identity(load_identity(identity)?);
    }
    builder
        .build()
        .map_err(|e| format!("Failed to create HTTP client: {e}"))
}

/// The roots every outbound client trusts: the system CA bundle
/// (`SSL_CERT_FILE`/`SSL_CERT_DIR`, else the platform's standard location) plus
/// `server_ca_bundle`. Given to [`ClientBuilder::tls_certs_only`], they are the
/// only roots reqwest consults.
///
/// # Errors
///
/// Returns an error when `server_ca_bundle` cannot be read or parsed, or when
/// no root is left to trust at all.
pub fn trusted_roots(server_ca_bundle: Option<&Pem>) -> Result<Vec<Certificate>, String> {
    let configured = server_ca_bundle
        .map(load_certificate_bundle)
        .transpose()?
        .unwrap_or_default();
    collect_roots(rustls_native_certs::load_native_certs(), configured)
}

/// The parsable system roots followed by `configured`: one bad system entry is
/// skipped rather than failing every client.
fn collect_roots(
    system: CertificateResult,
    configured: Vec<Certificate>,
) -> Result<Vec<Certificate>, String> {
    for error in &system.errors {
        warn!("Failed to load system CA certificates: {error}");
    }
    let found = system.certs.len();
    let mut parsed = RootCertStore::empty();
    let mut roots: Vec<Certificate> = system
        .certs
        .into_iter()
        .filter(|der| parsed.add(der.clone()).is_ok())
        .filter_map(|der| Certificate::from_der(&der).ok())
        .collect();
    if roots.len() < found {
        warn!(
            "Ignored {} unparsable system CA certificates",
            found - roots.len()
        );
    }
    roots.extend(configured);
    if roots.is_empty() {
        return Err(
            "No CA certificate to trust: none loaded from the system bundle \
             (see SSL_CERT_FILE) and no server_ca_bundle configured"
                .to_string(),
        );
    }
    Ok(roots)
}

fn load_certificate_bundle(bundle: &Pem) -> Result<Vec<Certificate>, String> {
    let certificate_pem = bundle
        .read()
        .map_err(|e| format!("Failed to read server CA bundle: {e}"))?;
    Certificate::from_pem_bundle(&certificate_pem)
        .map_err(|e| format!("Failed to parse server CA bundle: {e}"))
}

fn load_identity(identity: &MtlsIdentity) -> Result<Identity, String> {
    let cert_pem = identity
        .certificate
        .read()
        .map_err(|e| format!("Failed to read client certificate bundle: {e}"))?;
    let key_pem = identity
        .private_key
        .read()
        .map_err(|e| format!("Failed to read client private key: {e}"))?;
    // The separator is unconditional: a certificate file that does not end in a
    // newline would otherwise run its END marker into the key's BEGIN marker,
    // and the parser skips the key.
    Identity::from_pem(&[cert_pem.as_ref(), b"\n", key_pem.as_ref()].concat())
        .map_err(|e| format!("Failed to create identity from PEM: {e}"))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::LazyLock;

    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair,
    };
    use reqwest::{Certificate, Client};
    use rustls::pki_types::CertificateDer;
    use rustls_native_certs::CertificateResult;

    use angos_secret::Secret;

    use super::{
        BasicAuth, ClientTls, ClientTlsFields, MtlsIdentity, Pem, build_client, collect_roots,
        load_certificate_bundle, load_identity,
    };

    // Self-contained mTLS fixtures: a CA-signed server leaf followed by the CA
    // (the two-certificate bundle the loader expects), and a self-signed
    // client identity.
    struct Fixtures {
        ca_bundle: String,
        client_cert: String,
        client_key: String,
    }

    static FIXTURES: LazyLock<Fixtures> = LazyLock::new(|| {
        let ca_kp = KeyPair::generate().expect("ca key");
        let mut ca_params = CertificateParams::new(vec![]).expect("ca params");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(DnType::CommonName, "Server CA");
        ca_params.distinguished_name = ca_dn;
        let ca_cert = ca_params.self_signed(&ca_kp).expect("ca self-sign");
        let ca_issuer = Issuer::from_params(&ca_params, &ca_kp);

        let leaf_kp = KeyPair::generate().expect("leaf key");
        let mut leaf_params =
            CertificateParams::new(vec!["example.com".to_string()]).expect("leaf params");
        let mut leaf_dn = DistinguishedName::new();
        leaf_dn.push(DnType::CommonName, "example.com");
        leaf_params.distinguished_name = leaf_dn;
        let leaf_cert = leaf_params
            .signed_by(&leaf_kp, &ca_issuer)
            .expect("ca-signed leaf");

        let client_kp = KeyPair::generate().expect("client key");
        let mut client_params = CertificateParams::default();
        let mut client_dn = DistinguishedName::new();
        client_dn.push(DnType::CommonName, "philippe");
        client_dn.push(DnType::OrganizationName, "admins");
        client_params.distinguished_name = client_dn;
        let client_cert = client_params
            .self_signed(&client_kp)
            .expect("client self-sign");

        Fixtures {
            ca_bundle: format!("{}{}", leaf_cert.pem(), ca_cert.pem()),
            client_cert: client_cert.pem(),
            client_key: client_kp.serialize_pem(),
        }
    });

    #[test]
    fn load_certificate_bundle_rejects_invalid_pem() {
        let content = "-----BEGIN INVALID CERTIFICATE-----LOLNOP-----END CERTIFICATE-----";
        let tmp_dir = tempfile::tempdir().unwrap();
        let file_path = tmp_dir.path().join("test.txt");
        fs::write(&file_path, content).unwrap();

        let invalid_certificates = load_certificate_bundle(&Pem::File(file_path));
        assert!(invalid_certificates.is_err());
    }

    #[test]
    fn rustls_tls_builds_with_and_without_ca_bundle() {
        assert!(build_client(Client::builder(), &ClientTls::default()).is_ok());

        let tmp_dir = tempfile::tempdir().unwrap();
        let file_path = tmp_dir.path().join("bundle.pem");
        fs::write(&file_path, &FIXTURES.ca_bundle).unwrap();

        let client = build_client(
            Client::builder(),
            &ClientTls {
                server_ca_bundle: Some(Pem::File(file_path)),
                identity: None,
            },
        );
        assert!(client.is_ok());
    }

    fn self_signed_ca_der(common_name: &str) -> CertificateDer<'static> {
        let key = KeyPair::generate().expect("ca key");
        let mut params = CertificateParams::new(vec![]).expect("ca params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params
            .self_signed(&key)
            .expect("ca self-sign")
            .der()
            .clone()
    }

    /// One system certificate rustls cannot parse is skipped rather than
    /// costing every client its TLS, and a configured bundle is trusted beside
    /// the system roots.
    #[test]
    fn roots_skip_an_unparsable_system_certificate_and_add_configured_ones() {
        let mut system = CertificateResult::default();
        system.certs = vec![
            self_signed_ca_der("System CA"),
            CertificateDer::from(vec![0u8; 16]),
        ];
        let configured = Certificate::from_pem_bundle(FIXTURES.ca_bundle.as_bytes()).unwrap();

        let roots = collect_roots(system, configured).expect("roots must be collected");

        assert_eq!(
            roots.len(),
            3,
            "the parsable system root and both configured certificates"
        );
    }

    /// A configured bundle is enough where the system has none; with neither,
    /// no TLS connection could ever verify, so the client is not built.
    #[test]
    fn roots_need_a_system_or_a_configured_certificate() {
        let configured = Certificate::from_pem_bundle(FIXTURES.ca_bundle.as_bytes()).unwrap();
        assert_eq!(
            collect_roots(CertificateResult::default(), configured)
                .unwrap()
                .len(),
            2
        );
        assert!(collect_roots(CertificateResult::default(), Vec::new()).is_err());
    }

    /// A certificate file with no trailing newline still yields an identity:
    /// its `END` marker would otherwise run into the key's `BEGIN` marker and
    /// the key would be skipped.
    #[test]
    fn load_identity_accepts_a_certificate_without_a_trailing_newline() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let cert_file_path = tmp_dir.path().join("certificate.pem");
        fs::write(&cert_file_path, FIXTURES.client_cert.trim_end()).unwrap();

        let key_file_path = tmp_dir.path().join("private-key.pem");
        fs::write(&key_file_path, &FIXTURES.client_key).unwrap();

        let identity = MtlsIdentity {
            certificate: Pem::File(cert_file_path),
            private_key: Pem::File(key_file_path.clone()),
        };
        let loaded = load_identity(&identity);
        assert!(
            loaded.is_ok(),
            "an unterminated certificate must not lose the key: {loaded:?}"
        );

        fs::write(&key_file_path, &FIXTURES.ca_bundle).unwrap();
        assert!(load_identity(&identity).is_err());
    }

    /// A value holding PEM is the material itself, so a certificate resolved
    /// from a secret reference needs no file; anything else names a file.
    #[test]
    fn pem_is_inline_only_when_it_starts_with_a_pem_header() {
        let identity = MtlsIdentity {
            certificate: Pem::from(FIXTURES.client_cert.clone()),
            private_key: Pem::from(format!("\n{}", FIXTURES.client_key)),
        };
        assert!(load_identity(&identity).is_ok());

        let path = Pem::from("/etc/angos/BEGIN.pem".to_string());
        assert_eq!(path, Pem::File("/etc/angos/BEGIN.pem".into()));
    }

    /// A certificate without its key, or a key without its certificate, would
    /// otherwise connect without a client identity and fail later as an
    /// unauthorized client.
    #[test]
    fn a_half_identity_is_refused() {
        let half = ClientTls::try_from(ClientTlsFields {
            server_ca_bundle: None,
            client_certificate_bundle: Some(Pem::File("cert.pem".into())),
            client_private_key: None,
        });
        assert!(half.is_err());
        let none = ClientTls::try_from(ClientTlsFields {
            server_ca_bundle: None,
            client_certificate_bundle: None,
            client_private_key: None,
        });
        assert_eq!(none, Ok(ClientTls::default()));
    }

    /// A username without its password would otherwise run anonymous.
    #[test]
    fn a_half_credential_pair_is_refused() {
        assert!(BasicAuth::from_pair(Some("ci".to_string()), None).is_err());
        assert!(BasicAuth::from_pair(None, Some(Secret::new("pw".to_string()))).is_err());
        assert_eq!(BasicAuth::from_pair(None, None), Ok(None));
    }
}
