//! Blob-store configuration: the TOML-facing [`BlobStoreConfig`] operators
//! write under `[blob_store.fs]` or `[blob_store.s3]`, and the wiring of the
//! storage handles it selects.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tracing::info;

use angos_s3_client::{
    Backend as S3HttpBackend, BackendConfig as S3ClientConfig, Error as S3ClientError,
    TransportConfig,
};
use angos_storage::fs::{Backend as StorageFsBackend, Durability};
use angos_storage::s3::{Backend as StorageS3Backend, DEFAULT_RANGE_CONCURRENCY};
use angos_storage::{ObjectStore, PresignedStore};

use crate::registry::Error;
use crate::registry::blob_store::{BlobStore, DEFAULT_PRESIGN_TTL};
use crate::registry::s3_connection::S3ConnectionConfig;

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
pub struct FsBackendConfig {
    pub root_dir: PathBuf,
    #[serde(default)]
    pub sync_to_disk: bool,
}

impl FsBackendConfig {
    /// The object store these settings describe, for blobs or metadata.
    pub fn build(&self) -> StorageFsBackend {
        let durability = if self.sync_to_disk {
            Durability::Fsync
        } else {
            Durability::Buffered
        };
        StorageFsBackend::new(&self.root_dir, durability)
    }
}

/// An S3-backed store, for blobs or metadata. Connection fields are required
/// apart from `key_prefix`; transport fields all default.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct S3BackendConfig {
    #[serde(flatten)]
    pub connection: S3ConnectionConfig,
    #[serde(flatten)]
    pub transport: TransportFields,
}

impl S3BackendConfig {
    /// The object store these settings describe, connection and transport
    /// alike; the one place either store's S3 backend is built.
    pub fn build(&self) -> Result<StorageS3Backend, S3ClientError> {
        let client = S3ClientConfig {
            transport: self.transport.client.clone(),
            ..self.connection.to_client_config()
        };
        let http = S3HttpBackend::try_new(&client)?;
        Ok(StorageS3Backend::builder(Arc::new(http))
            .part_size(self.transport.client.multipart_part_size.as_u64())
            .uniform_parts(self.transport.multipart_uniform_parts)
            .range_concurrency(self.transport.children_scan_concurrency)
            .build())
    }
}

/// The settings of an S3 store besides its connection, all flat TOML keys: the
/// client's own, then those of the storage layer over it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default)]
pub struct TransportFields {
    #[serde(flatten)]
    pub client: TransportConfig,
    pub multipart_uniform_parts: bool,
    /// Max concurrent range chains a truncated children/flat scan fans out to.
    pub children_scan_concurrency: usize,
    pub presign_ttl_secs: PresignTtl,
}

/// Lifetime, in seconds, of a generated presigned download URL. S3 refuses one
/// above seven days, and a URL living 0 seconds is expired when issued.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(try_from = "u64")]
pub struct PresignTtl(Duration);

impl PresignTtl {
    const MAX_SECS: u64 = 604_800;
}

impl TryFrom<u64> for PresignTtl {
    type Error = String;

    fn try_from(secs: u64) -> Result<Self, Self::Error> {
        if (1..=Self::MAX_SECS).contains(&secs) {
            Ok(Self(Duration::from_secs(secs)))
        } else {
            Err(format!(
                "presign_ttl_secs must be between 1 and {}, got {secs}",
                Self::MAX_SECS
            ))
        }
    }
}

impl Default for PresignTtl {
    fn default() -> Self {
        Self(DEFAULT_PRESIGN_TTL)
    }
}

impl Default for TransportFields {
    fn default() -> Self {
        Self {
            client: TransportConfig::default(),
            multipart_uniform_parts: false,
            children_scan_concurrency: DEFAULT_RANGE_CONCURRENCY,
            presign_ttl_secs: PresignTtl::default(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum BlobStoreConfig {
    #[serde(rename = "fs")]
    FS(FsBackendConfig),
    #[serde(rename = "s3")]
    S3(Box<S3BackendConfig>),
}

impl BlobStoreConfig {
    /// Build the [`BlobStore`]: FS wires only the object store, S3 also wires
    /// the presign backend for download URLs.
    pub fn build_backend(&self) -> Result<BlobStore, Error> {
        match self {
            BlobStoreConfig::FS(config) => {
                info!("Using filesystem storage backend");
                let object: Arc<dyn ObjectStore> = Arc::new(config.build());
                Ok(BlobStore::new(object, None))
            }
            BlobStoreConfig::S3(config) => {
                info!("Using S3 storage backend");
                let backend = Arc::new(config.build().map_err(|e| Error::Internal(e.to_string()))?);
                let object: Arc<dyn ObjectStore> = backend.clone();
                let presign: Arc<dyn PresignedStore> = backend;
                let PresignTtl(ttl) = config.transport.presign_ttl_secs;
                Ok(BlobStore::new(object, Some((presign, ttl))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use angos_oci::Digest;
    use angos_secret::Secret;

    use super::*;

    #[test]
    fn a_presigned_url_lives_between_one_second_and_seven_days() {
        for (secs, valid) in [(0, false), (1, true), (604_800, true), (604_801, false)] {
            assert_eq!(PresignTtl::try_from(secs).is_ok(), valid, "{secs} s");
        }
    }

    #[tokio::test]
    async fn fs_backend_builds() {
        let temp_dir = TempDir::new().unwrap();
        let config = BlobStoreConfig::FS(FsBackendConfig {
            root_dir: temp_dir.path().to_path_buf(),
            sync_to_disk: false,
        });
        let backend = config.build_backend().unwrap();
        assert_eq!(
            backend
                .presigned_url(&Digest::sha256_of_bytes(b"blob"), None)
                .await
                .unwrap(),
            None,
            "a filesystem store signs no URLs"
        );
    }

    #[tokio::test]
    async fn s3_backend_builds_with_presign() {
        let config = BlobStoreConfig::S3(Box::new(S3BackendConfig {
            connection: S3ConnectionConfig {
                access_key_id: Secret::new("root".to_string()),
                secret_key: Secret::new("roottoor".to_string()),
                endpoint: "http://127.0.0.1:9000".to_string(),
                bucket: "test-bucket".to_string(),
                region: "us-east-1".to_string(),
                key_prefix: String::new(),
            },
            ..S3BackendConfig::default()
        }));
        let backend = config.build_backend().unwrap();
        assert!(
            backend
                .presigned_url(&Digest::sha256_of_bytes(b"blob"), None)
                .await
                .unwrap()
                .is_some(),
            "an S3 store signs a download URL"
        );
    }

    /// Flat TOML must deserialise into both the embedded `S3ConnectionConfig`
    /// and the `TransportFields` knobs.
    #[test]
    fn s3_backend_config_toml_round_trip() {
        let toml = r#"
            access_key_id             = "blob-key"
            secret_key                = "blob-secret"
            endpoint                  = "https://blob.s3.example.com"
            bucket                    = "blob-bucket"
            region                    = "us-west-2"
            key_prefix                = "_blobs"
            multipart_part_size       = "50 MiB"
            multipart_uniform_parts   = true
            multipart_copy_threshold  = "5 GiB"
            multipart_copy_chunk_size = "100 MiB"
            multipart_copy_jobs       = 8
        "#;

        let cfg: S3BackendConfig = toml::from_str(toml).expect("deserialize");
        assert_eq!(cfg.connection.access_key_id.expose(), "blob-key");
        assert_eq!(cfg.connection.secret_key.expose(), "blob-secret");
        assert_eq!(cfg.connection.endpoint, "https://blob.s3.example.com");
        assert_eq!(cfg.connection.bucket, "blob-bucket");
        assert_eq!(cfg.connection.region, "us-west-2");
        assert_eq!(cfg.connection.key_prefix, "_blobs");
        assert!(cfg.transport.multipart_uniform_parts);
        assert_eq!(cfg.transport.client.multipart_copy_jobs, 8);
    }

    /// Connection fields are required, not defaulted.
    #[test]
    fn s3_backend_config_requires_region() {
        let toml = r#"
            access_key_id = "k"
            secret_key    = "s"
            endpoint      = "http://localhost:9000"
            bucket        = "b"
        "#;
        let err = toml::from_str::<S3BackendConfig>(toml).expect_err("region must be required");
        assert!(
            err.to_string().contains("region"),
            "error should mention the missing `region` field, got: {err}"
        );
    }
}
