use bytesize::ByteSize;
use serde::Deserialize;

/// Credentials are plain `String`s: callers wanting redaction keep their own
/// secret wrapper and expose it when building this config.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BackendConfig {
    pub access_key_id: String,
    pub secret_key: String,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub key_prefix: String,
    pub transport: TransportConfig,
    pub user_agent: Option<String>,
}

/// How requests are sized, timed and retried, whichever bucket they go to.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(default)]
pub struct TransportConfig {
    pub multipart_copy_threshold: ByteSize,
    pub multipart_copy_chunk_size: ByteSize,
    pub multipart_copy_jobs: usize,
    pub multipart_part_size: ByteSize,
    pub operation_timeout_secs: u64,
    pub operation_attempt_timeout_secs: u64,
    pub max_attempts: u32,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_cooldown_secs: u64,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            multipart_copy_threshold: ByteSize::gb(5),
            multipart_copy_chunk_size: ByteSize::mb(100),
            multipart_copy_jobs: 4,
            multipart_part_size: ByteSize::mib(50),
            operation_timeout_secs: 900,
            operation_attempt_timeout_secs: 300,
            max_attempts: 3,
            circuit_breaker_threshold: 5,
            circuit_breaker_cooldown_secs: 10,
        }
    }
}
