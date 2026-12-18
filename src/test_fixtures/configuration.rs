use toml::de::DeTable;

use crate::configuration::{Configuration, Error};
use crate::metrics_provider;

pub const MINIMAL_CONFIG_TOML: &str = r#"
    [blob_store.fs]
    root_dir = "/tmp/test"

    [metadata_store.fs]
    root_dir = "/tmp/test"

    [cache.memory]

    [server]
    bind_address = "0.0.0.0"
    port = 8000

    [global]
    update_pull_time = false
    max_concurrent_cache_jobs = 10
"#;

/// Parses `toml` as a whole configuration, as a single `-c` file is.
///
/// # Errors
///
/// Returns an error when `toml` is not a valid configuration.
pub fn parse_config(toml: &str) -> Result<Configuration, Error> {
    let table = DeTable::parse(toml).map_err(|e| Error::InvalidFormat(e.to_string()))?;
    Configuration::from_table(table, Some(toml))
}

/// Returns the shared minimal test configuration.
///
/// # Panics
///
/// Panics if the built-in TOML fixture becomes invalid.
#[must_use]
pub fn minimal_config() -> Configuration {
    metrics_provider::initialize_metrics();
    parse_config(MINIMAL_CONFIG_TOML).unwrap()
}

#[must_use]
pub fn config_toml(extra: &str) -> String {
    format!("{MINIMAL_CONFIG_TOML}\n{extra}")
}

/// Loads the shared minimal test configuration with extra TOML appended.
///
/// # Panics
///
/// Panics when the appended TOML makes the configuration invalid.
#[must_use]
pub fn load_config(extra: &str) -> Configuration {
    try_load_config(extra).unwrap()
}

/// Tries to load the shared minimal test configuration with extra TOML appended.
///
/// Also initializes the test metrics provider: virtually every component built
/// from a test configuration records metrics somewhere down the line.
///
/// # Errors
///
/// Returns an error when the appended TOML makes the configuration invalid.
pub fn try_load_config(extra: &str) -> Result<Configuration, Error> {
    metrics_provider::initialize_metrics();
    parse_config(&config_toml(extra))
}
