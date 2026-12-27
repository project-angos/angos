use crate::configuration::Error;
use crate::test_fixtures::configuration::{config_toml, load_config, parse_config};

#[test]
fn global_sizes_must_be_greater_than_zero() {
    for key in [
        "max_manifest_size",
        "max_blob_size",
        "max_index_size",
        "blob_stream_frame_size",
    ] {
        match parse_config(&config_toml(&format!("{key} = 0"))) {
            Err(Error::InvalidFormat(msg)) => {
                assert!(msg.contains(&format!("global.{key} must be greater than zero")));
            }
            other => panic!("Expected InvalidFormat error for {key}, got {other:?}"),
        }
    }
}

#[test]
fn test_validate_webhook_referenced_globally() {
    let config = config_toml(
        r#"
    authorization_webhook = "my-webhook"

    [auth.webhook.my-webhook]
    url = "https://example.com/webhook"
    timeout_ms = 5000
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_ok());
}

#[test]
fn test_validate_webhook_missing_global_reference() {
    let config = config_toml(
        r#"
    authorization_webhook = "nonexistent-webhook"
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_err());
    match result {
        Err(Error::InvalidFormat(msg)) => {
            assert!(msg.contains("Webhook 'nonexistent-webhook' not found"));
            assert!(msg.contains("referenced globally"));
        }
        _ => panic!("Expected InvalidFormat error"),
    }
}

#[test]
fn test_validate_webhook_missing_repository_reference() {
    let config = config_toml(
        r#"
    [repository.myapp]
    authorization_webhook = "missing-webhook"
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_err());
    match result {
        Err(Error::InvalidFormat(msg)) => {
            assert!(msg.contains("Webhook 'missing-webhook' not found"));
            assert!(msg.contains("referenced in 'myapp' repository"));
        }
        _ => panic!("Expected InvalidFormat error"),
    }
}

#[test]
fn test_validate_webhook_empty_string_in_repository() {
    let config = config_toml(
        r#"
    [repository.myapp]
    authorization_webhook = ""
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_ok());
}

#[test]
fn test_validate_invalid_webhook_config() {
    let config = config_toml(
        r#"
    [auth.webhook.bad-webhook]
    url = "ht!tp://::invalid"
    timeout_ms = 5000
    "#,
    );

    let result = parse_config(&config);
    let err = result.expect_err("malformed webhook URL must fail to load");
    assert!(
        err.to_string().contains("url"),
        "error should mention the offending url field: {err}"
    );
}

#[test]
fn event_webhook_bad_global_reference_fails_load() {
    let config = config_toml(
        r#"
    event_webhooks = ["nonexistent-hook"]
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_err());
    let msg = result.unwrap_err().to_string();
    assert!(
        msg.contains("nonexistent-hook"),
        "Error must name the unresolved webhook: {msg}"
    );
    assert!(
        msg.contains("globally") || msg.contains("global"),
        "Error must identify global as the source: {msg}"
    );
}

/// The token travels with every delivery, so a signature keyed by it proves
/// nothing.
#[test]
fn event_webhook_signing_secret_must_differ_from_the_token() {
    let hook = |secrets: &str| {
        config_toml(&format!(
            r#"
    [event_webhook.hook]
    url = "https://example.com/hook"
    policy = "optional"
    events = ["manifest.push"]
    {secrets}
    "#
        ))
    };

    parse_config(&hook("signing_secret = \"s\"\ntoken = \"t\"")).unwrap();
    assert!(parse_config(&hook("signing_secret = \"s\"\ntoken = \"s\"")).is_err());
}

#[test]
fn event_webhook_bad_repo_reference_fails_load() {
    let config = config_toml(
        r#"
    [repository.prod]
    event_webhooks = ["ghost-hook"]
    "#,
    );

    let result = parse_config(&config);
    assert!(result.is_err());
    let msg = result.unwrap_err().to_string();
    assert!(
        msg.contains("ghost-hook"),
        "Error must name the unresolved webhook: {msg}"
    );
    assert!(
        msg.contains("prod"),
        "Error must identify the repository as the source: {msg}"
    );
}

#[test]
fn ui_sign_in_provider_must_be_a_configured_oidc_provider() {
    let config = config_toml(
        r#"
    [ui]
    enabled = true

    [ui.oidc]
    provider = "dex"
    client_id = "angos-ui"

    [auth.oidc.okta]
    issuer = "https://org.okta.com"
    "#,
    );

    let result = parse_config(&config);
    match result {
        Err(Error::InvalidFormat(msg)) => {
            assert!(msg.contains("ui.oidc.provider 'dex' has no matching auth.oidc provider"));
        }
        other => panic!("Expected InvalidFormat error, got {other:?}"),
    }
}

#[test]
fn ui_sign_in_accepts_a_configured_oidc_provider() {
    let config = config_toml(
        r#"
    [ui]
    enabled = true

    [ui.oidc]
    provider = "dex"
    client_id = "angos-ui"

    [auth.oidc.dex]
    issuer = "https://dex.example.com"
    "#,
    );

    let configuration = parse_config(&config).unwrap();

    assert_eq!(configuration.ui.oidc.unwrap().client_id, "angos-ui");
}

/// Loads the minimal configuration with a scanner and `extra` appended.
fn scan_error(extra: &str) -> String {
    let config = config_toml(&format!(
        r#"
    [global.scan]
    url = "http://scanner:8766"
    token = "scan-secret"
    {extra}
    "#
    ));
    match parse_config(&config) {
        Err(Error::InvalidFormat(msg)) => msg,
        other => panic!("Expected InvalidFormat error, got {other:?}"),
    }
}

/// Each of these used to load and then fail every request it was used for.
#[test]
fn unusable_scanner_and_webhook_settings_fail_load() {
    let scanner = |url: &str, timeout: u32| {
        format!("[global.scan]\nurl = \"{url}\"\ntoken = \"t\"\ntimeout_secs = {timeout}\n")
    };
    let webhook = |timeout: u32| {
        format!(
            "[event_webhook.hook]\nurl = \"http://hook\"\npolicy = \"required\"\n\
             events = [\"manifest.push\"]\ntimeout_ms = {timeout}\n"
        )
    };

    parse_config(&config_toml(&scanner("http://scanner:8080", 1))).unwrap();
    parse_config(&config_toml(&webhook(1))).unwrap();
    for extra in [
        scanner("scanner:8080", 1),
        scanner("http://scanner:8080", 0),
        webhook(0),
    ] {
        assert!(parse_config(&config_toml(&extra)).is_err(), "{extra}");
    }
}

#[test]
fn scan_and_index_policies_parse_at_both_levels() {
    let config = load_config(
        r#"
    [global.scan]
    url = "http://scanner:8766"
    token = "scan-secret"
    rules = ["image.scanned_at < now() - days(30)"]

    [global.index]
    default = "index"

    [repository."apps".scan]
    default = "scan"

    [repository."apps".index]
    rules = ["image.tag == 'latest'"]
    "#,
    );
    let scan = &config.global.scan.as_ref().unwrap().policy;
    assert_eq!(
        scan.default, None,
        "a service table without a default skips"
    );
    assert_eq!(scan.rules.len(), 1);
    assert!(config.global.index.as_ref().unwrap().is_set());
    let apps = &config.repository["apps"];
    assert!(apps.scan.as_ref().unwrap().default.is_some());
    assert_eq!(apps.index.as_ref().unwrap().rules.len(), 1);
}

#[test]
fn a_repository_scan_table_requires_the_scanner() {
    let config = config_toml(
        r#"
    [repository."apps".scan]
    default = "scan"
    "#,
    );
    match parse_config(&config) {
        Err(Error::InvalidFormat(msg)) => {
            assert!(
                msg.contains(
                    "repository 'apps' has a scan table but [global.scan] is not configured"
                ),
                "{msg}"
            );
        }
        other => panic!("Expected InvalidFormat error, got {other:?}"),
    }
}

#[test]
fn a_scan_or_index_table_decides_something() {
    let msg = scan_error(
        r#"
    [repository."apps".scan]
    "#,
    );
    assert!(
        msg.contains(r#"repository."apps".scan sets neither default nor rules"#),
        "{msg}"
    );
    let msg = scan_error(
        r"
    [global.index]
    ",
    );
    assert!(
        msg.contains("global.index sets neither default nor rules"),
        "{msg}"
    );
}

#[test]
fn policy_rules_reading_pull_times_require_update_pull_time() {
    let msg = scan_error(r#"rules = ["image.last_pulled_at > now() - days(7)"]"#);
    assert!(
        msg.contains("global.scan.rules use last_pulled_at or top_pulled"),
        "{msg}"
    );
    let msg = scan_error(
        r#"
    [repository."apps".index]
    rules = ["top_pulled(5)"]
    "#,
    );
    assert!(
        msg.contains(r#"repository."apps".index.rules use last_pulled_at or top_pulled"#),
        "{msg}"
    );
}

/// Serde leaves refusing unknown keys beside `flatten` unsupported, so every
/// section that flattens another is checked, plus the policy typo that would
/// leave an `allow` default with no rules.
#[test]
fn a_misspelled_key_is_refused_in_every_section() {
    for (section, typo) in [
        ("", "enable_blob_redirct = false"),
        ("[global.access_policy]\ndefault = \"allow\"", "rule = []"),
        (
            "[global.scan]\nurl = \"http://scanner:8766\"\ntoken = \"t\"",
            "timeout_sec = 60",
        ),
        (
            "[auth.webhook.hook]\nurl = \"http://hook\"\ntimeout_ms = 500\nbearer_token = \"t\"",
            "cache_ttl = 60",
        ),
        (
            "[auth.oidc.ci]\nissuer = \"https://issuer\"",
            "required_audiences = \"angos\"",
        ),
        (
            "[event_webhook.hook]\nurl = \"http://hook\"\npolicy = \"optional\"\nevents = [\"manifest.push\"]",
            "tokn = \"t\"",
        ),
    ] {
        let valid = config_toml(section);
        if let Err(e) = parse_config(&valid) {
            panic!("{section:?} must load: {e}");
        }
        assert!(
            parse_config(&format!("{valid}\n{typo}")).is_err(),
            "{typo} under {section:?} must be refused"
        );
    }
}

/// `angos scanner` can share the registry's file, so its section loads.
#[test]
fn a_scanner_section_is_accepted() {
    parse_config(&config_toml("[scanner]\nport = 8766")).expect("a [scanner] section must load");
}
