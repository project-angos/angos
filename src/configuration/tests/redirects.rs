use crate::test_fixtures::configuration::{config_toml, parse_config};

#[test]
fn redirect_flags_deserialize_with_true_default() {
    let toml = config_toml("enable_blob_redirect = false");
    let config = parse_config(&toml).unwrap();
    assert!(!config.global.redirect.blob);
    assert!(
        config.global.redirect.manifest,
        "an omitted redirect flag defaults to true"
    );
}
