//! Dynamically generated OIDC / JWT signing key fixtures for unit tests.
//!
//! Keys are ECDSA P-256 (ES256). Generated once per test process and cached
//! via `LazyLock`.

use std::sync::LazyLock;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::PublicKey;
use p256::elliptic_curve::pkcs8::DecodePublicKey;
use p256::elliptic_curve::sec1::ToSec1Point;
use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};

struct OidcKey {
    pem: String,
    jwk_x: String,
    jwk_y: String,
}

fn generate_key() -> OidcKey {
    let kp = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("rcgen ECDSA key generation");
    let pem = kp.serialize_pem();

    // Parse the SPKI public key with p256 to obtain the uncompressed EC point, then split into
    // the 32-byte X and Y coordinates for the JWK.
    let public_key =
        PublicKey::from_public_key_pem(&kp.public_key_pem()).expect("valid P-256 SPKI public key");
    let point = public_key.to_sec1_point(false); // uncompressed: 0x04 || X || Y
    let x = point.x().expect("uncompressed point has x coordinate");
    let y = point.y().expect("uncompressed point has y coordinate");

    OidcKey {
        pem,
        jwk_x: URL_SAFE_NO_PAD.encode(x),
        jwk_y: URL_SAFE_NO_PAD.encode(y),
    }
}

static PRIMARY: LazyLock<OidcKey> = LazyLock::new(generate_key);
static ALT: LazyLock<OidcKey> = LazyLock::new(generate_key);

#[must_use]
pub fn private_key_pem() -> &'static str {
    &PRIMARY.pem
}

#[must_use]
pub fn alt_private_key_pem() -> &'static str {
    &ALT.pem
}

#[must_use]
pub fn jwk_x() -> &'static str {
    &PRIMARY.jwk_x
}

#[must_use]
pub fn jwk_y() -> &'static str {
    &PRIMARY.jwk_y
}

pub const KID: &str = "unit-test-key-1";
