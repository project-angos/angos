use angos_oci::{Digest, Namespace, Reference};

use crate::event_webhook::event::{Event, EventSubject};

/// A `manifest.push` event for tests that only need one to deliver.
///
/// # Panics
///
/// Panics if the built-in digest or namespace becomes invalid.
#[must_use]
pub fn create_test_event() -> Event {
    let digest: Digest = "sha256:abc1230000000000000000000000000000000000000000000000000000000000"
        .parse()
        .expect("test digest should parse");
    Event::new(
        EventSubject::ManifestPush {
            digest: digest.clone(),
            reference: Reference::Digest(digest),
        },
        &Namespace::try_new("test/repo").expect("test namespace should parse"),
        "test-repo",
        None,
    )
}
