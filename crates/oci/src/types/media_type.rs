use crate::types::Error;
use crate::types::constants::{
    DOCKER_MANIFEST_LIST_MEDIA_TYPE, DOCKER_MANIFEST_MEDIA_TYPE, OCI_EMPTY_MEDIA_TYPE,
    OCI_INDEX_MEDIA_TYPE, OCI_MANIFEST_MEDIA_TYPE,
};

/// An RFC 6838 `restricted-name`: an alphanumeric first char, then alphanumerics
/// and `!#$&-^_.+`, at most 127 chars. The `+suffix` of a structured syntax
/// (e.g. `+json`) is covered by the `+`.
pub fn is_restricted_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 127
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || b"!#$&^_.+-".contains(&byte))
}

/// A bare RFC 6838 media type. Only a header may carry a parameter section,
/// which [`Self::from_content_type`] drops; a `mediaType` naming one is
/// malformed.
#[derive(Clone, Debug, Ord, Eq, Hash, PartialEq, PartialOrd)]
pub struct MediaType(String);

impl MediaType {
    /// # Errors
    ///
    /// Returns an error when `s` is not an RFC 6838 `type/subtype` media type,
    /// each a restricted name.
    pub fn try_new(s: &str) -> Result<Self, Error> {
        if s.split_once('/')
            .is_some_and(|(kind, subtype)| is_restricted_name(kind) && is_restricted_name(subtype))
        {
            Ok(Self(s.to_owned()))
        } else {
            Err(Error::MediaType(s.to_string()))
        }
    }

    /// The media type of a `Content-Type` header, dropping the parameter
    /// section (`; charset=utf-8`) a sender may attach: the spec has a registry
    /// ignore parameters there and never send them back.
    ///
    /// # Errors
    ///
    /// Returns an error when what precedes the parameters is not a media type.
    pub fn from_content_type(value: &str) -> Result<Self, Error> {
        match value.split_once(';') {
            Some((essence, _)) => Self::try_new(essence.trim_end()),
            None => Self::try_new(value),
        }
    }

    #[must_use]
    pub fn oci_manifest() -> Self {
        Self(OCI_MANIFEST_MEDIA_TYPE.to_owned())
    }

    #[must_use]
    pub fn oci_index() -> Self {
        Self(OCI_INDEX_MEDIA_TYPE.to_owned())
    }

    #[must_use]
    pub fn oci_empty() -> Self {
        Self(OCI_EMPTY_MEDIA_TYPE.to_owned())
    }

    #[must_use]
    pub fn docker_manifest() -> Self {
        Self(DOCKER_MANIFEST_MEDIA_TYPE.to_owned())
    }

    #[must_use]
    pub fn docker_manifest_list() -> Self {
        Self(DOCKER_MANIFEST_LIST_MEDIA_TYPE.to_owned())
    }
}

str_newtype!(MediaType);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_media_types() {
        for input in [
            "application/vnd.oci.image.manifest.v1+json",
            "application/vnd.oci.image.index.v1+json",
            "application/vnd.docker.distribution.manifest.list.v2+json",
            "application/vnd.oci.image.layer.v1.tar+gzip",
            "application/vnd.oci.image.layer.v1.tar",
            "application/json",
            "text/plain",
            "application/octet-stream",
        ] {
            assert!(
                MediaType::try_new(input).is_ok(),
                "'{input}' must be accepted"
            );
        }
    }

    #[test]
    fn test_content_type_parameters_are_dropped_only_for_a_header() {
        for input in [
            "application/json; charset=utf-8",
            "application/json;charset=utf-8",
            "application/json\t; charset=utf-8; boundary=x",
        ] {
            assert_eq!(
                MediaType::from_content_type(input).unwrap(),
                "application/json"
            );
            assert!(MediaType::try_new(input).is_err(), "'{input}' is not bare");
            assert!(MediaType::try_from(input.to_string()).is_err());
        }
    }

    #[test]
    fn test_invalid_media_types_rejected() {
        for input in [
            "",
            "application",
            "application/",
            "/json",
            "appl ication/json",
            "application/vnd oci",
        ] {
            assert!(
                MediaType::try_new(input).is_err(),
                "'{input}' must be rejected"
            );
        }
    }
}
