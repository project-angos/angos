use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use angos_kubernetes_client::Kind;

/// Where configuration documents come from, as given to `-c`.
#[derive(Debug, PartialEq, Eq)]
pub enum Source {
    File(PathBuf),
    /// One key of a named `ConfigMap` or `Secret`.
    Object {
        kind: Kind,
        name: String,
        key: String,
    },
    /// Every key of every `ConfigMap` or `Secret` a label selector matches,
    /// ordered by object name, then by key.
    Selector {
        kind: Kind,
        selector: String,
    },
}

impl FromStr for Source {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        for kind in [Kind::ConfigMap, Kind::Secret] {
            if let Some(selector) = value.strip_prefix(&format!("{kind}-selector:")) {
                if selector.is_empty() {
                    return Err(format!("{value}: expected {kind}-selector:SELECTOR"));
                }
                return Ok(Self::Selector {
                    kind,
                    selector: selector.to_string(),
                });
            }
            if let Some(object) = value.strip_prefix(&format!("{kind}:")) {
                return match object.split_once('/') {
                    Some((name, key)) if !name.is_empty() && !key.is_empty() => Ok(Self::Object {
                        kind,
                        name: name.to_string(),
                        key: key.to_string(),
                    }),
                    _ => Err(format!("{value}: expected {kind}:NAME/KEY")),
                };
            }
        }
        Ok(Self::File(PathBuf::from(value)))
    }
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(path) => write!(f, "{}", path.display()),
            Self::Object { kind, name, key } => write!(f, "{kind}:{name}/{key}"),
            Self::Selector { kind, selector } => write!(f, "{kind}-selector:{selector}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kubernetes_prefixes_name_objects_and_anything_else_is_a_file() {
        let object = |kind, name: &str, key: &str| Source::Object {
            kind,
            name: name.to_string(),
            key: key.to_string(),
        };
        for (value, expected) in [
            (
                "configmap:angos-config/config.toml",
                object(Kind::ConfigMap, "angos-config", "config.toml"),
            ),
            (
                "secret:angos-credentials/secrets.toml",
                object(Kind::Secret, "angos-credentials", "secrets.toml"),
            ),
            (
                "secret-selector:angos.dev/config=main",
                Source::Selector {
                    kind: Kind::Secret,
                    selector: "angos.dev/config=main".to_string(),
                },
            ),
            (
                "./configmap:x/y",
                Source::File(PathBuf::from("./configmap:x/y")),
            ),
        ] {
            assert_eq!(value.parse::<Source>(), Ok(expected), "{value}");
        }
    }

    /// A `ConfigMap` or `Secret` holds several documents, so a key is required.
    #[test]
    fn an_object_without_a_key_or_a_selector_without_labels_is_refused() {
        for value in [
            "configmap:angos-config",
            "secret:angos-credentials/",
            "configmap:/config.toml",
            "configmap-selector:",
        ] {
            assert!(value.parse::<Source>().is_err(), "{value} must be refused");
        }
    }
}
