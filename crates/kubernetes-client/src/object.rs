use std::collections::BTreeMap;
use std::fmt;

use angos_secret::Secret;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;

use crate::error::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    ConfigMap,
    Secret,
}

impl Kind {
    /// The resource name in API paths.
    #[must_use]
    pub fn plural(self) -> &'static str {
        match self {
            Self::ConfigMap => "configmaps",
            Self::Secret => "secrets",
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ConfigMap => "configmap",
            Self::Secret => "secret",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Selector {
    /// The one object of this name, or none.
    Name(String),
    /// Every object matching this label selector, such as `app=angos,tier!=dev`.
    Labels(String),
}

/// The objects of one kind a list or a watch covers.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Query {
    pub kind: Kind,
    pub selector: Selector,
}

impl fmt::Display for Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.selector {
            Selector::Name(name) => write!(f, "{} {name}", self.kind),
            Selector::Labels(labels) => write!(f, "{} matching {labels}", self.kind.plural()),
        }
    }
}

/// A `ConfigMap` or `Secret`, its values decoded to bytes.
#[derive(Debug)]
pub struct Object {
    pub name: String,
    pub data: BTreeMap<String, Secret<Vec<u8>>>,
}

/// The objects a query selects, by name, and the version to watch from.
#[derive(Debug)]
pub struct ObjectList {
    pub resource_version: String,
    pub items: Vec<Object>,
}

#[derive(Deserialize)]
pub struct ObjectListResponse {
    metadata: ListMeta,
    items: Vec<ObjectResponse>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMeta {
    resource_version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectResponse {
    metadata: ObjectMeta,
    #[serde(default)]
    data: BTreeMap<String, String>,
    #[serde(default)]
    binary_data: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct ObjectMeta {
    name: String,
}

impl ObjectListResponse {
    /// Decodes every value: a `ConfigMap`'s `data` is text and its `binaryData`
    /// base64, while all of a `Secret`'s `data` is base64.
    pub fn decode(self, kind: Kind) -> Result<ObjectList, Error> {
        let mut items = Vec::with_capacity(self.items.len());
        for item in self.items {
            let name = item.metadata.name;
            let (mut data, encoded) = match kind {
                Kind::ConfigMap => (
                    item.data
                        .into_iter()
                        .map(|(key, value)| (key, Secret::new(value.into_bytes())))
                        .collect(),
                    item.binary_data,
                ),
                Kind::Secret => (BTreeMap::new(), item.data),
            };
            for (key, value) in encoded {
                let bytes = STANDARD.decode(&value).map_err(|e| {
                    Error::Request(format!("{kind} {name} key {key} is not base64: {e}"))
                })?;
                data.insert(key, Secret::new(bytes));
            }
            items.push(Object { name, data });
        }
        items.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(ObjectList {
            resource_version: self.metadata.resource_version,
            items,
        })
    }
}

/// One line of a watch stream.
#[derive(Deserialize)]
pub struct WatchEvent {
    #[serde(rename = "type")]
    pub kind: EventKind,
    pub object: EventObject,
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventKind {
    Added,
    Modified,
    Deleted,
    Bookmark,
    Error,
}

/// The fields read off an event's object: its version, or for an `ERROR`
/// event the `Status` code and message.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventObject {
    #[serde(default)]
    pub metadata: EventMeta,
    pub code: Option<u16>,
    #[serde(default)]
    pub message: String,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventMeta {
    #[serde(default)]
    pub resource_version: String,
}

/// The body of a refused request.
#[derive(Deserialize)]
pub struct Status {
    pub message: String,
}
