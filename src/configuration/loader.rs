use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::str;

use angos_kubernetes_client::{Client, Connection, Kind, Object, ObjectList, Query, Selector};
use angos_mtls_client::Pem;
use serde::de::DeserializeOwned;
use toml::Spanned;
use toml::de::DeTable;

use crate::configuration::reference::replace_references;
use crate::configuration::source::Source;
use crate::configuration::{Configuration, Error, ServerConfig, deserialize_table, merge};

/// Reads the configuration sources in order and merges them, later ones
/// winning, then replaces every reference by the value it names.
pub struct Loader {
    pub sources: Vec<Source>,
    pub connection: Connection,
}

/// A loaded configuration, and what it was read from.
pub struct Snapshot<T> {
    pub configuration: T,
    pub watches: Vec<Watch>,
}

/// A file or a Kubernetes query the configuration was read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Watch {
    File(PathBuf),
    /// A watch from the version the query was read at misses no change.
    Kubernetes {
        query: Query,
        resource_version: String,
    },
}

/// One document to merge, and the name its errors are reported under.
struct Document {
    label: String,
    text: String,
}

impl Loader {
    /// Loads a whole, validated registry configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when a source cannot be read or fetched, or when the
    /// merged configuration is invalid.
    pub async fn load(&self) -> Result<Snapshot<Configuration>, Error> {
        let mut snapshot = self.read(Configuration::from_table).await?;
        if let ServerConfig::Tls(listener) = &snapshot.configuration.server {
            let tls = &listener.tls;
            let pems = [
                Some(&tls.server_certificate_bundle),
                Some(&tls.server_private_key),
                tls.client_ca_bundle.as_ref(),
            ];
            for pem in pems {
                if let Some(Pem::File(path)) = pem {
                    snapshot.watches.push(Watch::File(path.clone()));
                }
            }
        }
        Ok(snapshot)
    }

    /// Deserializes the merged sources as `T` alone, with no cross-section
    /// validation: for a subcommand that reads one section on a host where
    /// the rest of a registry's configuration does not apply.
    ///
    /// # Errors
    ///
    /// Returns an error when a source cannot be read or fetched, or when the
    /// merged sources are not a valid `T`.
    pub async fn load_section<T: DeserializeOwned>(&self) -> Result<T, Error> {
        let snapshot = self.read(deserialize_table).await?;
        Ok(snapshot.configuration)
    }

    async fn read<T>(
        &self,
        deserialize: impl for<'a> FnOnce(Spanned<DeTable<'a>>, Option<&'a str>) -> Result<T, Error>,
    ) -> Result<Snapshot<T>, Error> {
        let mut fetcher = Fetcher {
            connection: &self.connection,
            client: None,
            lists: BTreeMap::new(),
        };
        let mut documents = Vec::new();
        for source in &self.sources {
            match source {
                Source::File(path) => documents.push(Document {
                    label: source.to_string(),
                    text: fs::read_to_string(path).map_err(|e| {
                        Error::NotReadable(format!(
                            "Unable to read configuration file {}: {e}",
                            path.display()
                        ))
                    })?,
                }),
                Source::Object { kind, name, key } => {
                    let object = fetcher.object(*kind, name).await?;
                    let value = object.data.get(key).ok_or_else(|| {
                        Error::NotReadable(format!("{kind} {name} has no key {key}"))
                    })?;
                    let label = source.to_string();
                    let text = str::from_utf8(value.expose())
                        .map_err(|e| Error::NotReadable(format!("{label} is not UTF-8: {e}")))?
                        .to_string();
                    documents.push(Document { label, text });
                }
                Source::Selector { kind, selector } => {
                    let query = Query {
                        kind: *kind,
                        selector: Selector::Labels(selector.clone()),
                    };
                    for object in &fetcher.list(query).await?.items {
                        for (key, value) in &object.data {
                            let label = format!("{kind}:{}/{key}", object.name);
                            let text = str::from_utf8(value.expose())
                                .map_err(|e| {
                                    Error::NotReadable(format!("{label} is not UTF-8: {e}"))
                                })?
                                .to_string();
                            documents.push(Document { label, text });
                        }
                    }
                }
            }
        }

        let mut table = merged_table(&documents)?;
        let mut referenced = BTreeSet::new();
        replace_references(table.get_mut(), &mut |_, reference| {
            referenced.insert((reference.kind, reference.name.clone()));
            Ok(None)
        })?;
        for (kind, name) in &referenced {
            fetcher.object(*kind, name).await?;
        }
        replace_references(table.get_mut(), &mut |path, reference| {
            let query = Query {
                kind: reference.kind,
                selector: Selector::Name(reference.name.clone()),
            };
            let value = fetcher
                .lists
                .get(&query)
                .and_then(|list| list.items.first())
                .and_then(|object| object.data.get(&reference.key))
                .ok_or_else(|| {
                    Error::NotReadable(format!(
                        "{path}: {} {} has no key {}",
                        reference.kind, reference.name, reference.key
                    ))
                })?;
            let value = str::from_utf8(value.expose())
                .map_err(|e| Error::NotReadable(format!("{path} is not UTF-8: {e}")))?;
            Ok(Some(value.to_string()))
        })?;

        let configuration = match documents.as_slice() {
            [single] => deserialize(table, Some(&single.text))?,
            // A merged tree spans several documents, so quoting one of them
            // would point at the wrong file. The error names the key path.
            _ => deserialize(table, None).map_err(|e| annotate_sources(e, &documents))?,
        };
        let files = self.sources.iter().filter_map(|source| match source {
            Source::File(path) => Some(Watch::File(path.clone())),
            Source::Object { .. } | Source::Selector { .. } => None,
        });
        let queries = fetcher
            .lists
            .into_iter()
            .map(|(query, list)| Watch::Kubernetes {
                query,
                resource_version: list.resource_version,
            });
        let watches: Vec<Watch> = files.chain(queries).collect();
        Ok(Snapshot {
            configuration,
            watches,
        })
    }
}

/// Lists each query once per load, so every document and reference reading
/// the same object sees the same version of it.
struct Fetcher<'a> {
    connection: &'a Connection,
    client: Option<Client>,
    lists: BTreeMap<Query, ObjectList>,
}

impl Fetcher<'_> {
    async fn list(&mut self, query: Query) -> Result<&ObjectList, Error> {
        match self.lists.entry(query) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let client = match &self.client {
                    Some(client) => client,
                    None => self.client.insert(Client::try_new(self.connection)?),
                };
                let list = client.list(entry.key()).await?;
                Ok(entry.insert(list))
            }
        }
    }

    async fn object(&mut self, kind: Kind, name: &str) -> Result<&Object, Error> {
        let query = Query {
            kind,
            selector: Selector::Name(name.to_string()),
        };
        self.list(query.clone()).await?;
        let namespace = self.client.as_ref().map_or("", Client::namespace);
        self.lists
            .get(&query)
            .and_then(|list| list.items.first())
            .ok_or_else(|| {
                Error::NotReadable(format!("{kind} {name} not found in namespace {namespace}"))
            })
    }
}

fn merged_table(documents: &[Document]) -> Result<Spanned<DeTable<'_>>, Error> {
    let mut merged: Option<Spanned<DeTable<'_>>> = None;
    for document in documents {
        let table = DeTable::parse(&document.text)
            .map_err(|e| Error::InvalidFormat(format!("{}: {e}", document.label)))?;
        match &mut merged {
            Some(base) => merge::merge(base.get_mut(), table.into_inner()),
            None => merged = Some(table),
        }
    }
    merged.ok_or_else(|| Error::NotReadable("No configuration document was found".to_string()))
}

/// An error on a merged tree can only report the key path, so name the sources.
fn annotate_sources(error: Error, documents: &[Document]) -> Error {
    let Error::InvalidFormat(message) = &error else {
        return error;
    };

    let sources = documents
        .iter()
        .map(|document| document.label.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    Error::InvalidFormat(format!("{}\nmerged from {sources}", message.trim_end()))
}
