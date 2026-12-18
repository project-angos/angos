use std::borrow::Cow;

use angos_kubernetes_client::Kind;
use toml::Spanned;
use toml::de::{DeTable, DeValue};

use crate::configuration::Error;

/// A value read from a key of a `ConfigMap` or `Secret` rather than written in
/// place: `{ from_secret = "NAME", key = "KEY" }`, or `from_configmap`.
#[derive(Debug)]
pub struct Reference {
    pub kind: Kind,
    pub name: String,
    pub key: String,
}

/// Calls `resolve` on every reference in `table` with its key path, and puts
/// the value it returns, if any, in the reference's place.
pub fn replace_references(
    table: &mut DeTable<'_>,
    resolve: &mut impl FnMut(&str, &Reference) -> Result<Option<String>, Error>,
) -> Result<(), Error> {
    for (key, value) in table.iter_mut() {
        replace_in_value(value, key.get_ref(), resolve)?;
    }
    Ok(())
}

fn replace_in_value(
    value: &mut Spanned<DeValue<'_>>,
    path: &str,
    resolve: &mut impl FnMut(&str, &Reference) -> Result<Option<String>, Error>,
) -> Result<(), Error> {
    match value.get_mut() {
        DeValue::Table(table) => {
            let Some(reference) = parse_reference(table, path)? else {
                for (key, value) in table.iter_mut() {
                    replace_in_value(value, &format!("{path}.{}", key.get_ref()), resolve)?;
                }
                return Ok(());
            };
            if let Some(resolved) = resolve(path, &reference)? {
                *value.get_mut() = DeValue::String(Cow::Owned(resolved));
            }
        }
        DeValue::Array(array) => {
            for (index, item) in array.iter_mut().enumerate() {
                replace_in_value(item, &format!("{path}[{index}]"), resolve)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A table naming `from_secret` or `from_configmap` is a reference, and must
/// hold nothing but the object name and the key.
fn parse_reference(table: &DeTable<'_>, path: &str) -> Result<Option<Reference>, Error> {
    let (kind, field) = if table.get("from_secret").is_some() {
        (Kind::Secret, "from_secret")
    } else if table.get("from_configmap").is_some() {
        (Kind::ConfigMap, "from_configmap")
    } else {
        return Ok(None);
    };
    let string = |field| match table.get(field).map(Spanned::get_ref) {
        Some(DeValue::String(value)) if !value.is_empty() => Some(value.to_string()),
        _ => None,
    };
    match (string(field), string("key")) {
        (Some(name), Some(key)) if table.len() == 2 => Ok(Some(Reference { kind, name, key })),
        _ => Err(Error::InvalidFormat(format!(
            "{path}: a reference holds exactly {field} = \"NAME\" and key = \"KEY\""
        ))),
    }
}

#[cfg(test)]
mod tests {
    use toml::Table;

    use super::*;
    use crate::configuration::deserialize_table;

    #[test]
    fn references_resolve_at_any_depth_including_arrays_of_tables() {
        let document = r#"
            [blob_store.s3]
            secret_key = { from_secret = "s3", key = "secret-key" }

            [[repository.hub.upstream]]
            url = "https://registry-1.docker.io"
            password = { from_configmap = "hub", key = "password" }
        "#;
        let mut table = DeTable::parse(document).unwrap();

        let mut seen = Vec::new();
        replace_references(table.get_mut(), &mut |path, reference| {
            seen.push(path.to_string());
            Ok(Some(format!(
                "{}/{}/{}",
                reference.kind, reference.name, reference.key
            )))
        })
        .unwrap();

        assert_eq!(
            seen,
            [
                "blob_store.s3.secret_key",
                "repository.hub.upstream[0].password"
            ]
        );
        let resolved: Table = deserialize_table(table, Some(document)).unwrap();
        assert_eq!(
            resolved["blob_store"]["s3"]["secret_key"].as_str(),
            Some("secret/s3/secret-key")
        );
        assert_eq!(
            resolved["repository"]["hub"]["upstream"][0]["password"].as_str(),
            Some("configmap/hub/password")
        );
    }

    /// A typo would otherwise reach deserialization as a table where a string
    /// belongs, and fail there with no hint of the reference syntax.
    #[test]
    fn a_reference_with_a_missing_or_extra_field_is_refused() {
        for document in [
            r#"token = { from_secret = "hook" }"#,
            r#"token = { from_secret = "hook", key = "token", from_configmap = "hook" }"#,
            r#"token = { from_secret = "", key = "token" }"#,
        ] {
            let mut table = DeTable::parse(document).unwrap().into_inner();
            let result = replace_references(&mut table, &mut |_, _| Ok(None));
            assert!(
                matches!(&result, Err(Error::InvalidFormat(message)) if message.starts_with("token:")),
                "{document}: {result:?}"
            );
        }
    }
}
