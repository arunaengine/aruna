//! Reads and changes the dataset entity of an RO-Crate as plugins see it: plain fields, JSON
//! merge patches, file entities and the crate a plugin create stores.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rocrate_jsonld::plain_text;
use aruna_ops_data::metadata::public_preview::is_file;
use aruna_plugin_contract::calls::{ErrorKind, HostError, merge_into};
use serde_json::Value;
use ulid::Ulid;

use super::unavailable;

/// The type a JSON literal comes back with from the stored graph.
const JSON_LITERAL: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON";

/// The dataset entity of a crate, the one its metadata descriptor is about.
fn dataset_mut(crate_json: &mut Value) -> Result<&mut Value, HostError> {
    let graph = (crate_json.get_mut("@graph").and_then(Value::as_array_mut))
        .ok_or_else(|| unavailable("the stored crate has no graph"))?;
    let id_of = |entity: &Value| {
        entity
            .get("@id")
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let root = (graph.iter())
        .find(|entity| id_of(entity).as_deref() == Some("ro-crate-metadata.json"))
        .and_then(|descriptor| {
            descriptor
                .get("about")?
                .get("@id")?
                .as_str()
                .map(str::to_string)
        })
        .unwrap_or_else(|| "./".to_string());
    (graph.iter_mut())
        .find(|entity| id_of(entity).as_deref() == Some(root.as_str()))
        .ok_or_else(|| HostError::new(ErrorKind::Invalid, "the crate has no dataset entity"))
}

/// The fields of a crate's dataset entity, as a plugin reads and patches them.
pub(crate) fn dataset_of(jsonld: &str) -> Result<String, HostError> {
    let mut crate_json: Value =
        serde_json::from_str(jsonld).map_err(|_| unavailable("the stored crate is not JSON"))?;
    let dataset = dataset_mut(&mut crate_json)?;
    plain_objects(dataset);
    plain_names(dataset);
    Ok(dataset.to_string())
}

/// The change a patch makes to a crate's dataset entity: its id, types and name, and each
/// patched field with its value after a JSON merge patch, `null` removing one. Other fields and
/// other entities are not part of it, so they stay as they are.
pub fn dataset_change(jsonld: &str, patch: &str) -> Result<String, HostError> {
    let invalid = |message: &str| HostError::new(ErrorKind::Invalid, message);
    let patch: Value = serde_json::from_str(patch).map_err(|_| invalid("the patch is not JSON"))?;
    let Value::Object(changes) = patch else {
        return Err(invalid("the patch is not a JSON object"));
    };
    if changes.contains_key("@id") {
        return Err(invalid("a patch cannot change the dataset's @id"));
    }
    let mut crate_json: Value =
        serde_json::from_str(jsonld).map_err(|_| unavailable("the stored crate is not JSON"))?;
    let dataset = dataset_mut(&mut crate_json)?;
    plain_objects(dataset);
    plain_names(dataset);
    let mut merged = dataset.clone();
    let fields: Vec<String> = changes.keys().cloned().collect();
    merge_into(&mut merged, Value::Object(changes));
    let mut change = serde_json::Map::new();
    for field in ["@id", "@type", "name"]
        .map(str::to_string)
        .into_iter()
        .chain(fields)
    {
        let value = merged.get(&field).cloned().unwrap_or(Value::Null);
        change.insert(field, value);
    }
    let mut change = Value::Object(change);
    literal_objects(&mut change);
    Ok(change.to_string())
}

/// The `File` entities of an exported page, each as the plain JSON object a plugin writes.
pub(crate) fn file_entities(jsonld: &str) -> Result<Vec<String>, HostError> {
    let page: Value =
        serde_json::from_str(jsonld).map_err(|_| unavailable("the stored page is not JSON"))?;
    let graph = (page.get("@graph").and_then(Value::as_array))
        .ok_or_else(|| unavailable("the stored page has no graph"))?;
    let file = |entity: &&Value| entity.get("@type").is_some_and(is_file);
    let files = graph.iter().filter(file).cloned().map(|mut entity| {
        plain_objects(&mut entity);
        entity.to_string()
    });
    Ok(files.collect())
}

/// A file entity as a change stores it: one object with an `@id` that is neither the root nor
/// the descriptor, typed `File`, naming other entities by `@id` alone.
pub fn file_entity(file: &str) -> Result<String, HostError> {
    let invalid = |message: &str| HostError::new(ErrorKind::Invalid, message);
    let file: Value = serde_json::from_str(file).map_err(|_| invalid("the file is not JSON"))?;
    let Value::Object(fields) = &file else {
        return Err(invalid("the file is not a JSON object"));
    };
    let id = fields
        .get("@id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if matches!(id, "" | "./" | "ro-crate-metadata.json") {
        return Err(invalid("the file needs its own @id"));
    }
    let typed = fields.get("@type").is_some_and(is_file);
    if !typed || fields.contains_key("@graph") || nested_entity(fields) {
        return Err(invalid("the file is one File entity naming others by @id"));
    }
    let mut file = file;
    literal_objects(&mut file);
    Ok(file.to_string())
}

/// Whether a field holds an entity of its own rather than a reference by `@id` alone.
fn nested_entity(fields: &serde_json::Map<String, Value>) -> bool {
    let entity = |value: &Value| {
        (value.as_object()).is_some_and(|object| {
            let reference = object.len() == 1 && object.contains_key("@id");
            object.keys().any(|key| key.starts_with('@')) && !reference
        })
    };
    fields.values().any(|value| match value {
        Value::Array(entries) => entries.iter().any(entity),
        value => entity(value),
    })
}

/// The crate a plugin create stores: the metadata descriptor and the dataset entity as its root.
/// Plain object values become JSON literals as in a patch; nested entities are refused.
pub fn dataset_crate(dataset: &str) -> Result<String, HostError> {
    let invalid = |message: &str| HostError::new(ErrorKind::Invalid, message);
    let dataset: Value =
        serde_json::from_str(dataset).map_err(|_| invalid("the dataset is not JSON"))?;
    let Value::Object(mut fields) = dataset else {
        return Err(invalid("the dataset is not a JSON object"));
    };
    if fields.get("@id").is_some_and(|id| id != "./") || fields.contains_key("@graph") {
        return Err(invalid("the dataset is one root entity without @graph"));
    }
    let kinds = fields
        .get("@type")
        .cloned()
        .unwrap_or(Value::from("Dataset"));
    let dataset_kind = match &kinds {
        Value::String(kind) => kind == "Dataset",
        Value::Array(kinds) => kinds.iter().any(|kind| kind == "Dataset"),
        _ => false,
    };
    if !dataset_kind {
        return Err(invalid("the dataset's @type is not Dataset"));
    }
    if nested_entity(&fields) {
        return Err(invalid("the dataset names other entities only by @id"));
    }
    fields.insert("@id".to_string(), Value::from("./"));
    fields.insert("@type".to_string(), kinds);
    let mut dataset = Value::Object(fields);
    literal_objects(&mut dataset);
    let descriptor = serde_json::json!({
        "@id": "ro-crate-metadata.json",
        "@type": "CreativeWork",
        "about": {"@id": "./"},
        "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
    });
    let graph = serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [descriptor, dataset],
    });
    let graph = graph.to_string();
    craqle::validate_rocrate_jsonld(&graph).map_err(|error| invalid(&error.to_string()))?;
    Ok(graph)
}

/// Gives a plugin the first name and description as a text, without their languages.
fn plain_names(dataset: &mut Value) {
    for field in ["name", "description"] {
        if let Some(value) = dataset.get_mut(field)
            && let Some(text) = plain_text(value)
        {
            *value = Value::String(text);
        }
    }
}

/// Turns the dataset's JSON literals back into the objects a plugin wrote.
fn plain_objects(dataset: &mut Value) {
    let Value::Object(fields) = dataset else {
        return;
    };
    let unwrap = |value: &mut Value| {
        let literal = (value.get("@type").and_then(Value::as_str))
            .is_some_and(|kind| kind == "@json" || kind == JSON_LITERAL);
        let inner = value.get("@value").cloned();
        if let (true, Some(inner)) = (literal, inner) {
            *value = match inner {
                Value::String(text) => serde_json::from_str(&text).unwrap_or(Value::String(text)),
                other => other,
            };
        }
    };
    for value in fields.values_mut() {
        match value {
            Value::Array(entries) => entries.iter_mut().for_each(unwrap),
            entry => unwrap(entry),
        }
    }
}

/// Stores each plain object value of the change, one without JSON-LD keywords, as a JSON
/// literal, so it stays one value instead of becoming an untyped node.
fn literal_objects(change: &mut Value) {
    let Value::Object(fields) = change else {
        return;
    };
    let plain = |value: &Value| {
        (value.as_object()).is_some_and(|object| !object.keys().any(|key| key.starts_with('@')))
    };
    let literal =
        |value: &Value| serde_json::json!({ "@type": JSON_LITERAL, "@value": value.to_string() });
    for value in fields.values_mut() {
        match value {
            Value::Array(entries) => {
                for entry in entries.iter_mut().filter(|entry| plain(entry)) {
                    *entry = literal(entry);
                }
            }
            entry if plain(entry) => *entry = literal(entry),
            _ => {}
        }
    }
}

/// Refuses a `contentUrl` that names nothing readers can resolve, such as a short bucket path:
/// it must be an absolute IRI such as an `s3://` address, an object path below the realm, or a
/// reference inside the crate.
pub fn content_urls(file: &Value) -> Result<(), HostError> {
    let urls = match file.get("contentUrl") {
        Some(Value::Array(urls)) => urls.iter().collect(),
        Some(url) => vec![url],
        None => Vec::new(),
    };
    for url in urls {
        let text = (url.get("@id").unwrap_or(url).as_str()).unwrap_or_default();
        let scheme = text
            .split_once(':')
            .is_some_and(|(scheme, _)| !scheme.is_empty() && !scheme.contains('/'));
        if !(scheme || text.starts_with('/') || text.starts_with("./")) {
            let message = format!(
                "the contentUrl `{text}` names no object; use the object's s3:// address or path"
            );
            return Err(HostError::new(ErrorKind::Invalid, message));
        }
    }
    Ok(())
}

/// The establishing revision a write expects, against the one the document is at.
pub fn same_revision(exported: Ulid, expected: Ulid) -> Result<(), HostError> {
    match exported.cmp(&expected) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Less => Err(unavailable(format!(
            "the copy read is at {exported}, before the expected {expected}; try again"
        ))),
        std::cmp::Ordering::Greater => Err(HostError::new(
            ErrorKind::Conflict,
            format!("the document is at {exported}, not at the expected {expected}"),
        )),
    }
}

/// The document id a plugin gave as its resource.
pub(crate) fn parse_document(resource: &str) -> Result<Ulid, HostError> {
    Ulid::from_string(resource).map_err(|_| {
        HostError::new(
            ErrorKind::Invalid,
            format!("{resource} is not a document id"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A plugin gets one plain name, and each patch sends it along.
    #[test]
    fn reads_plain_names() {
        let stored = json!({
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": [
                        {"@value": "Bodenproben", "@language": "de"},
                        {"@value": "Soil samples", "@language": "en"}
                    ],
                    "description": {"@value": "Proben", "@language": "de"}
                },
                {"@id": "a.csv", "@type": "https://schema.org/MediaObject", "name": "a.csv"},
                {"@id": "b.csv", "@type": "http://schema.org/File", "name": "b.csv"}
            ]
        })
        .to_string();
        let read: Value = serde_json::from_str(&dataset_of(&stored).unwrap()).unwrap();
        assert_eq!(read["name"], "Bodenproben");
        assert_eq!(read["description"], "Proben");
        let change = dataset_change(&stored, r#"{"keywords": ["soil"]}"#).unwrap();
        let change: Value = serde_json::from_str(&change).unwrap();
        assert_eq!(change["name"], "Bodenproben");
        assert!(change.get("description").is_none());
        let files = file_entities(&stored).unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().all(|file| file_entity(file).is_ok()));
    }

    #[test]
    fn unwraps_object_lists() {
        let base = json!({
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                {"@id": "./", "@type": "Dataset", "name": "Example"}
            ]
        });
        let patch = json!({
            "items": [{"a": 1}, {"b": 2}],
            "meta": {"k": "v"}
        });
        let stored: Value =
            serde_json::from_str(&dataset_change(&base.to_string(), &patch.to_string()).unwrap())
                .unwrap();
        let exported = json!({
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                stored
            ]
        });
        let read: Value =
            serde_json::from_str(&dataset_of(&exported.to_string()).unwrap()).unwrap();
        assert_eq!(read["items"], json!([{"a": 1}, {"b": 2}]));
        assert_eq!(read["meta"], json!({"k": "v"}));

        let mixed = json!({
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                {
                    "@id": "./",
                    "items": [
                        {"@type": JSON_LITERAL, "@value": "{\"a\":1}"},
                        {"@type": "@json", "@value": "{\"b\":2}"},
                        {"@id": "#other"},
                        {"@type": "http://www.w3.org/2001/XMLSchema#date", "@value": "2026-01-01"}
                    ]
                }
            ]
        });
        let read: Value = serde_json::from_str(&dataset_of(&mixed.to_string()).unwrap()).unwrap();
        assert_eq!(
            read["items"],
            json!([
                {"a": 1},
                {"b": 2},
                {"@id": "#other"},
                {"@type": "http://www.w3.org/2001/XMLSchema#date", "@value": "2026-01-01"}
            ])
        );
    }
}
