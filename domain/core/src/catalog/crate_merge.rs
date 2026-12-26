//! Merges the RO-Crate changes of a plain RO-Crate commit into the live metadata graph.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::repo_layout::{CRATE_FILE, data_path, root_id};
use crate::structs::storage::data::identity::{
    CONTENT_URL, LOCAL_PATH, LOCAL_PATH_IRI, ObjectLocation, text_values,
};
use crate::structs::storage::dataset_location::DatasetLocation;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MergeError {
    #[error("the metadata graph is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("RO-Crate root Dataset is required")]
    MissingRoot,
}

type Properties = BTreeMap<String, Vec<Value>>;

fn listed(value: &Value) -> Vec<Value> {
    match value {
        Value::Null => Vec::new(),
        Value::Array(values) => values.clone(),
        value => vec![value.clone()],
    }
}

fn properties(entity: Option<&Map<String, Value>>) -> Properties {
    entity
        .into_iter()
        .flatten()
        .filter(|(key, _)| *key != "@id")
        .map(|(key, value)| (key.clone(), listed(value)))
        .collect()
}

/// Whether two entities hold the same values; the order within a property does not count.
fn same_values(before: Option<&Map<String, Value>>, after: Option<&Map<String, Value>>) -> bool {
    let (before, after) = (properties(before), properties(after));
    let within = |left: &Properties, right: &Properties| {
        left.iter().all(|(name, values)| {
            let others = right.get(name).map_or(&[][..], Vec::as_slice);
            values.iter().all(|value| others.contains(value))
        })
    };
    before == after || (within(&before, &after) && within(&after, &before))
}

fn entities(document: Option<&Value>) -> BTreeMap<String, &Map<String, Value>> {
    let graph = document.and_then(|document| document["@graph"].as_array());
    graph
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .filter_map(|entity| Some((entity.get("@id")?.as_str()?.to_owned(), entity)))
        .collect()
}

/// The live ids in `gone`, by their id in `old`, that the graph changed since `old`: it holds a
/// value of them, or a reference to them, that `old` did not have.
fn edited_since(
    nodes: &[Map<String, Value>],
    old: &BTreeMap<String, &Map<String, Value>>,
    gone: &BTreeMap<&str, String>,
    local: impl Fn(&Value) -> Value,
) -> BTreeSet<String> {
    let id_of = |value: &Value| value["@id"].as_str().map(str::to_owned);
    let bare = |id: &str| id.strip_prefix("./").unwrap_or(id).to_owned();
    let names: BTreeMap<String, &String> = gone.iter().map(|(id, into)| (bare(id), into)).collect();
    let mut known = BTreeSet::new();
    for (from, entity) in old {
        for (name, values) in properties(Some(entity)) {
            let named = values.iter().filter_map(|value| value["@id"].as_str());
            for into in named.filter_map(|id| names.get(&bare(id))) {
                let from = id_of(&local(&serde_json::json!({"@id": from})));
                known.insert((from, name.clone(), (*into).clone()));
            }
        }
    }
    let live: BTreeSet<&String> = gone.values().collect();
    let mut edited = BTreeSet::new();
    for node in nodes {
        let from = node.get("@id").and_then(Value::as_str);
        for (name, values) in properties(Some(node)) {
            for into in values.iter().filter_map(id_of) {
                let reference = (from.map(str::to_owned), name.clone(), into);
                if live.contains(&reference.2) && !known.contains(&reference) {
                    edited.insert(reference.2);
                }
            }
        }
        // The names that only the live graph has, since a commit leaves them out.
        let stored = [CONTENT_URL, LOCAL_PATH, LOCAL_PATH_IRI];
        for (id, into) in gone.iter().filter(|(_, into)| from == Some(into.as_str())) {
            let was = properties(old.get(*id).copied());
            let changed = properties(Some(node)).iter().any(|(name, values)| {
                let was: Vec<Value> = was.get(name).into_iter().flatten().map(&local).collect();
                !stored.contains(&name.as_str()) && values.iter().any(|value| !was.contains(value))
            });
            if changed {
                edited.insert(into.clone());
            }
        }
    }
    edited
}

/// Applies `base` to `new` changes onto `graph`, matching ids, `./`, or stored paths in `location`.
/// Without `base`, new values replace the graph's; what the graph changed since `base` stays.
/// Returns merged JSON-LD, or `None` if unchanged.
pub fn merge(
    graph: &str,
    base: Option<&Value>,
    new: &Value,
    location: Option<&DatasetLocation>,
) -> Result<Option<String>, MergeError> {
    let mut document: Value = serde_json::from_str(graph)?;
    let before = document.clone();
    let root = root_id(&document).ok_or(MergeError::MissingRoot)?;
    let (old, changed) = (entities(base), entities(Some(new)));
    let roots: BTreeSet<String> = base.into_iter().chain([new]).filter_map(root_id).collect();
    let mut nodes: Vec<Map<String, Value>> = match document["@graph"].take() {
        Value::Array(nodes) => nodes.into_iter().filter_map(|node| match node {
            Value::Object(node) => Some(node),
            _ => None,
        }),
        _ => return Err(MergeError::MissingRoot),
    }
    .collect();
    let position = |nodes: &[Map<String, Value>], id: &str| {
        nodes
            .iter()
            .position(|node| node.get("@id").and_then(Value::as_str) == Some(id))
    };
    if position(&nodes, &root).is_none() {
        return Err(MergeError::MissingRoot);
    }
    let stored = |nodes: &[Map<String, Value>], id: &str| -> Option<String> {
        let path = data_path(id)?;
        let url = location.map(|location| {
            let key = location.key(&path);
            ObjectLocation {
                bucket: location.bucket.clone(),
                key,
            }
            .to_url()
        });
        let names = |node: &Map<String, Value>| {
            [LOCAL_PATH, LOCAL_PATH_IRI]
                .iter()
                .any(|key| text_values(node.get(*key)).contains(&path))
                || url
                    .as_ref()
                    .is_some_and(|url| text_values(node.get(CONTENT_URL)).contains(url))
        };
        let node = nodes.iter().find(|node| names(node))?;
        node.get("@id")?.as_str().map(str::to_owned)
    };
    let target = |nodes: &[Map<String, Value>], id: &str| -> String {
        if roots.contains(id) {
            return root.clone();
        }
        let dotted = format!("./{id}");
        let bare = id.strip_prefix("./").unwrap_or(id);
        [id, dotted.as_str(), bare]
            .into_iter()
            .find(|candidate| position(nodes, candidate).is_some())
            .map(str::to_owned)
            .or_else(|| stored(nodes, id))
            .unwrap_or_else(|| id.to_owned())
    };
    let local = |nodes: &[Map<String, Value>], value: &Value| match value["@id"].as_str() {
        Some(reference) if value.is_object() => {
            let mut value = value.clone();
            value["@id"] = Value::String(target(nodes, reference));
            value
        }
        _ => value.clone(),
    };
    let gone: BTreeMap<&str, String> = (old.keys())
        .filter(|id| !changed.contains_key(*id))
        .map(|id| (id.as_str(), target(&nodes, id)))
        .collect();
    let stays = edited_since(&nodes, &old, &gone, |value| local(&nodes, value));
    let ids: BTreeSet<&String> = old.keys().chain(changed.keys()).collect();
    let mut removed = BTreeSet::new();
    for id in ids {
        let (before_entity, after_entity) = (old.get(id).copied(), changed.get(id).copied());
        let both = before_entity.is_some() && after_entity.is_some();
        if id == CRATE_FILE || (both && same_values(before_entity, after_entity)) {
            continue;
        }
        let into = target(&nodes, id);
        let Some(after_entity) = after_entity else {
            if into != root
                && !stays.contains(&into)
                && let Some(index) = position(&nodes, &into)
            {
                nodes.remove(index);
                removed.insert(into);
            }
            continue;
        };
        // An entity that the graph lost meanwhile comes back whole, not only its changed values.
        let (index, before_entity) = match position(&nodes, &into) {
            Some(index) => (index, before_entity),
            None => {
                nodes.push(Map::from_iter([("@id".to_owned(), Value::String(into))]));
                (nodes.len() - 1, None)
            }
        };
        let local = |value: &Value| local(&nodes, value);
        let (was, now) = (properties(before_entity), properties(Some(after_entity)));
        let names: BTreeSet<&String> = was.keys().chain(now.keys()).collect();
        let mut updates = Vec::new();
        for name in names {
            let current = listed(nodes[index].get(name).unwrap_or(&Value::Null));
            let previous: Vec<Value> = if base.is_none() && now.contains_key(name) {
                current.clone()
            } else {
                was.get(name).into_iter().flatten().map(local).collect()
            };
            let values: Vec<Value> = now.get(name).into_iter().flatten().map(local).collect();
            let same = previous.len() == values.len()
                && values.iter().all(|value| previous.contains(value))
                && previous.iter().all(|value| values.contains(value));
            if same {
                continue;
            }
            let named = |value: &Value| value["@id"].as_str().is_some_and(|id| stays.contains(id));
            let mut kept: Vec<Value> = (current.iter())
                .filter(|value| !previous.contains(value) || named(value))
                .cloned()
                .collect();
            // A value that the graph removed since the base does not come back.
            let values = values.into_iter();
            for value in values.filter(|v| current.contains(v) || !previous.contains(v)) {
                if !kept.contains(&value) {
                    kept.push(value);
                }
            }
            updates.push((name.clone(), kept));
        }
        let node = &mut nodes[index];
        for (name, mut kept) in updates {
            let array = node.get(&name).is_some_and(Value::is_array);
            match kept.len() {
                0 => node.remove(&name),
                1 if !array => node.insert(name, kept.remove(0)),
                _ => node.insert(name, Value::Array(kept)),
            };
        }
    }
    let dangling = |item: &Value| {
        item["@id"]
            .as_str()
            .is_some_and(|reference| removed.contains(reference))
    };
    for node in &mut nodes {
        let names: Vec<String> = node
            .iter()
            .filter(|(name, value)| *name != "@id" && listed(value).iter().any(dangling))
            .map(|(name, _)| name.clone())
            .collect();
        for name in names {
            let array = node.get(&name).is_some_and(Value::is_array);
            let values = listed(node.get(&name).unwrap_or(&Value::Null));
            let mut kept: Vec<Value> = values.into_iter().filter(|item| !dangling(item)).collect();
            match kept.len() {
                0 => node.remove(&name),
                1 if !array => node.insert(name, kept.remove(0)),
                _ => node.insert(name, Value::Array(kept)),
            };
        }
    }
    document["@graph"] = Value::Array(nodes.into_iter().map(Value::Object).collect());
    Ok((document != before).then(|| document.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn crate_with(parts: Value, extra: Vec<Value>) -> Value {
        let mut graph = vec![
            json!({"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                "about": {"@id": "./"}}),
            json!({"@id": "./", "@type": "Dataset", "name": "Plain", "hasPart": parts}),
        ];
        graph.extend(extra);
        json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": graph})
    }

    fn entity<'a>(document: &'a Value, id: &str) -> Option<&'a Value> {
        document["@graph"]
            .as_array()?
            .iter()
            .find(|entity| entity["@id"] == id)
    }

    #[test]
    fn adds_new_file() {
        let live = crate_with(json!([]), Vec::new());
        let base = crate_with(json!([]), Vec::new());
        let file = json!({"@id": "data/a.csv", "@type": "File", "name": "a.csv"});
        let new = crate_with(json!([{"@id": "data/a.csv"}]), vec![file.clone()]);
        let merged = merge(&live.to_string(), Some(&base), &new, None).unwrap();
        let merged: Value = serde_json::from_str(&merged.expect("graph changes")).unwrap();
        assert_eq!(entity(&merged, "data/a.csv"), Some(&file));
        assert_eq!(
            entity(&merged, "./").unwrap()["hasPart"],
            json!([{"@id": "data/a.csv"}])
        );
    }

    #[test]
    fn keeps_concurrent_edits() {
        let live = crate_with(json!([]), Vec::new());
        let mut live = live;
        live["@graph"][1]["description"] = json!("Edited through the API");
        let base = crate_with(json!([]), Vec::new());
        let mut new = base.clone();
        new["@graph"][1]["name"] = json!("Renamed");
        let merged = merge(&live.to_string(), Some(&base), &new, None)
            .unwrap()
            .unwrap();
        let merged: Value = serde_json::from_str(&merged).unwrap();
        let root = entity(&merged, "./").unwrap();
        assert_eq!(root["name"], "Renamed");
        assert_eq!(root["description"], "Edited through the API");
        let again = merge(&merged.to_string(), Some(&base), &new, None).unwrap();
        assert_eq!(again, None);
    }

    #[test]
    fn removes_dropped_entities() {
        let file = json!({"@id": "./data/a.csv", "@type": "File"});
        let live = crate_with(json!([{"@id": "./data/a.csv"}]), vec![file]);
        let file = json!({"@id": "data/a.csv", "@type": "File"});
        let base = crate_with(json!([{"@id": "data/a.csv"}]), vec![file]);
        let new = crate_with(json!([]), Vec::new());
        let merged = merge(&live.to_string(), Some(&base), &new, None)
            .unwrap()
            .unwrap();
        let merged: Value = serde_json::from_str(&merged).unwrap();
        assert_eq!(entity(&merged, "./data/a.csv"), None);
        assert_eq!(entity(&merged, "./").unwrap().get("hasPart"), None);
    }

    #[test]
    fn edited_entity_stays() {
        // Removed by the commit: one file got a description meanwhile, one a reference, one
        // nothing. Only the last goes, and the others keep their place in the root.
        let part = |name: &str| json!({"@id": name});
        let file = |name: &str| json!({"@id": name, "@type": "File"});
        let names = ["a.csv", "b.csv", "c.csv"];
        let parts = json!([part("a.csv"), part("b.csv"), part("c.csv")]);
        let base = crate_with(parts, names.map(file).to_vec());
        let mut live = base.clone();
        live["@graph"][2]["description"] = json!("Edited in the portal");
        live["@graph"][1]["mainEntity"] = part("b.csv");
        let new = crate_with(json!([]), Vec::new());
        let merged = merge(&live.to_string(), Some(&base), &new, None).unwrap();
        let merged: Value = serde_json::from_str(&merged.unwrap()).unwrap();
        assert_eq!(entity(&merged, "a.csv"), Some(&live["@graph"][2]));
        assert_eq!(entity(&merged, "b.csv"), Some(&file("b.csv")));
        assert_eq!(entity(&merged, "c.csv"), None);
        let root = entity(&merged, "./").unwrap();
        assert_eq!(root["hasPart"], json!([part("a.csv"), part("b.csv")]));
        assert_eq!(root["mainEntity"], part("b.csv"));
    }

    #[test]
    fn removed_values_gone() {
        // The portal removed a keyword and a person; the commit adds a keyword and edits the
        // person. The keyword does not come back, the edited person does, with all values.
        let person = json!({"@id": "#ada", "@type": "Person", "name": "Ada"});
        let mut base = crate_with(json!([]), vec![person]);
        base["@graph"][1]["keywords"] = json!(["a", "b"]);
        let mut live = crate_with(json!([]), Vec::new());
        live["@graph"][1]["keywords"] = json!(["b"]);
        let mut new = base.clone();
        new["@graph"][1]["keywords"] = json!(["a", "b", "c"]);
        new["@graph"][2]["email"] = json!("ada@example.org");
        let merged = merge(&live.to_string(), Some(&base), &new, None).unwrap();
        let merged: Value = serde_json::from_str(&merged.unwrap()).unwrap();
        let root = entity(&merged, "./").unwrap();
        assert_eq!(root["keywords"], json!(["b", "c"]));
        assert_eq!(entity(&merged, "#ada"), Some(&new["@graph"][2]));
    }

    #[test]
    fn sorting_restores_nothing() {
        // The portal removed a person whose emails the commit only sorts.
        let person = |emails: Value| json!({"@id": "#ada", "@type": "Person", "email": emails});
        let base = crate_with(json!([]), vec![person(json!(["b", "a"]))]);
        let new = crate_with(json!([]), vec![person(json!(["a", "b"]))]);
        let live = crate_with(json!([]), Vec::new());
        let merged = merge(&live.to_string(), Some(&base), &new, None).unwrap();
        assert_eq!(merged, None);
    }

    #[test]
    fn both_spellings_match() {
        // Storage gives the file and the mention of it one spelling, the commit had two.
        let file = |id: &str| json!({"@id": id, "@type": "File"});
        let live = crate_with(json!([{"@id": "./data/a.csv"}]), vec![file("./data/a.csv")]);
        let base = crate_with(json!([{"@id": "./data/a.csv"}]), vec![file("data/a.csv")]);
        let new = crate_with(json!([]), Vec::new());
        let merged = merge(&live.to_string(), Some(&base), &new, None).unwrap();
        let merged: Value = serde_json::from_str(&merged.unwrap()).unwrap();
        assert_eq!(entity(&merged, "./data/a.csv"), None);
    }

    #[test]
    fn matches_stored_entities() {
        let id = crate::structs::storage::data::identity::content_id([1; 32]);
        let file = json!({"@id": id, "@type": "File", "name": "a.csv",
            "contentUrl": "s3://lab/doc/data/a.csv", "localPath": "data/a.csv"});
        let live = crate_with(json!([{"@id": id}]), vec![file]);
        let file = json!({"@id": "data/a.csv", "@type": "File", "name": "a.csv"});
        let base = crate_with(json!([{"@id": "data/a.csv"}]), vec![file]);
        // An unchanged push changes nothing.
        assert_eq!(
            merge(&live.to_string(), Some(&base), &base, None).unwrap(),
            None
        );
        let mut renamed = base.clone();
        renamed["@graph"][2]["name"] = json!("b.csv");
        let merged = merge(&live.to_string(), Some(&base), &renamed, None).unwrap();
        let merged: Value = serde_json::from_str(&merged.unwrap()).unwrap();
        assert_eq!(entity(&merged, &id).unwrap()["name"], "b.csv");
        assert_eq!(entity(&merged, "data/a.csv"), None);
        // Without `localPath`, the key under the dataset location still matches.
        let mut live = live;
        live["@graph"][2]
            .as_object_mut()
            .unwrap()
            .remove("localPath");
        let location = DatasetLocation::new("lab", "doc").unwrap();
        let removed = crate_with(json!([]), Vec::new());
        let merged = merge(&live.to_string(), Some(&base), &removed, Some(&location));
        let merged: Value = serde_json::from_str(&merged.unwrap().unwrap()).unwrap();
        assert_eq!(entity(&merged, &id), None);
        assert_eq!(entity(&merged, "./").unwrap().get("hasPart"), None);
    }

    #[test]
    fn requires_graph_root() {
        let new = crate_with(json!([]), Vec::new());
        let graph = json!({"@graph": []}).to_string();
        assert!(matches!(
            merge(&graph, None, &new, None),
            Err(MergeError::MissingRoot)
        ));
    }
}
