//! Resolves JSON-LD context terms of an RO-Crate so ids, graphs, and file types are found.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use serde_json::{Map, Value};

pub const RDF_TYPE_IRI: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
pub const SCHEMA_MEDIA_IRI: &str = "http://schema.org/MediaObject";
pub const MEDIA_HTTPS_IRI: &str = "https://schema.org/MediaObject";

/// Whether `value` is the full type of a file. Earlier releases stored the name `File` as it is.
pub fn is_file_type(value: &str) -> bool {
    matches!(
        value,
        SCHEMA_MEDIA_IRI | MEDIA_HTTPS_IRI | "http://schema.org/File" | "https://schema.org/File"
    )
}

/// A plain value as text: a string, a number, a `@value` or the first of a list.
pub fn plain_text(value: &Value) -> Option<String> {
    let text = match value {
        Value::String(text) => text.trim().to_string(),
        Value::Number(number) => number.to_string(),
        Value::Array(values) => return values.iter().find_map(plain_text),
        Value::Object(object) => return object.get("@value").and_then(plain_text),
        _ => return None,
    };
    (!text.is_empty()).then_some(text)
}

/// Whether an entity with this `@type` has the schema.org type `name`, in its short or full form.
pub fn has_type(kind: &Value, name: &str) -> bool {
    match kind {
        Value::Array(kinds) => kinds.iter().any(|kind| has_type(kind, name)),
        Value::String(kind) => (kind.strip_prefix("http://schema.org/"))
            .or_else(|| kind.strip_prefix("https://schema.org/"))
            .map_or(kind == name, |short| short == name),
        _ => false,
    }
}

pub struct JsonLdKeywords {
    terms: HashMap<String, Option<String>>,
}

impl JsonLdKeywords {
    pub fn new(document: &Value) -> Self {
        let mut terms = HashMap::new();
        if let Some(context) = document.get("@context") {
            collect_terms(context, &mut terms);
        }
        Self { terms }
    }

    pub fn is_id(&self, key: &str) -> bool {
        key == "@id"
            || self
                .terms
                .get(key)
                .is_some_and(|iri| iri.as_deref() == Some("@id"))
    }

    pub fn is_graph(&self, key: &str) -> bool {
        key == "@graph"
            || self
                .terms
                .get(key)
                .is_some_and(|iri| iri.as_deref() == Some("@graph"))
    }

    pub fn expands_to(&self, key: &str, values: &[&str]) -> bool {
        match self.terms.get(key) {
            Some(Some(iri)) => values.contains(&iri.as_str()),
            Some(None) => false,
            None => values.contains(&key),
        }
    }

    pub fn term_matches(&self, term: &str, values: &[&str]) -> bool {
        match self.terms.get(term) {
            Some(Some(iri)) => values.contains(&iri.as_str()),
            Some(None) => false,
            None => true,
        }
    }

    pub fn object_id<'a>(&self, object: &'a Map<String, Value>) -> Option<(&'a str, &'a str)> {
        object.iter().find_map(|(key, value)| {
            self.is_id(key)
                .then(|| value.as_str().map(|value| (key.as_str(), value)))
                .flatten()
        })
    }

    pub fn graph_mut<'a>(&self, document: &'a mut Value) -> Option<&'a mut Vec<Value>> {
        document
            .as_object_mut()?
            .iter_mut()
            .find_map(|(key, value)| self.is_graph(key).then(|| value.as_array_mut()).flatten())
    }

    pub fn graph<'a>(&self, document: &'a Value) -> Option<&'a Vec<Value>> {
        document
            .as_object()?
            .iter()
            .find_map(|(key, value)| self.is_graph(key).then(|| value.as_array()).flatten())
    }
}

fn collect_terms(context: &Value, terms: &mut HashMap<String, Option<String>>) {
    match context {
        Value::Array(values) => {
            for value in values {
                collect_terms(value, terms);
            }
        }
        Value::Object(values) => {
            for (term, definition) in values {
                let iri = match definition {
                    Value::String(iri) => Some(iri.as_str()),
                    Value::Object(definition) => definition.get("@id").and_then(Value::as_str),
                    _ => None,
                };
                terms.insert(term.clone(), iri.map(str::to_string));
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn recognizes_file_iris() {
        assert!(is_file_type(SCHEMA_MEDIA_IRI));
        assert!(is_file_type(MEDIA_HTTPS_IRI));
        assert!(is_file_type("http://schema.org/File"));
        assert!(!is_file_type("https://schema.org/Dataset"));
    }
}
