//! Checks a whole dataset for values that its save leaves out without an error.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::crate_ids::encode_document;
use aruna_core::metadata::{MetadataError, MetadataValidationViolation};
use craqle::{InvalidKind, InvalidValue, dropped_values};

/// The most names and violations that an answer lists.
const LISTED: usize = 50;

/// Property names of a dataset that no context defines, which are not saved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownProperties {
    /// The first names in alphabetical order.
    pub names: Vec<String>,
    pub total: usize,
}

/// Refuses a dataset with invalid types, language tags or property addresses, and answers its
/// unknown property names. A document that cannot be read is left to the save, which refuses it.
pub fn check_dropped(jsonld: &str) -> Result<Option<UnknownProperties>, MetadataError> {
    let mut document = jsonld.to_string();
    encode_document(&mut document);
    let Ok(dropped) = dropped_values(&document) else {
        return Ok(None);
    };
    if !dropped.invalid.is_empty() {
        let violations = dropped.invalid.iter().take(LISTED).map(violation);
        return Err(MetadataError::Validation(violations.collect()));
    }
    let total = dropped.unknown_properties.len();
    let names = dropped.unknown_properties.into_iter().take(LISTED);
    let names = names.collect();
    Ok((total > 0).then_some(UnknownProperties { names, total }))
}

fn violation(invalid: &InvalidValue) -> MetadataValidationViolation {
    let InvalidValue {
        entity,
        property,
        kind,
        value,
    } = invalid;
    let (code, what) = match kind {
        InvalidKind::Type => ("invalid_type", "type"),
        InvalidKind::Language => ("invalid_language", "language tag"),
        InvalidKind::Property => ("invalid_property", "property address"),
    };
    MetadataValidationViolation {
        code: code.to_string(),
        message: format!("{entity} has the invalid {what} {value:?} at the property {property}"),
        pointer: "/@graph".to_string(),
        entity_id: Some(entity.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn document(context: Value, file: Value) -> String {
        json!({"@context": context, "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"}},
            {"@id": "./", "@type": "Dataset", "name": "Runs", "hasPart": {"@id": "a.txt"}},
            file,
        ]})
        .to_string()
    }

    // A name that no context defines is named once; one that the dataset defines is saved.
    #[test]
    fn unknown_names_listed() {
        let crates = "https://w3id.org/ro/crate/1.2/context";
        let file = json!({"@id": "a.txt", "@type": "File", "name": "a", "sampleBatch": "ab"});
        let unknown = check_dropped(&document(json!(crates), file.clone())).unwrap();
        let names = vec!["sampleBatch".to_string()];
        assert_eq!(unknown, Some(UnknownProperties { names, total: 1 }));
        let own = json!([crates, {"sampleBatch": "https://example.org/sampleBatch"}]);
        assert_eq!(check_dropped(&document(own, file)), Ok(None));
        assert_eq!(check_dropped("no document"), Ok(None));
        let mut many = json!({"@id": "a.txt", "@type": "File"});
        for index in 0..LISTED + 1 {
            many[format!("unknown{index}")] = json!("a");
        }
        let many = check_dropped(&document(json!(crates), many)).unwrap();
        let many = many.unwrap();
        assert_eq!((many.names.len(), many.total), (LISTED, LISTED + 1));
    }

    #[test]
    fn invalid_values_refused() {
        let crates = "https://w3id.org/ro/crate/1.2/context";
        let own = json!([crates, {"size": "https://example.org/a b"}]);
        for (context, file, code, value) in [
            (
                json!(crates),
                json!({"@id": "a.txt", "@type": ["File", "https://example.org/a b"]}),
                "invalid_type",
                "https://example.org/a b",
            ),
            (
                json!(crates),
                json!({"@id": "a.txt", "@type": "File",
                    "name": {"@value": "a", "@language": "not a tag"}}),
                "invalid_language",
                "not a tag",
            ),
            (
                own,
                json!({"@id": "a.txt", "@type": "File", "size": "a"}),
                "invalid_property",
                "https://example.org/a b",
            ),
        ] {
            let refused = check_dropped(&document(context, file));
            let Err(MetadataError::Validation(violations)) = refused else {
                panic!("{code}: {refused:?}");
            };
            assert_eq!(violations.len(), 1, "{violations:?}");
            assert_eq!(violations[0].code, code);
            assert_eq!(violations[0].entity_id.as_deref(), Some("a.txt"));
            assert!(violations[0].message.contains(value), "{violations:?}");
        }
    }
}
