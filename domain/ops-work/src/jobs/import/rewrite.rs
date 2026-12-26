//! Validates a RO-Crate document and rewrites its file identifiers to the stored objects.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use aruna_core::crate_ids::encode_document;
use aruna_core::metadata::MetadataValidationViolation;
use aruna_core::rocrate_jsonld::{JsonLdKeywords, RDF_TYPE_IRI, is_file_type};
use aruna_core::structs::storage::data::identity::{
    DataIdentity, LOCAL_PATH_IRI, ensure_local_term,
};
use craqle::{RoCrateError, UpdateError};
use oxrdf::{NamedOrBlankNode, Term};
use oxttl::NQuadsParser;
use serde_json::{Map, Value};
use thiserror::Error;
use url::Url;

const JSONLD_BASE_IRI: &str = "https://craqle.invalid/";
const SCHEMA_CONTENT_IRI: &str = "http://schema.org/contentUrl";
/// The property that gives the content of a file in the document itself.
pub(crate) const SCHEMA_TEXT_IRIS: [&str; 2] =
    ["http://schema.org/text", "https://schema.org/text"];

#[derive(Debug, Error)]
pub enum CrateValidationError {
    #[error("RO-Crate validation failed")]
    Violations(Vec<MetadataValidationViolation>),
    #[error("RO-Crate validation failed: {0}")]
    Invalid(String),
}

#[derive(Clone, Debug)]
pub struct ValidatedDocument {
    pub value: Value,
    pub file_ids: Vec<String>,
    /// The files whose content is given as `text` in the document.
    pub inline_ids: HashSet<String>,
}

#[derive(Clone, Debug)]
pub struct RewriteTarget {
    /// The normalized `@id`, usually the content address.
    pub id: String,
    /// The `s3://` URL of the stored object.
    pub content_url: String,
    pub local_path: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RewriteOutcome {
    pub jsonld: String,
    pub warnings: Vec<String>,
}

/// Validates a crate and returns it with every identifier IRI-encoded.
/// Normalization edits the document itself, because the JSON-LD parser would
/// otherwise drop an identifier only a normalized copy makes valid.
pub fn validate_document(jsonld: &str) -> Result<ValidatedDocument, CrateValidationError> {
    let mut normalized = jsonld.to_string();
    encode_document(&mut normalized);
    let value: Value = serde_json::from_str(&normalized)
        .map_err(|error| CrateValidationError::Invalid(error.to_string()))?;
    let keywords = JsonLdKeywords::new(&value);
    let canonical = craqle::validate_rocrate_jsonld(&normalized).map_err(map_validation_error)?;
    let (file_subjects, texts) = file_subjects(&canonical.nquads)?;
    let mut file_ids = Vec::new();
    collect_file_ids(&value, &file_subjects, &keywords, &mut file_ids)?;
    let mut inline_ids = HashSet::new();
    for id in &file_ids {
        if texts.contains(&expanded_id(id)?) {
            inline_ids.insert(id.clone());
        }
    }
    Ok(ValidatedDocument {
        value,
        file_ids,
        inline_ids,
    })
}

pub fn rewrite_document(
    mut value: Value,
    targets: &HashMap<String, RewriteTarget>,
) -> Result<RewriteOutcome, CrateValidationError> {
    let keywords = JsonLdKeywords::new(&value);
    let targets = expanded_targets(targets)?;
    let compact_content = keywords.term_matches(
        "contentUrl",
        &[
            SCHEMA_CONTENT_IRI,
            "https://schema.org/contentUrl",
            "schema:contentUrl",
        ],
    );
    let compact_path = keywords.term_matches("localPath", &[LOCAL_PATH_IRI]);
    let mut warnings = HashSet::new();
    rewrite_value(
        &mut value,
        &targets,
        &keywords,
        compact_content,
        compact_path,
        &mut warnings,
    );
    if uses_v11(&value) && compact_path && !targets.is_empty() {
        ensure_local_context(&mut value)?;
    }
    let jsonld = serde_json::to_string(&value)
        .map_err(|error| CrateValidationError::Invalid(error.to_string()))?;
    let _ = validate_document(&jsonld)?;
    let mut warnings = warnings.into_iter().collect::<Vec<_>>();
    warnings.sort();
    Ok(RewriteOutcome { jsonld, warnings })
}

/// The subjects that are files, and those whose content is only given as text.
fn file_subjects(nquads: &str) -> Result<(HashSet<String>, HashSet<String>), CrateValidationError> {
    let (mut files, mut texts, mut stored) = (HashSet::new(), HashSet::new(), HashSet::new());
    for quad in NQuadsParser::new().for_slice(nquads) {
        let quad = quad.map_err(|error| CrateValidationError::Invalid(error.to_string()))?;
        let predicate = quad.predicate.as_str();
        let content = [SCHEMA_CONTENT_IRI, "https://schema.org/contentUrl"].contains(&predicate);
        let subjects = match &quad.object {
            Term::NamedNode(node) if predicate == RDF_TYPE_IRI && is_file_type(node.as_str()) => {
                &mut files
            }
            Term::Literal(_) if SCHEMA_TEXT_IRIS.contains(&predicate) => &mut texts,
            object if content && names_object(object) => &mut stored,
            _ => continue,
        };
        if let NamedOrBlankNode::NamedNode(subject) = quad.subject {
            let subject = subject.as_str();
            subjects.insert(
                Url::parse(subject)
                    .map(|url| url.to_string())
                    .unwrap_or_else(|_| subject.to_string()),
            );
        }
    }
    texts.retain(|subject| !stored.contains(subject));
    Ok((files, texts))
}

/// Whether a content URL names an Aruna object, which an export puts into the archive.
fn names_object(url: &Term) -> bool {
    let url = match url {
        Term::NamedNode(node) => node.as_str(),
        Term::Literal(value) => value.value(),
        _ => return false,
    };
    DataIdentity::read(url, &[]).is_aruna()
}

fn collect_file_ids(
    value: &Value,
    subjects: &HashSet<String>,
    keywords: &JsonLdKeywords,
    file_ids: &mut Vec<String>,
) -> Result<(), CrateValidationError> {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_file_ids(value, subjects, keywords, file_ids)?;
            }
        }
        Value::Object(object) => {
            if object.len() > 1
                && let Some((_, id)) = keywords.object_id(object)
                && subjects.contains(&expanded_id(id)?)
            {
                if file_ids.iter().any(|existing| existing == id) {
                    return Err(CrateValidationError::Invalid(format!(
                        "File entity `{id}` is defined more than once"
                    )));
                }
                file_ids.push(id.to_string());
            }
            for value in object.values() {
                collect_file_ids(value, subjects, keywords, file_ids)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Keys every target by its resolved IRI, so an entity and the references to it
/// still meet when they differ in `./` prefix or percent-encoding.
fn expanded_targets(
    targets: &HashMap<String, RewriteTarget>,
) -> Result<HashMap<String, &RewriteTarget>, CrateValidationError> {
    let mut expanded = HashMap::with_capacity(targets.len());
    for (id, target) in targets {
        expanded.insert(expanded_id(id)?, target);
    }
    Ok(expanded)
}

fn matching_target(targets: &HashMap<String, &RewriteTarget>, id: &str) -> Option<RewriteTarget> {
    expanded_id(id)
        .ok()
        .and_then(|id| targets.get(&id))
        .map(|target| (*target).clone())
}

fn expanded_id(id: &str) -> Result<String, CrateValidationError> {
    if let Ok(url) = Url::parse(id) {
        return Ok(url.to_string());
    }
    Url::parse(JSONLD_BASE_IRI)
        .map_err(|error| CrateValidationError::Invalid(error.to_string()))?
        .join(id)
        .map(|url| url.to_string())
        .map_err(|error| CrateValidationError::Invalid(error.to_string()))
}

fn rewrite_value(
    value: &mut Value,
    targets: &HashMap<String, &RewriteTarget>,
    keywords: &JsonLdKeywords,
    compact_content: bool,
    compact_path: bool,
    warnings: &mut HashSet<String>,
) {
    match value {
        Value::Array(values) => {
            for value in values {
                if let Value::String(raw) = value
                    && matching_target(targets, raw).is_some()
                {
                    warnings.insert(raw.clone());
                }
                rewrite_value(
                    value,
                    targets,
                    keywords,
                    compact_content,
                    compact_path,
                    warnings,
                );
            }
        }
        Value::Object(object) => {
            let original_id = keywords
                .object_id(object)
                .map(|(key, id)| (key.to_string(), id.to_string()));
            if let Some((id_key, target)) = original_id
                .as_ref()
                .and_then(|(key, id)| matching_target(targets, id).map(|target| (key, target)))
            {
                object.insert(id_key.clone(), Value::String(target.id.clone()));
                if object.len() > 1 {
                    prepend_value(
                        object,
                        if compact_path {
                            "localPath"
                        } else {
                            LOCAL_PATH_IRI
                        },
                        Value::String(target.local_path),
                    );
                    prepend_value(
                        object,
                        if compact_content {
                            "contentUrl"
                        } else {
                            SCHEMA_CONTENT_IRI
                        },
                        Value::String(target.content_url),
                    );
                }
            }
            for (key, value) in object {
                if keywords.expands_to(key, &["localPath", LOCAL_PATH_IRI]) {
                    continue;
                }
                if !keywords.is_id(key)
                    && let Value::String(raw) = value
                    && matching_target(targets, raw).is_some()
                {
                    warnings.insert(raw.clone());
                }
                rewrite_value(
                    value,
                    targets,
                    keywords,
                    compact_content,
                    compact_path,
                    warnings,
                );
            }
        }
        _ => {}
    }
}

fn prepend_value(object: &mut Map<String, Value>, key: &str, value: Value) {
    match object.remove(key) {
        None => {
            object.insert(key.to_string(), value);
        }
        Some(existing) if existing == value => {
            object.insert(key.to_string(), existing);
        }
        Some(Value::Array(mut values)) => {
            if !values.contains(&value) {
                values.insert(0, value);
            }
            object.insert(key.to_string(), Value::Array(values));
        }
        Some(existing) => {
            object.insert(key.to_string(), Value::Array(vec![value, existing]));
        }
    }
}

fn uses_v11(value: &Value) -> bool {
    value
        .get("@context")
        .is_some_and(|context| contains_string(context, "https://w3id.org/ro/crate/1.1/context"))
}

fn contains_string(value: &Value, expected: &str) -> bool {
    match value {
        Value::String(value) => value == expected,
        Value::Array(values) => values.iter().any(|value| contains_string(value, expected)),
        _ => false,
    }
}

fn ensure_local_context(value: &mut Value) -> Result<(), CrateValidationError> {
    if ensure_local_term(value) {
        Ok(())
    } else {
        Err(CrateValidationError::Invalid(
            "RO-Crate document must be an object".to_string(),
        ))
    }
}

fn map_validation_error(error: RoCrateError) -> CrateValidationError {
    match error {
        RoCrateError::Update(UpdateError::ValidationFailed(violations)) => {
            CrateValidationError::Violations(
                violations
                    .into_iter()
                    .map(MetadataValidationViolation::from)
                    .collect(),
            )
        }
        // craqle reports version problems as errors; keep the structured code
        // the import and export contracts expose.
        error @ (RoCrateError::UnknownVersion(_) | RoCrateError::VersionMismatch { .. }) => {
            CrateValidationError::Violations(vec![MetadataValidationViolation {
                code: "unsupported_crate_version".to_string(),
                message: error.to_string(),
                pointer: String::new(),
                entity_id: None,
            }])
        }
        other => CrateValidationError::Invalid(other.to_string()),
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use serde_json::json;

    fn crate_json(version: &str) -> String {
        json!({
            "@context": format!("https://w3id.org/ro/crate/{version}/context"),
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": "./"},
                    "conformsTo": {"@id": format!("https://w3id.org/ro/crate/{version}")}
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "test",
                    "description": "test crate",
                    "datePublished": "2026-07-23",
                    "hasPart": {"@id": "data/a.txt"}
                },
                {
                    "@id": "data/a.txt",
                    "@type": "File",
                    "name": "a"
                }
            ]
        })
        .to_string()
    }

    #[test]
    fn finds_file_types() {
        let validated = validate_document(&crate_json("1.2")).unwrap();
        assert_eq!(validated.file_ids, vec!["data/a.txt"]);
    }

    #[test]
    fn finds_keyword_aliases() {
        let document = json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                {"graphItems": "@graph", "idAlias": "@id"}
            ],
            "graphItems": [
                {
                    "idAlias": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"idAlias": "./"},
                    "conformsTo": {"idAlias": "https://w3id.org/ro/crate/1.2"}
                },
                {
                    "idAlias": "./",
                    "@type": "Dataset",
                    "name": "test",
                    "description": "test crate",
                    "datePublished": "2026-07-23",
                    "hasPart": {"idAlias": "data/a.txt"}
                },
                {
                    "idAlias": "data/a.txt",
                    "@type": "File",
                    "name": "a"
                }
            ]
        })
        .to_string();

        let validated = validate_document(&document).unwrap();
        let target = RewriteTarget {
            id: "https://w3id.org/aruna/data/arn:example".to_string(),
            content_url: "s3://bucket/data/a.txt".to_string(),
            local_path: "data/a.txt".to_string(),
        };
        let rewritten = rewrite_document(
            validated.value,
            &HashMap::from([("data/a.txt".to_string(), target)]),
        )
        .unwrap();
        let value: Value = serde_json::from_str(&rewritten.jsonld).unwrap();

        assert_eq!(
            value["graphItems"][1]["hasPart"]["idAlias"],
            "https://w3id.org/aruna/data/arn:example"
        );
        assert_eq!(
            value["graphItems"][2]["idAlias"],
            "https://w3id.org/aruna/data/arn:example"
        );
    }

    #[test]
    fn rejects_crate_version() {
        let mut document: Value = serde_json::from_str(&crate_json("1.2")).unwrap();
        document["@graph"][0]["conformsTo"]["@id"] = json!("https://w3id.org/ro/crate/9.9");
        assert!(matches!(
            validate_document(&document.to_string()),
            Err(CrateValidationError::Violations(violations))
                if violations[0].code == "unsupported_crate_version"
        ));
    }

    fn target(name: &str) -> RewriteTarget {
        RewriteTarget {
            id: format!("https://w3id.org/aruna/data/arn:{name}"),
            content_url: "s3://bucket/data/a.txt".to_string(),
            local_path: format!("data/{name}"),
        }
    }

    #[test]
    fn matches_mixed_ids() {
        // One entity is encoded and referenced literally; the other is reversed.
        let document = json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": "./"},
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "test",
                    "description": "test crate",
                    "datePublished": "2026-07-27",
                    "hasPart": [{"@id": "./data/a%20b.txt"}, {"@id": "./data/c d.txt"}]
                },
                {"@id": "./data/a b.txt", "@type": "File", "name": "a"},
                {"@id": "./data/c%20d.txt", "@type": "File", "name": "c"}
            ]
        })
        .to_string();

        let validated = validate_document(&document).unwrap();
        assert_eq!(
            validated.file_ids,
            vec![
                "./data/a%20b.txt".to_string(),
                "./data/c%20d.txt".to_string()
            ]
        );
        let rewritten = rewrite_document(
            validated.value,
            &HashMap::from([
                ("./data/a%20b.txt".to_string(), target("a")),
                ("./data/c%20d.txt".to_string(), target("c")),
            ]),
        )
        .unwrap();

        let value: Value = serde_json::from_str(&rewritten.jsonld).unwrap();
        assert_eq!(
            value["@graph"][1]["hasPart"],
            json!([
                {"@id": "https://w3id.org/aruna/data/arn:a"},
                {"@id": "https://w3id.org/aruna/data/arn:c"}
            ])
        );
        assert!(craqle::validate_rocrate_jsonld(&rewritten.jsonld).is_ok());
    }

    #[test]
    fn encodes_nested_ids() {
        // A folder dataset whose id needs encoding must survive as written.
        let folder = "./Demo - Experiment - abc123/";
        let document = json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": "./"},
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "test",
                    "description": "test crate",
                    "datePublished": "2026-07-27",
                    "hasPart": [{"@id": folder}, {"@id": "./ -  - bb8b469d/"}]
                },
                {
                    "@id": folder,
                    "@type": "Dataset",
                    "name": "folder",
                    "hasPart": {"@id": format!("{folder}example.txt")}
                },
                {"@id": "./ -  - bb8b469d/", "@type": "Dataset", "name": "empty"},
                {"@id": format!("{folder}example.txt"), "@type": "File", "name": "example"}
            ]
        })
        .to_string();

        let validated = validate_document(&document).unwrap();
        let file_id = "./Demo%20-%20Experiment%20-%20abc123/example.txt";
        assert_eq!(validated.file_ids, vec![file_id.to_string()]);
        let rewritten = rewrite_document(
            validated.value,
            &HashMap::from([(file_id.to_string(), target("example"))]),
        )
        .unwrap();

        let value: Value = serde_json::from_str(&rewritten.jsonld).unwrap();
        assert_eq!(
            value["@graph"][2]["@id"],
            "./Demo%20-%20Experiment%20-%20abc123/"
        );
        assert_eq!(value["@graph"][3]["@id"], "./%20-%20%20-%20bb8b469d/");
        // The emitted bytes must validate unaided: the create path normalizes nothing.
        assert!(craqle::validate_rocrate_jsonld(&rewritten.jsonld).is_ok());
    }

    #[test]
    fn rewrite_updates_refs() {
        let validated = validate_document(&crate_json("1.1")).unwrap();
        let id = aruna_core::structs::storage::data::identity::content_id([10; 32]);
        let target = RewriteTarget {
            id: id.clone(),
            content_url: "s3://bucket/data/a.txt".to_string(),
            local_path: "data/a.txt".to_string(),
        };
        let rewritten = rewrite_document(
            validated.value,
            &HashMap::from([("data/a.txt".to_string(), target)]),
        )
        .unwrap();
        assert!(rewritten.warnings.is_empty());
        let value: Value = serde_json::from_str(&rewritten.jsonld).unwrap();
        assert_eq!(value["@graph"][1]["hasPart"]["@id"], id);
        assert_eq!(value["@graph"][2]["@id"], id);
        assert_eq!(value["@graph"][2]["contentUrl"], "s3://bucket/data/a.txt");
        assert_eq!(value["@graph"][2]["localPath"], "data/a.txt");
        assert!(
            value["@context"]
                .as_array()
                .unwrap()
                .contains(&json!({"localPath": LOCAL_PATH_IRI}))
        );
    }
}
