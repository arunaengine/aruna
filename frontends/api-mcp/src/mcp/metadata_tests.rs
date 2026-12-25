//! Tests MCP metadata tool parsing, error mapping, artifacts, profile slugs and resource ids.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::error::ServerError;

fn body(result: CallToolResult) -> Value {
    assert_eq!(result.is_error, Some(true));
    result
        .structured_content
        .expect("a tool error carries the structured body")
}

#[test]
fn parse_document_reasons() {
    // A bare "Bad request" leaves the model unable to fix the id shape.
    let text = body(parse_document("not-a-ulid").unwrap_err());
    assert_eq!(text["code"], "Bad request");
    assert!(
        text["error"]
            .as_str()
            .unwrap_or_default()
            .contains("26-character ULID")
    );
    assert!(
        parse_document("01JZ8Y6T0K4W7M2N9Q5R3S8V1X").is_ok(),
        "the documented bare 26-character ULID shape must parse"
    );
}

#[test]
fn rocrate_rejects_array() {
    let text = body(rocrate_json(&json!([{ "@id": "./" }])).unwrap_err());
    assert_eq!(text["code"], "Bad request");
    assert!(
        text["error"]
            .as_str()
            .unwrap_or_default()
            .contains("@graph")
    );
    assert!(rocrate_json(&json!({ "@context": {}, "@graph": [] })).is_ok());
}

#[test]
fn document_error_maps() {
    assert_eq!(
        body(document_error(ServerError::NotFound))["code"],
        "Not found"
    );
    let forbidden = body(document_error(ServerError::Forbidden));
    assert_eq!(forbidden["code"], "Forbidden");
    assert!(
        forbidden["error"]
            .as_str()
            .unwrap_or_default()
            .contains("visible to its group")
    );
}

#[test]
fn update_error_maps() {
    let missing = body(update_error(ServerError::NotFound));
    assert!(
        missing["error"]
            .as_str()
            .unwrap_or_default()
            .contains("create_dataset")
    );
    let forbidden = body(update_error(ServerError::Forbidden));
    assert!(
        forbidden["error"]
            .as_str()
            .unwrap_or_default()
            .contains("write permission")
    );
}

#[test]
fn query_error_scoping() {
    // The single-pattern restriction only applies to the realm-wide form.
    let scoped = body(query_error(ServerError::BadRequest, true));
    assert!(
        !scoped["error"]
            .as_str()
            .unwrap_or_default()
            .contains("single triple pattern")
    );
    let wide = body(query_error(ServerError::BadRequest, false));
    assert!(
        wide["error"]
            .as_str()
            .unwrap_or_default()
            .contains("single triple pattern")
    );
    assert_eq!(
        body(query_error(ServerError::NotFound, true))["code"],
        "Not found"
    );
}

#[test]
fn search_reference_errors() {
    assert!(
        body(search_error(ServerError::BadRequest))["error"]
            .as_str()
            .unwrap_or_default()
            .contains("conforms_to")
    );
    assert!(
        body(references_error(ServerError::BadRequest))["error"]
            .as_str()
            .unwrap_or_default()
            .contains("absolute IRI")
    );
}

#[test]
fn collects_artifacts() {
    let crate_value = json!({
        "@graph": [
            { "encodingFormat": "text/turtle", "text": "@prefix ex: <x> ." },
            { "encodingFormat": "text/turtle", "text": "@prefix ex: <x> ." },
            { "encodingFormat": "text/turtle", "contentUrl": "s3://rules/shapes.ttl" }
        ]
    });
    let mut turtle = Vec::new();
    let mut urls = Vec::new();
    collect_artifacts(&crate_value, Artifact::Turtle, &mut turtle, &mut urls);
    assert_eq!(turtle, vec!["@prefix ex: <x> .".to_string()]);
    assert_eq!(urls, vec!["s3://rules/shapes.ttl".to_string()]);

    // mode.json is named by its id or name, JSON Schema by its own media type.
    let crate_value = json!({
        "@graph": [
            { "@id": "#mode", "name": "mode.json", "encodingFormat": "application/json",
              "text": "{\"mode\":\"strict\"}" },
            { "@id": "#other", "name": "other.json", "encodingFormat": "application/json",
              "text": "{}" },
            { "@id": "s3://rules/schema.json", "encodingFormat": "application/schema+json",
              "contentUrl": "s3://rules/schema.json" }
        ]
    });
    let (mut mode, mut urls) = (Vec::new(), Vec::new());
    collect_artifacts(&crate_value, Artifact::Mode, &mut mode, &mut urls);
    assert_eq!(mode, vec!["{\"mode\":\"strict\"}".to_string()]);
    assert!(urls.is_empty());
    let (mut schema, mut urls) = (Vec::new(), Vec::new());
    collect_artifacts(&crate_value, Artifact::Schema, &mut schema, &mut urls);
    assert!(schema.is_empty());
    assert_eq!(urls, vec!["s3://rules/schema.json".to_string()]);
}

#[test]
fn artifact_location_schemes() {
    assert_eq!(
        artifact_location("s3://bucket/path/shapes.ttl"),
        Some(("bucket".to_string(), "path/shapes.ttl".to_string()))
    );
    assert_eq!(
        artifact_location("https://host/bucket/nested/key.ttl"),
        Some(("bucket".to_string(), "nested/key.ttl".to_string()))
    );
    assert_eq!(artifact_location("s3://bucket/"), None);
    assert_eq!(artifact_location("ftp://host/bucket/key"), None);
    for (address, key) in [
        ("s3://lab/my shapes.ttl", "my shapes.ttl"),
        ("s3://lab/prüf#1?v=2.ttl", "prüf#1?v=2.ttl"),
        ("https://host/lab/my%20pr%C3%BCf.ttl", "my prüf.ttl"),
    ] {
        let place = Some(("lab".to_string(), key.to_string()));
        assert_eq!(artifact_location(address), place);
    }
}

#[test]
fn profile_slug_forms() {
    assert_eq!(profile_slug("profiles/microscopy").ok(), Some("microscopy"));
    assert_eq!(profile_slug("/microscopy/").ok(), Some("microscopy"));
    assert!(profile_slug("profiles/").is_err());
    assert!(profile_slug("a/b").is_err());
}

#[test]
fn resource_id_reads() {
    assert_eq!(resource_id(&json!("s3://a/b")), Some("s3://a/b"));
    assert_eq!(resource_id(&json!({ "@id": "s3://a/b" })), Some("s3://a/b"));
    assert_eq!(resource_id(&json!({ "other": 1 })), None);
}
