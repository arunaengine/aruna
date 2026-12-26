//! Plans an import through the validation calls and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::{bucket, entry, run};
use super::*;
use crate::jobs::repository::test_support::child;
use crate::jobs::store::mutation_error::JobMutationError;

fn validating(step: Step) -> ValidateSourceOperation {
    let mut validate = ValidateSourceOperation::new(run(), ImportCheckpoint::default());
    validate.step = step;
    validate
}

fn allowed(answer: bool) -> IoResult {
    child(Ok::<_, aruna_core::errors::AuthorizationError>(answer))
}

// The planned version id depends only on the run's seed, the time and the entry.
#[test]
fn versions_are_stable() {
    let first = planned_version(&run(), 7, 1, None);
    assert_eq!(first, planned_version(&run(), 7, 1, None));
    assert_ne!(first, planned_version(&run(), 7, 2, None));
}

// Validation starts at the target bucket.
#[test]
fn validate_reads_bucket() {
    let mut validate = ValidateSourceOperation::new(run(), ImportCheckpoint::default());
    assert_eq!(
        validate.first(),
        Ok(Next::Call(bucket_call(&run().spec.target.bucket)))
    );
}

// Without WRITE on the bucket nothing is planned.
#[test]
fn denied_bucket_fails() {
    let mut validate = validating(Step::BucketAllowed(bucket()));
    assert_eq!(
        validate.next(allowed(false)),
        Err(ImportFailure::Permanent("permission denied".to_string()))
    );
}

// A checkpoint without the inspected archive cannot be planned.
#[test]
fn plan_needs_inspection() {
    let mut validate = validating(Step::Federated(bucket()));
    let answer = child(Ok::<_, ImportError>(()));
    assert_eq!(
        validate.next(answer),
        Err(ImportFailure::Permanent(
            "archive inspection is missing".to_string()
        ))
    );
}

// The stored plan moves the import on and drops what the plan now holds.
#[test]
fn stored_plan_advances() {
    let plan = ImportPlan {
        metadata_json: "{}".to_string(),
        entries: vec![entry("a")],
    };
    let mut validate = validating(Step::Plan);
    validate.plan = Some(plan.clone());
    validate.checkpoint.metadata_json = Some("{}".to_string());
    let Ok(Next::Done(done)) = validate.next(child(Ok::<_, JobMutationError>(()))) else {
        panic!("expected the validated import");
    };
    assert_eq!(done.plan, plan);
    assert_eq!(done.checkpoint.phase, ImportPhase::Write);
    assert_eq!(done.checkpoint.entries_total, 1);
    assert_eq!(done.checkpoint.metadata_json, None);
}

// A file whose content is given as text, such as the rules of a Profile, needs none in the archive.
#[test]
fn inline_file_planned() {
    let planned = |file: serde_json::Value| {
        let document = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": "./"}},
                {"@id": "./", "@type": ["Dataset", "http://www.w3.org/ns/dx/prof/Profile"],
                    "name": "Rules", "description": "Rules", "datePublished": "2026-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                    "hasPart": {"@id": "#shapes"}},
                file,
            ]
        });
        let inspection = ArchiveInspection {
            entries: Vec::new(),
            metadata_index: 0,
            wrapper: None,
            eln: false,
        };
        let planned = plan_entries(&run(), &inspection, &document.to_string(), (7, None));
        planned.map(|(entries, jsonld)| (entries.len(), jsonld.contains("sh:NodeShape")))
    };
    let mut file = serde_json::json!({"@id": "#shapes", "@type": "File", "name": "Shapes",
        "encodingFormat": "text/turtle", "text": "<urn:a> a sh:NodeShape ."});
    assert_eq!(planned(file.clone()), Ok((0, true)));
    let missing = "File entity `#shapes` has no archive payload".to_string();
    let missing = Err(ImportFailure::Permanent(missing));
    // An object that the file names belongs into the archive, and a reference is no content.
    file["contentUrl"] = "s3://bucket/shapes.ttl".into();
    assert_eq!(planned(file.clone()), missing);
    file.as_object_mut().unwrap().remove("contentUrl");
    file["text"] = serde_json::json!({"@id": "./"});
    assert_eq!(planned(file.clone()), missing);
    file.as_object_mut().unwrap().remove("text");
    assert_eq!(planned(file), missing);
}

// An import names the property names that it does not keep in its report before the plan is
// stored, and refuses a crate with invalid values.
#[test]
fn left_out_named() {
    let document = |root: serde_json::Value| {
        let mut root = root;
        root["@id"] = "./".into();
        serde_json::json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": "./"}},
            root,
        ]})
        .to_string()
    };
    let known = serde_json::json!({"@type": "Dataset", "name": "Runs", "description": "Runs",
        "datePublished": "2026-01-01",
        "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}});
    assert_eq!(unknown_hint(&document(known.clone())), Ok(None));
    let mut unknown = known.clone();
    unknown["sampleBatch"] = "ab".into();
    let row = unknown_hint(&document(unknown.clone())).unwrap().unwrap();
    assert_eq!(row.code, ReasonCode::Unsupported);
    assert!(row.message.unwrap().ends_with(": sampleBatch"));

    let mut validate = validating(Step::Federated(bucket()));
    validate.checkpoint.metadata_json = Some(document(unknown));
    validate.checkpoint.inspection = Some(ArchiveInspection {
        entries: Vec::new(),
        metadata_index: 0,
        wrapper: None,
        eln: false,
    });
    validate.next(child(Ok::<_, ImportError>(()))).unwrap();
    assert_eq!(validate.step, Step::Hints);
    validate.next(child(Ok::<_, JobMutationError>(()))).unwrap();
    assert_eq!(validate.step, Step::Plan);

    let mut invalid = known;
    invalid["name"] = serde_json::json!({"@value": "Runs", "@language": "not a tag"});
    let refused = unknown_hint(&document(invalid));
    assert!(
        matches!(refused, Err(ImportFailure::Validation(_))),
        "{refused:?}"
    );
}
