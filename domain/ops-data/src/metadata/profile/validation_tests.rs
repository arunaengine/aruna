//! Tests profile validation: structure refusals, SHACL severities, limits and status keys.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::Effect;
use aruna_core::metadata::CRATE_PROFILE_IRI;
use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use craqle::{EncodedTerm, ShaclMessage};

fn result(component: &str, severity: &str, path: Option<&str>) -> ShaclValidationResult {
    ShaclValidationResult {
        focus_node: EncodedTerm("<https://example.test/dataset>".to_string()),
        value: None,
        result_path: path.map(str::to_string),
        source_shape: EncodedTerm("<urn:shape>".to_string()),
        source_constraint_component: component.to_string(),
        severity: EncodedTerm(format!("<{SH}{severity}>")),
        messages: Vec::new(),
    }
}

fn violation() -> MetadataValidationViolation {
    MetadataValidationViolation {
        code: "incomplete_root".to_string(),
        message: "the root data entity needs a description".to_string(),
        pointer: "/@graph/1".to_string(),
        entity_id: Some("./".to_string()),
    }
}

#[test]
fn refuses_untagged_structure() {
    // The preview reports these for an untagged crate; the write must too.
    let error = write_verdict(MetadataProfilePreview {
        status: not_profiled_status(Ulid::nil()),
        structural_violations: vec![violation()],
    })
    .expect_err("a structural violation must refuse the write");
    let MetadataError::Validation(violations) = error else {
        panic!("expected structural violations");
    };
    assert_eq!(violations, vec![violation()]);
}

#[test]
fn refuses_profiled_structure() {
    // A Profile-scoped evaluation reports structure alongside its findings.
    let mut status = not_profiled_status(Ulid::nil());
    status.state = ProfileValidationState::Valid;
    let error = write_verdict(MetadataProfilePreview {
        status,
        structural_violations: vec![violation()],
    })
    .expect_err("a valid Profile verdict must not hide broken structure");
    assert!(matches!(error, MetadataError::Validation(_)));
}

#[test]
fn refuses_invalid_profile() {
    let mut status = not_profiled_status(Ulid::nil());
    status.state = ProfileValidationState::Invalid;
    status.findings = vec![limit_finding("budget".to_string(), "01REV")];
    let error = write_verdict(MetadataProfilePreview {
        status,
        structural_violations: Vec::new(),
    })
    .expect_err("an invalid Profile verdict must refuse the write");
    assert!(matches!(error, MetadataError::ProfileValidation(_)));
    let accepted = write_verdict(MetadataProfilePreview {
        status: not_profiled_status(Ulid::nil()),
        structural_violations: Vec::new(),
    })
    .expect("a clean verdict is accepted");
    assert_eq!(accepted.state, ProfileValidationState::NotProfiled);
}

fn crate_with_tag(tag: Option<&str>) -> String {
    let mut root = serde_json::json!({
        "@id": "https://example.test/dataset",
        "@type": "Dataset",
        "name": "Fixture"
    });
    if let Some(tag) = tag {
        root["conformsTo"] = serde_json::json!({"@id": tag});
    }
    serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": "https://example.test/dataset"}
            },
            root
        ]
    })
    .to_string()
}

#[test]
fn root_from_descriptor() {
    // An `about` of another entity never picks the root, so a Profile root stays a Profile.
    let mut graph = vec![
        serde_json::json!({
            "@id": "ro-crate-metadata.json",
            "@type": "CreativeWork",
            "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
            "about": {"@id": "https://example.test/profile"}
        }),
        serde_json::json!({"@id": "https://example.test/profile", "@type": DX_PROFILE}),
    ];
    for index in 0..16 {
        let note = format!("https://example.test/note/{index}");
        let other = format!("https://example.test/other/{index}");
        graph.push(serde_json::json!({"@id": note, "about": {"@id": other.clone()}}));
        graph.push(serde_json::json!({"@id": other, "@type": "Thing"}));
    }
    let context = "https://w3id.org/ro/crate/1.2/context";
    let jsonld = serde_json::json!({"@context": context, "@graph": graph}).to_string();
    assert!(CrateRoot::read(&jsonld).unwrap().is_profile);
    // A subject whose name only ends like the descriptor's names no root either.
    let mut graph =
        vec![serde_json::json!({"@id": "https://example.test/profile", "@type": DX_PROFILE})];
    for index in 0..16 {
        let other = format!("https://example.test/other/{index}");
        graph.push(serde_json::json!({
            "@id": format!("note-{index}-ro-crate-metadata.json"),
            "about": {"@id": other.clone()}
        }));
        graph.push(serde_json::json!({"@id": other, "@type": "Thing"}));
    }
    graph.push(serde_json::json!({
        "@id": "ro-crate-metadata.json",
        "@type": "CreativeWork",
        "about": {"@id": "https://example.test/profile"}
    }));
    let jsonld = serde_json::json!({"@context": context, "@graph": graph}).to_string();
    assert!(CrateRoot::read(&jsonld).unwrap().is_profile);
}

#[test]
fn shapes_format_spelling() {
    // A format with a parameter or other case still names a rule file.
    for format in ["text/turtle", "text/turtle; charset=utf-8", "Text/Turtle"] {
        let graph = serde_json::json!([
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"}},
            {"@id": "./", "@type": ["Dataset", DX_PROFILE]},
            {"@id": "#shapes", "@type": "File", "encodingFormat": format, "text": "rules"}
        ]);
        let context = "https://w3id.org/ro/crate/1.2/context";
        let jsonld = serde_json::json!({"@context": context, "@graph": graph}).to_string();
        let (data, _) = data_graph(&jsonld).unwrap();
        assert_eq!(profile_shapes(&data).unwrap(), ["rules"], "{format}");
    }
}

#[test]
fn keeps_untagged_writable() {
    // A node without an evaluator must still accept an untagged crate.
    let untagged = crate_with_tag(None);
    let tagged = crate_with_tag(Some(
        "https://w3id.org/aruna/profile/01J00000000000000000000000",
    ));
    let unavailable = unavailable_error("validator_unavailable", "no evaluator", None);
    assert!(untagged_without_evaluator(&unavailable, &untagged));
    assert!(!untagged_without_evaluator(&unavailable, &tagged));
    assert!(!untagged_without_evaluator(
        &MetadataError::InvalidInput("broken".to_string()),
        &untagged
    ));
}

#[test]
fn selects_merged_candidate() {
    let mut raw = MetadataRawRevision {
        jsonld: "displayed".to_string(),
        winning_event_id: Ulid::nil(),
        context_digest: [0u8; 32],
        dataset_digest: Some([1u8; 32]),
        merged: None,
    };
    assert!(merged_jsonld(&raw).is_none());
    raw.merged = Some(aruna_core::metadata::MetadataMergedRevision {
        jsonld: "candidate".to_string(),
        findings: 1,
    });
    assert_eq!(merged_jsonld(&raw), Some("candidate"));
}

#[test]
fn maps_component_rules() {
    assert_eq!(
        constraint_term(&format!("{SH}MinCountConstraintComponent")).as_deref(),
        Some("minCount")
    );
    assert_eq!(
        constraint_term(&format!("{SH}QualifiedMinCountConstraintComponent")).as_deref(),
        Some("qualifiedMinCount")
    );
    assert_eq!(constraint_term("urn:custom:component"), None);
}

#[test]
fn decodes_term_forms() {
    assert_eq!(
        decode_term("<https://example.test/a>"),
        "https://example.test/a"
    );
    assert_eq!(decode_term("_:b0"), "_:b0");
    assert_eq!(decode_term("\"value\""), "\"value\"");
}

#[test]
fn maps_shacl_severities() {
    let revision = "01REV";
    let finding = constraint_finding(
        &result(&format!("{SH}MinCountConstraintComponent"), "Warning", None),
        revision,
    );
    assert_eq!(finding.severity, ProfileValidationSeverity::Warning);
    assert_eq!(finding.rule, format!("{SH}minCount"));
    assert_eq!(
        finding.message,
        "fewer values are present than the Profile requires"
    );
    for (severity, expected) in [
        ("Trace", ProfileValidationSeverity::Info),
        ("Debug", ProfileValidationSeverity::Info),
        ("Info", ProfileValidationSeverity::Info),
        ("Violation", ProfileValidationSeverity::Violation),
        ("Custom", ProfileValidationSeverity::Violation),
    ] {
        let finding = constraint_finding(
            &result(&format!("{SH}MinCountConstraintComponent"), severity, None),
            revision,
        );
        assert_eq!(finding.severity, expected);
    }
}

#[test]
fn prefers_shape_message() {
    let mut input = result(
        &format!("{SH}DatatypeConstraintComponent"),
        "Violation",
        Some("<http://schema.org/name>"),
    );
    input.messages.push(ShaclMessage {
        language: None,
        text: "name must be a string".to_string(),
    });
    let finding = constraint_finding(&input, "01REV");
    assert_eq!(finding.message, "name must be a string");
    assert_eq!(finding.path.as_deref(), Some("http://schema.org/name"));
    assert_eq!(
        finding.focus_node.as_deref(),
        Some("https://example.test/dataset")
    );
}

#[test]
fn limits_are_incomplete() {
    let finding = limit_finding("budget exhausted".to_string(), "01REV");
    assert_eq!(finding.code, "validation_limit");
    assert_eq!(
        finding.completeness,
        ProfileValidationCompleteness::Incomplete
    );
}

#[test]
fn canonical_profile_iri() {
    let id = MetaResourceId::from_parts(
        1,
        PlacementHandle::new(1).unwrap(),
        BucketId::new(1).unwrap(),
        1,
    )
    .unwrap()
    .as_ulid();
    assert_eq!(profile_from_iri(&profile_public_iri(id)), Some(id));
    assert_eq!(
        profile_from_iri(&MetadataRegistryRecord::graph_iri_for(id)),
        None
    );
}

fn digest_record() -> MetadataRegistryRecord {
    use aruna_core::structs::identity::realm::RealmId;
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let document_id = Ulid::from_parts(1, 2);
    MetadataRegistryRecord {
        realm_id,
        group_id: Ulid::from_parts(1, 1),
        document_id,
        document_path: "datasets/digest".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: String::new(),
        placement: aruna_core::structs::placement::record::PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: Ulid::from_parts(1, 3),
        last_event_id: Ulid::from_parts(2, 3),
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

fn event(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

fn raw_state(digest: [u8; 32]) -> RawRevisionState {
    RawRevisionState {
        base: None,
        last_event_id: Ulid::from_parts(2, 3),
        revision: Some(MetadataRawRevision {
            jsonld: "{}".to_string(),
            winning_event_id: Ulid::from_parts(2, 3),
            context_digest: [1; 32],
            dataset_digest: Some(digest),
            merged: None,
        }),
        merged: true,
    }
}

// The status of a change after the one the caller may read says only that there is a later one.
#[test]
fn newer_status_hidden() {
    let record = digest_record();
    let mut stored = not_profiled_status(record.document_id);
    stored.dataset_revision = record.last_event_id.increment().unwrap();
    stored.profile_iri = Some("https://example.test/private".to_string());
    let mut operation = ValidationStatusOperation::new(None, record.clone());
    operation.first().unwrap();
    let answered = operation.next(child(Ok::<_, MetadataError>(Some(stored))));
    let stale = stale_status(record.document_id, "dataset_revision_changed");
    assert_eq!(answered, Ok(Next::Done(stale)));
}

#[test]
fn keys_status_digest() {
    // A merge can leave the displayed revision behind the newest event, so freshness
    // follows the render's digest, not the event id.
    let record = digest_record();
    let status_of = |digest: Option<[u8; 32]>, revision: Ulid| {
        let mut status = not_profiled_status(record.document_id);
        status.dataset_revision = revision;
        status.dataset_digest = digest;
        status
    };
    let run = |stored: ProfileValidationStatus, state: Option<RawRevisionState>| {
        let mut operation = ValidationStatusOperation::new(None, record.clone());
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let turn = operation.next(child(Ok::<_, MetadataError>(Some(stored))));
        match turn {
            Ok(Next::Call(IoCall::Child(_))) => operation.next(child(Ok::<_, RawReadError>(state))),
            other => other,
        }
    };
    // A status written before the first merge still keys on its event id.
    let Ok(Next::Done(current)) = run(status_of(None, record.last_event_id), None) else {
        panic!("expected the status");
    };
    assert_eq!(current.state, ProfileValidationState::NotProfiled);
    let Ok(Next::Done(stale)) = run(status_of(Some([9; 32]), record.last_event_id), None) else {
        panic!("expected the status");
    };
    assert_eq!(
        stale.stale_reason.as_deref(),
        Some("dataset_revision_changed")
    );
    let Ok(Next::Done(merged)) = run(
        status_of(Some([9; 32]), Ulid::from_parts(1, 3)),
        Some(raw_state([9; 32])),
    ) else {
        panic!("expected the status");
    };
    assert_eq!(merged.state, ProfileValidationState::NotProfiled);
}

#[test]
fn missing_status_stale() {
    let mut operation = ValidationStatusOperation::new(None, digest_record());
    operation.first().unwrap();
    let Ok(Next::Done(status)) = operation
        .next(child(Ok::<Option<ProfileValidationStatus>, MetadataError>(
            None,
        )))
    else {
        panic!("expected the status");
    };
    assert_eq!(
        status.stale_reason.as_deref(),
        Some("validation_status_missing")
    );
}

// A create without a Profile stores no status: the node that accepted it reads it from the
// event, and any other node still has none.
#[test]
fn create_tells_status() {
    let event = crate::testing::metadata_event(Ulid::from_parts(1, 1), 5);
    let document_id = event.record.document_id;
    let read = |local_node: Option<NodeId>| {
        let mut stored = StoredStatusOperation::new(document_id, local_node);
        let status = read_row(
            VALIDATION_STATUS_KEYSPACE,
            profile_validation_key(document_id),
        );
        assert_eq!(stored.first(), Ok(Next::Call(status)));
        match stored.next(IoResult::Values(vec![None])) {
            Ok(Next::Call(call)) => {
                let create = read_row(EVENT_LOG_KEYSPACE, create_event_key(document_id));
                assert_eq!(call, create);
                let row = postcard::to_allocvec(&event).unwrap();
                stored.next(IoResult::Values(vec![Some(row.into())]))
            }
            turn => turn,
        }
    };
    let accepted = unprofiled_create(&event);
    assert_eq!(accepted.validated_at_ms, Some(event.occurred_at_ms));
    assert_eq!(read(Some(event.node_id)), Ok(Next::Done(Some(accepted))));
    let other = iroh::SecretKey::from_bytes(&[42; 32]).public();
    assert_eq!(read(Some(other)), Ok(Next::Done(None)));
    assert_eq!(read(None), Ok(Next::Done(None)));
}

#[test]
fn profile_ages_status() {
    let record = digest_record();
    let profile_id = Ulid::from_parts(8, 8);
    let mut stored = not_profiled_status(record.document_id);
    stored.dataset_revision = record.last_event_id;
    stored.profile_id = Some(profile_id);
    stored.profile_revision = Some(Ulid::from_parts(9, 9).to_string());
    let run = |profile: Result<Option<MetadataRegistryRecord>, StorageReadError>| {
        let mut operation = ValidationStatusOperation::new(None, record.clone());
        operation.first().unwrap();
        operation
            .next(child(Ok::<_, MetadataError>(Some(stored.clone()))))
            .unwrap();
        match operation.next(child(profile)) {
            Ok(Next::Done(status)) => status.stale_reason,
            other => panic!("expected the status, got {other:?}"),
        }
    };
    let mut profile = digest_record();
    profile.last_event_id = Ulid::from_parts(9, 9);
    assert_eq!(run(Ok(Some(profile.clone()))), None);
    profile.last_event_id = Ulid::from_parts(10, 10);
    assert_eq!(
        run(Ok(Some(profile))).as_deref(),
        Some("profile_revision_changed")
    );
    assert_eq!(run(Ok(None)).as_deref(), Some("profile_not_registered"));
    let failed = StorageReadError::Storage(aruna_core::errors::StorageError::Timeout);
    assert_eq!(run(Err(failed)).as_deref(), Some("profile_unavailable"));
}

#[test]
fn untagged_checks_structure() {
    let jsonld = crate_with_tag(None);
    let mut write = ProfileAssessOperation::write(None, Ulid::nil(), Ulid::nil(), jsonld.clone());
    let Ok(Next::Call(IoCall::Effect(check))) = write.first() else {
        panic!("expected the structural pass");
    };
    assert_eq!(
        *check,
        Effect::Metadata(MetadataEffect::CheckStructure {
            jsonld: jsonld.clone()
        })
    );
    let report = ProfileShaclReport {
        results: Vec::new(),
        structural: Vec::new(),
    };
    let answer = event(Event::Metadata(MetadataEvent::ProfileChecked {
        report: Ok(Box::new(report)),
    }));
    let Ok(Next::Done(preview)) = write.next(answer) else {
        panic!("expected the verdict");
    };
    assert!(preview.accepted());

    // A render skips the structural pass of an untagged crate.
    let mut render = ProfileAssessOperation::render(None, Ulid::nil(), Ulid::nil(), jsonld);
    assert!(matches!(render.first(), Ok(Next::Done(_))));
}

// A root the create read before leads to the same check or refusal as a fresh parse.
#[test]
fn known_root_agrees() {
    let mut two_tags: serde_json::Value =
        serde_json::from_str(&crate_with_tag(Some(CRATE_PROFILE_IRI))).unwrap();
    two_tags["@graph"][1]["conformsTo"] = serde_json::json!([
        {"@id": CRATE_PROFILE_IRI},
        {"@id": "https://example.test/other-profile"}
    ]);
    let crates = [
        crate_with_tag(None),
        crate_with_tag(Some(CRATE_PROFILE_IRI)),
        crate_with_tag(Some("https://example.test/unknown-profile")),
        two_tags.to_string(),
        r#"{"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": []}"#.to_string(),
        "{".to_string(),
    ];
    let mut answers = Vec::new();
    for jsonld in crates {
        let root = CrateRoot::read(&jsonld).ok();
        let write = ProfileAssessOperation::write(None, Ulid::nil(), Ulid::nil(), jsonld);
        let known = ProfileAssessOperation {
            root,
            jsonld: write.jsonld.clone(),
            ..ProfileAssessOperation::write(None, Ulid::nil(), Ulid::nil(), String::new())
        };
        let [fresh, known] = [write, known].map(|mut write| format!("{:?}", write.first()));
        assert_eq!(fresh, known);
        answers.push(fresh);
    }
    let refused = answers.iter().map(|answer| answer.starts_with("Err"));
    assert_eq!(
        Vec::from_iter(refused),
        [false, false, true, true, true, true]
    );
}

#[test]
fn missing_evaluator_unavailable() {
    let jsonld = crate_with_tag(None);
    let mut write = ProfileAssessOperation::write(None, Ulid::nil(), Ulid::nil(), jsonld.clone());
    write.first().unwrap();
    let missing = event(Event::Metadata(MetadataEvent::Error {
        graph_iri: None,
        error: MetadataError::HandleMissing,
    }));
    let refused = write.next(missing);
    assert!(untagged_without_evaluator(
        refused.as_ref().unwrap_err(),
        &jsonld
    ));
    let status = submission_verdict(refused.map(|_| unreachable!()), Ulid::nil(), &jsonld);
    assert_eq!(status, Ok(not_profiled_status(Ulid::nil())));
}

#[test]
fn builtin_evaluates_shapes() {
    let mut check = ProfileAssessOperation::against(None, CRATE_PROFILE_IRI, crate_with_tag(None));
    check.stamp(42);
    let Ok(Next::Call(IoCall::Effect(effect))) = check.first() else {
        panic!("expected the Profile check");
    };
    assert!(matches!(
        *effect,
        Effect::Metadata(MetadataEffect::CheckProfile { .. })
    ));
    let report = ProfileShaclReport {
        results: vec![result(
            "MinCountConstraintComponent",
            "Violation",
            Some("name"),
        )],
        structural: vec![craqle::CrateViolation {
            code: "missing_root_data_entity",
            message: "missing root".to_string(),
            pointer: String::new(),
            entity_id: None,
        }],
    };
    let answer = event(Event::Metadata(MetadataEvent::ProfileChecked {
        report: Ok(Box::new(report)),
    }));
    let Ok(Next::Done(preview)) = check.next(answer) else {
        panic!("expected the verdict");
    };
    assert_eq!(preview.status.validated_at_ms, Some(42));
    let status = profile_verdict(preview);
    assert_eq!(status.state, ProfileValidationState::Invalid);
    assert_eq!(status.findings.len(), 2);
}

#[test]
fn registered_uses_cache() {
    // A cached revision skips the fetch; a miss fetches the Profile and keeps its shapes.
    let mut profile = digest_record();
    let profile_id = profile_id();
    profile.document_id = profile_id;
    profile.graph_iri = MetadataRegistryRecord::graph_iri_for(profile_id);
    let iri = profile_public_iri(profile_id);
    let start = || {
        let mut check = ProfileAssessOperation::preview(None, None, crate_with_tag(Some(&iri)));
        assert!(matches!(check.first(), Ok(Next::Call(IoCall::Child(_)))));
        let cached = check.next(child(Ok::<_, StorageReadError>(Some(profile.clone()))));
        let Ok(Next::Call(IoCall::Effect(effect))) = cached else {
            panic!("expected the cache lookup");
        };
        assert_eq!(
            *effect,
            Effect::Metadata(MetadataEffect::CachedShapes {
                profile_id,
                revision: profile.last_event_id,
            })
        );
        check
    };
    let mut hit = start();
    let shapes = event(Event::Metadata(MetadataEvent::ProfileShapes {
        shapes: Some(vec!["shape".to_string()]),
    }));
    assert!(matches!(
        hit.next(shapes),
        Ok(Next::Call(IoCall::Effect(effect))) if matches!(*effect, Effect::Metadata(MetadataEffect::CheckProfile { .. }))
    ));
    let mut miss = start();
    let none = event(Event::Metadata(MetadataEvent::ProfileShapes {
        shapes: None,
    }));
    assert!(matches!(miss.next(none), Ok(Next::Call(IoCall::Child(_)))));
    let refused = child(Err::<ExportMetadataResult, _>(
        MetadataReadError::Unavailable,
    ));
    let Err(MetadataError::ProfileValidation(findings)) = miss.next(refused) else {
        panic!("expected the unavailable Profile");
    };
    assert_eq!(findings[0].code, "profile_unavailable");
}

// An address that can never name a Profile gets its own code: waiting does not help it.
#[test]
fn foreign_profile_refused() {
    let tag = crate_with_tag(Some("https://example.test/profile"));
    let mut check = ProfileAssessOperation::preview(None, None, tag);
    let Err(MetadataError::ProfileValidation(findings)) = check.first() else {
        panic!("expected the refusal");
    };
    assert_eq!(findings[0].code, "profile_iri_invalid");
}

#[test]
fn private_profile_unregistered() {
    let mut profile = digest_record();
    profile.public = false;
    profile.document_id = profile_id();
    profile.graph_iri = MetadataRegistryRecord::graph_iri_for(profile_id());
    let iri = profile_public_iri(profile_id());
    let mut check = ProfileAssessOperation::preview(None, None, crate_with_tag(Some(&iri)));
    check.first().unwrap();
    let Err(MetadataError::ProfileValidation(findings)) =
        check.next(child(Ok::<_, StorageReadError>(Some(profile))))
    else {
        panic!("expected the refusal");
    };
    assert_eq!(findings[0].code, "profile_not_registered");
}

#[test]
fn revalidate_fences_revision() {
    let record = digest_record();
    let mut status = not_profiled_status(record.document_id);
    status.dataset_digest = Some([9; 32]);
    let commit = || RevalidateCommitOperation {
        document_id: record.document_id,
        merged: None,
        digest: Some([9; 32]),
        status: status.clone(),
        stage: CommitStage::Fence,
    };
    let mut gone = commit();
    assert_eq!(gone.transaction(), TransactionMode::Write);
    gone.first().unwrap();
    assert_eq!(
        gone.next(IoResult::Values(vec![None])),
        Err(revision_changed())
    );

    let mut moved = commit();
    moved.first().unwrap();
    let row = Some(postcard::to_allocvec(&record).unwrap().into());
    let Ok(Next::Call(IoCall::Read(_))) = moved.next(IoResult::Values(vec![row])) else {
        panic!("expected the raw revision read");
    };
}

fn profile_id() -> Ulid {
    let handle = PlacementHandle::new(1).unwrap();
    MetaResourceId::from_parts(2, handle, BucketId::new(1).unwrap(), 2)
        .unwrap()
        .as_ulid()
}

#[test]
fn spec_tags_ignored() {
    for version in ["1.2", "1.3"] {
        let specification = format!("https://w3id.org/ro/crate/{version}");
        let document = serde_json::json!({
            "@context": format!("{specification}/context"),
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": specification},
                    "about": {"@id": "https://example.test/dataset"}
                },
                {
                    "@id": "https://example.test/dataset",
                    "@type": "Dataset",
                    "name": "Versioned crate",
                    "description": "Specification IRIs are not Profiles",
                    "datePublished": "2026-08-19",
                    "conformsTo": [
                        {"@id": specification},
                        {"@id": "https://w3id.org/ro/wfrun/workflow/0.5"}
                    ]
                }
            ]
        })
        .to_string();
        assert!(CrateRoot::read(&document).unwrap().tags.is_empty());
    }
}

#[test]
fn builtin_tag_resolves() {
    // The built-in Profile must survive the specification-marker filter.
    let document = crate_with_tag(Some(CRATE_PROFILE_IRI));
    let root = CrateRoot::read(&document).unwrap();
    assert_eq!(
        single_profile_tag(root.tags).unwrap().as_deref(),
        Some(CRATE_PROFILE_IRI)
    );
    assert!(builtin_shapes(CRATE_PROFILE_IRI).is_some());
}
