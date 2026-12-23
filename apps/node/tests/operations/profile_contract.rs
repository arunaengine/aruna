//! Tests RO-Crate profile validation on create, replace and preview, including group profiles.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::{Arc, LazyLock};

use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, EVENT_LOG_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::metadata::ProfileValidationStatus;
use aruna_core::metadata::api::{CreateDocumentPayload, UpdateDocumentMutation};
use aruna_core::metadata::protocol::MetadataReadError;
use aruna_core::metadata::{
    CRATE_PROFILE_IRI, INVENIO_PROFILE_IRI, MetadataEffect, MetadataError, MetadataEvent,
    ProfileValidationSeverity, ProfileValidationState, ZENODO_PROFILE_IRI,
};
use aruna_core::storage_entries::event_log_prefix;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::StructuredId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentError, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::forward::profile_export::ProfileLocalOperation;
use aruna_ops_data::metadata::forward::read::admits_profile_peer;
use aruna_ops_data::metadata::forward::route_create::RouteCreateOperation;
use aruna_ops_data::metadata::forward::write::MetadataWriteError;
use aruna_ops_data::metadata::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, RevalidateOperation, StoredStatusOperation,
    ValidationStatusOperation, profile_public_iri, profile_verdict,
};
use aruna_ops_data::metadata::update_document::{
    UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation,
};
use aruna_ops_data::metadata::update_entry::UpdateEntryOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::metadata::process_materialization_batch;
use aruna_test_harness::projection::drain_projection_queue;
use byteview::ByteView;
use serde_json::json;
use tempfile::TempDir;
use ulid::Ulid;

fn local_node(context: &DriverContext) -> Option<aruna_core::id::NodeId> {
    context.net_handle.as_ref().map(|net| net.node_id())
}

async fn preview_submission(
    context: &DriverContext,
    group_id: Option<Ulid>,
    jsonld: &str,
) -> Result<MetadataProfilePreview, MetadataError> {
    let preview =
        ProfileAssessOperation::preview(local_node(context), group_id, jsonld.to_string());
    drive(preview, context).await
}

async fn check_profile(
    context: &DriverContext,
    iri: &str,
    jsonld: &str,
) -> Result<ProfileValidationStatus, MetadataError> {
    let check = ProfileAssessOperation::against(local_node(context), iri, jsonld.to_string());
    drive(check, context).await.map(profile_verdict)
}

/// The node of [`build_context`], which has no network handle to tell it.
fn accepting_node() -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[77u8; 32]).public()
}

async fn load_validation_status(
    context: &DriverContext,
    document_id: Ulid,
) -> Result<Option<ProfileValidationStatus>, MetadataError> {
    let status = StoredStatusOperation::new(document_id, Some(accepting_node()));
    drive(status, context).await
}

async fn current_validation_status(
    context: &DriverContext,
    record: &MetadataRegistryRecord,
) -> Result<ProfileValidationStatus, MetadataError> {
    let status = ValidationStatusOperation::new(Some(accepting_node()), record.clone());
    drive(status, context).await
}

async fn revalidate_current(
    context: &DriverContext,
    record: &MetadataRegistryRecord,
) -> Result<ProfileValidationStatus, MetadataError> {
    let revalidate = RevalidateOperation::new(local_node(context), record.clone());
    drive(revalidate, context).await
}

static PROFILE_TEST_LOCK: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

struct TestContext {
    _test_lock: tokio::sync::OwnedMutexGuard<()>,
    _metadata_dir: TempDir,
    actor: Actor,
    config: RealmConfigDocument,
    context: Arc<DriverContext>,
}

#[tokio::test]
async fn tagged_create_retryable() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, profile_revision) = register_profile(&test, group_id, minimum_shape()).await?;
    let document_id = mint(&test, group_id, "datasets/tagged-create")?;
    let tag = profile_public_iri(profile_id);

    let error = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/tagged-create",
        crate_json(document_id, Some(&tag), false, true),
    )
    .await
    .expect_err("missing identifier must be rejected");
    let CreateDocumentError::MetadataError(MetadataError::ProfileValidation(findings)) = error
    else {
        panic!("expected a structured Profile rejection");
    };
    assert!(findings.iter().any(|finding| {
        finding.rule == "http://www.w3.org/ns/shacl#minCount"
            && finding.profile_revision == Some(profile_revision.to_string())
    }));
    assert_eq!(event_count(&test, document_id).await?, 0);

    let created = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/tagged-create",
        crate_json(document_id, Some(&tag), true, true),
    )
    .await?;
    assert_eq!(event_count(&test, document_id).await?, 1);
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("create commits status atomically");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.dataset_revision, created.event_id);
    assert_eq!(status.profile_id, Some(profile_id));
    assert_eq!(status.profile_revision, Some(profile_revision.to_string()));

    let removable_id = mint(&test, group_id, "datasets/removable-tag")?;
    create_crate(
        &test,
        group_id,
        removable_id,
        "datasets/removable-tag",
        crate_json(removable_id, Some(&tag), false, true),
    )
    .await
    .expect_err("tagged invalid create must fail");
    create_crate(
        &test,
        group_id,
        removable_id,
        "datasets/removable-tag",
        crate_json(removable_id, None, false, true),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn validator_fails_closed() -> Result<(), Box<dyn std::error::Error>> {
    let unavailable = build_context(true).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&unavailable, group_id, minimum_shape()).await?;
    let document_id = mint(&unavailable, group_id, "datasets/unavailable")?;
    let tag = profile_public_iri(profile_id);
    let error = create_crate(
        &unavailable,
        group_id,
        document_id,
        "datasets/unavailable",
        crate_json(document_id, Some(&tag), true, true),
    )
    .await
    .expect_err("tagged write must fail when the evaluator is unavailable");
    assert_profile_code(error, "validator_unavailable");
    assert_eq!(event_count(&unavailable, document_id).await?, 0);
    create_crate(
        &unavailable,
        group_id,
        document_id,
        "datasets/unavailable",
        crate_json(document_id, None, true, true),
    )
    .await?;

    let external_id = mint(&unavailable, group_id, "datasets/external-profile")?;
    let external = create_crate(
        &unavailable,
        group_id,
        external_id,
        "datasets/external-profile",
        crate_json(
            external_id,
            Some("https://example.org/profiles/external"),
            true,
            true,
        ),
    )
    .await
    .expect_err("unregistered external Profile must fail closed");
    assert_profile_code(external, "profile_not_registered");
    assert_eq!(event_count(&unavailable, external_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn constraint_rejects_atomically() -> Result<(), Box<dyn std::error::Error>> {
    // SHACL-SPARQL is outside craqle's Core subset and must fail closed.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, revision) = register_profile(
        &test,
        group_id,
        r#"
          @prefix sh: <http://www.w3.org/ns/shacl#> .
          @prefix schema: <http://schema.org/> .
          <urn:test:unsupported> a sh:NodeShape ;
            sh:targetClass schema:Dataset ;
            sh:sparql [ sh:select "SELECT $this WHERE { $this a ?type }" ] .
        "#,
    )
    .await?;
    let document_id = mint(&test, group_id, "datasets/unsupported")?;
    let error = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/unsupported",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await
    .expect_err("unsupported registered constraint must fail closed");
    let CreateDocumentError::MetadataError(MetadataError::ProfileValidation(findings)) = error
    else {
        panic!("expected structured Profile validation findings");
    };
    assert!(
        findings.iter().any(|finding| {
            finding.code == "unsupported_constraint"
                && finding.rule == "http://www.w3.org/ns/shacl#SPARQLConstraintComponent"
                && finding.profile_revision == Some(revision.to_string())
        }),
        "{findings:#?}"
    );
    assert_eq!(event_count(&test, document_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn enforces_core_constraints() -> Result<(), Box<dyn std::error::Error>> {
    // sh:minLength and sh:or were unsupported before craqle owned evaluation.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, revision) = register_profile(
        &test,
        group_id,
        r#"
          @prefix sh: <http://www.w3.org/ns/shacl#> .
          @prefix schema: <http://schema.org/> .
          <urn:test:core> a sh:NodeShape ;
            sh:targetClass schema:Dataset ;
            sh:property [ sh:path schema:identifier ; sh:minLength 64 ] ;
            sh:or (
              [ sh:path schema:creator ; sh:minCount 1 ]
              [ sh:path schema:publisher ; sh:minCount 1 ]
            ) .
        "#,
    )
    .await?;
    let document_id = mint(&test, group_id, "datasets/core")?;
    let error = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/core",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await
    .expect_err("a short identifier and a missing alternative must be rejected");
    let CreateDocumentError::MetadataError(MetadataError::ProfileValidation(findings)) = error
    else {
        panic!("expected structured Profile validation findings");
    };
    assert!(
        findings
            .iter()
            .all(|finding| finding.code == "constraint_violation"
                && finding.profile_revision == Some(revision.to_string())),
        "{findings:#?}"
    );
    for rule in [
        "http://www.w3.org/ns/shacl#minLength",
        "http://www.w3.org/ns/shacl#or",
    ] {
        assert!(
            findings.iter().any(|finding| finding.rule == rule),
            "{rule} missing in {findings:#?}"
        );
    }
    assert_eq!(event_count(&test, document_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn warning_severity_accepts() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(
        &test,
        group_id,
        r#"
          @prefix sh: <http://www.w3.org/ns/shacl#> .
          @prefix schema: <http://schema.org/> .
          <urn:test:advisory> a sh:NodeShape ;
            sh:targetClass schema:Dataset ;
            sh:property [ sh:path schema:citation ; sh:minCount 1 ; sh:severity sh:Warning ] .
        "#,
    )
    .await?;
    let document_id = mint(&test, group_id, "datasets/advisory")?;
    create_crate(
        &test,
        group_id,
        document_id,
        "datasets/advisory",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await?;
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("status is durable");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.findings.len(), 1, "{:#?}", status.findings);
    assert_eq!(
        status.findings[0].severity,
        ProfileValidationSeverity::Warning
    );
    Ok(())
}

#[tokio::test]
async fn spans_crate_versions() -> Result<(), Box<dyn std::error::Error>> {
    // A policy is compiled per detected RO-Crate version, not per profile.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    let tag = profile_public_iri(profile_id);
    for version in ["1.2", "1.3"] {
        let path = format!("datasets/version-{version}");
        let document_id = mint(&test, group_id, &path)?;
        let invalid = create_crate(
            &test,
            group_id,
            document_id,
            &path,
            versioned_crate(document_id, &tag, version, false),
        )
        .await
        .expect_err("the missing identifier must be rejected for every version");
        assert_profile_code(invalid, "constraint_violation");
        create_crate(
            &test,
            group_id,
            document_id,
            &path,
            versioned_crate(document_id, &tag, version, true),
        )
        .await?;
        let status = load_validation_status(test.context.as_ref(), document_id)
            .await?
            .expect("status is durable");
        assert_eq!(status.state, ProfileValidationState::Valid);
    }
    Ok(())
}

#[tokio::test]
async fn preview_stores_nothing() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, revision) = register_profile(&test, group_id, minimum_shape()).await?;
    let draft_id = mint(&test, group_id, "datasets/draft")?;
    let tag = profile_public_iri(profile_id);

    let rejected = preview_submission(
        test.context.as_ref(),
        Some(group_id),
        &crate_json(draft_id, Some(&tag), false, true),
    )
    .await?;
    assert!(!rejected.accepted());
    assert_eq!(rejected.status.state, ProfileValidationState::Invalid);
    assert!(rejected.structural_violations.is_empty());
    assert!(
        rejected.status.findings.iter().any(|finding| {
            finding.rule == "http://www.w3.org/ns/shacl#minCount"
                && finding.focus_node.as_deref() == Some("./")
                && finding.profile_revision == Some(revision.to_string())
        }),
        "{:#?}",
        rejected.status.findings
    );

    let accepted = preview_submission(
        test.context.as_ref(),
        Some(group_id),
        &crate_json(draft_id, Some(&tag), true, true),
    )
    .await?;
    assert!(accepted.accepted());
    assert_eq!(accepted.status.state, ProfileValidationState::Valid);

    assert!(!graph_exists(&test, draft_id).await?);
    assert_eq!(event_count(&test, draft_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn builtin_profile_enforced() -> Result<(), Box<dyn std::error::Error>> {
    // The Process Run Crate profile validates without any realm document.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let document_id = mint(&test, group_id, "datasets/run")?;

    let rejected = preview_submission(
        test.context.as_ref(),
        Some(group_id),
        &run_crate_json(document_id, false),
    )
    .await?;
    assert!(!rejected.accepted());
    assert_eq!(rejected.status.state, ProfileValidationState::Invalid);
    assert_eq!(rejected.status.profile_id, None);
    assert_eq!(
        rejected.status.profile_iri.as_deref(),
        Some(CRATE_PROFILE_IRI)
    );
    assert_eq!(rejected.status.profile_revision.as_deref(), Some("builtin"));
    assert!(
        rejected.status.findings.iter().any(|finding| {
            finding.path.as_deref() == Some("http://schema.org/instrument")
                && finding.severity == ProfileValidationSeverity::Violation
        }),
        "{:#?}",
        rejected.status.findings
    );

    let refused = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/run",
        run_crate_json(document_id, false),
    )
    .await
    .expect_err("a run crate without an instrument must be refused");
    assert_profile_code(refused, "constraint_violation");
    assert_eq!(event_count(&test, document_id).await?, 0);

    let accepted = preview_submission(
        test.context.as_ref(),
        Some(group_id),
        &run_crate_json(document_id, true),
    )
    .await?;
    assert!(accepted.accepted(), "{:#?}", accepted.status.findings);
    assert!(
        accepted.status.findings.iter().any(|finding| {
            finding.path.as_deref() == Some("http://schema.org/softwareVersion")
                && finding.severity == ProfileValidationSeverity::Warning
        }),
        "{:#?}",
        accepted.status.findings
    );

    create_crate(
        &test,
        group_id,
        document_id,
        "datasets/run",
        run_crate_json(document_id, true),
    )
    .await?;
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("a built-in verdict is durable");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.profile_revision.as_deref(), Some("builtin"));
    Ok(())
}

#[tokio::test]
async fn repository_profiles_checked() -> Result<(), Box<dyn std::error::Error>> {
    // Repository requirements are built in and apply to a crate that does not name them.
    let test = build_context(false).await?;
    let document_id = Ulid::generate();
    let creators = "(<http://schema.org/author> | <http://schema.org/creator>)";
    let bare = repository_crate(document_id, json!([]), None);
    let status = check_profile(test.context.as_ref(), ZENODO_PROFILE_IRI, &bare).await?;
    assert_eq!(status.state, ProfileValidationState::Invalid);
    assert_eq!(status.profile_revision.as_deref(), Some("builtin"));
    let paths = |status: &aruna_core::metadata::ProfileValidationStatus| {
        status
            .findings
            .iter()
            .map(|finding| {
                assert_eq!(finding.focus_node.as_deref(), Some("./"));
                (finding.path.clone().unwrap_or_default(), finding.severity)
            })
            .collect::<Vec<_>>()
    };
    let found = paths(&status);
    assert!(found.contains(&(creators.to_string(), ProfileValidationSeverity::Violation)));
    assert!(found.contains(&(
        "http://schema.org/license".to_string(),
        ProfileValidationSeverity::Warning
    )));
    assert!(!found.iter().any(|(path, _)| path.contains("publisher")));

    // A person needs a name or family name, an organization a name.
    let named = json!([
        {"@id": "#ada", "@type": "Person", "familyName": "Lovelace"},
        {"@id": "#lab", "@type": "Organization", "name": "Lab"}
    ]);
    let crate_json = repository_crate(document_id, named, None);
    let zenodo = check_profile(test.context.as_ref(), ZENODO_PROFILE_IRI, &crate_json).await?;
    assert_eq!(
        zenodo.state,
        ProfileValidationState::Valid,
        "{:#?}",
        zenodo.findings
    );
    let unnamed = json!([{"@id": "#lab", "@type": "Organization", "familyName": "Lab"}]);
    let crate_json = repository_crate(document_id, unnamed, None);
    let refused = check_profile(test.context.as_ref(), ZENODO_PROFILE_IRI, &crate_json).await?;
    assert!(
        paths(&refused).contains(&(creators.to_string(), ProfileValidationSeverity::Violation)),
        "{:#?}",
        refused.findings
    );

    // InvenioRDM also needs a publisher, as text or a named entity.
    let person = json!([{"@id": "#ada", "@type": "Person", "name": "Ada Lovelace"}]);
    let crate_json = repository_crate(document_id, person.clone(), None);
    let invenio = check_profile(test.context.as_ref(), INVENIO_PROFILE_IRI, &crate_json).await?;
    assert_eq!(invenio.state, ProfileValidationState::Invalid);
    assert!(paths(&invenio).contains(&(
        "http://schema.org/publisher".to_string(),
        ProfileValidationSeverity::Violation
    )));
    for publisher in [json!("Example Press"), json!({"@id": "#press"})] {
        let crate_json = repository_crate(document_id, person.clone(), Some(publisher));
        let status = check_profile(test.context.as_ref(), INVENIO_PROFILE_IRI, &crate_json).await?;
        assert_eq!(
            status.state,
            ProfileValidationState::Valid,
            "{:#?}",
            status.findings
        );
    }
    let nameless = Some(json!({"@id": "https://ror.org/000000000"}));
    let crate_json = repository_crate(document_id, person.clone(), nameless);
    let status = check_profile(test.context.as_ref(), INVENIO_PROFILE_IRI, &crate_json).await?;
    assert_eq!(status.state, ProfileValidationState::Invalid);

    // A crate the node would refuse to store fails the check with its structural violations.
    let mut document: serde_json::Value =
        serde_json::from_str(&repository_crate(document_id, person.clone(), None))?;
    document["@graph"][1]
        .as_object_mut()
        .ok_or("root is no object")?
        .remove("description");
    let status = check_profile(
        test.context.as_ref(),
        ZENODO_PROFILE_IRI,
        &document.to_string(),
    )
    .await?;
    assert_eq!(status.state, ProfileValidationState::Invalid);
    assert!(
        status
            .findings
            .iter()
            .any(|finding| finding.rule == "structural"
                && finding.severity == ProfileValidationSeverity::Violation),
        "{:#?}",
        status.findings
    );

    // Values the record mapping would drop are refused: lists, typed and language-tagged text.
    let tagged = json!([{"@id": "#ada", "@type": "Person",
        "name": {"@value": "Ada", "@language": "en"}}]);
    let crate_json = repository_crate(document_id, tagged, None);
    let refused = check_profile(test.context.as_ref(), ZENODO_PROFILE_IRI, &crate_json).await?;
    assert!(
        paths(&refused).contains(&(creators.to_string(), ProfileValidationSeverity::Violation))
    );
    for (property, value) in [
        ("name", json!(["One", "Two"])),
        (
            "datePublished",
            json!({"@value": "2026", "@type": "http://www.w3.org/2001/XMLSchema#gYear"}),
        ),
    ] {
        let mut document: serde_json::Value =
            serde_json::from_str(&repository_crate(document_id, person.clone(), None))?;
        document["@graph"][1][property] = value;
        let status = check_profile(
            test.context.as_ref(),
            ZENODO_PROFILE_IRI,
            &document.to_string(),
        )
        .await?;
        assert!(
            paths(&status).contains(&(
                format!("http://schema.org/{property}"),
                ProfileValidationSeverity::Violation
            )),
            "{property}: {:#?}",
            status.findings
        );
    }
    assert!(!graph_exists(&test, document_id).await?);
    Ok(())
}

/// A crate without a license whose root names `authors` and an optional `publisher`.
fn repository_crate(
    document_id: Ulid,
    authors: serde_json::Value,
    publisher: Option<serde_json::Value>,
) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let references = authors
        .as_array()
        .into_iter()
        .flatten()
        .map(|author| json!({"@id": author["@id"]}))
        .collect::<Vec<_>>();
    let mut root = json!({
        "@id": graph_iri, "@type": "Dataset", "name": "Repository fixture",
        "description": "Requirement profile fixture", "datePublished": "2026-09-01"
    });
    if !references.is_empty() {
        root["author"] = json!(references);
    }
    if let Some(publisher) = publisher {
        root["publisher"] = publisher;
    }
    let mut graph = vec![
        json!({
            "@id": "ro-crate-metadata.json", "@type": "CreativeWork",
            "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": graph_iri}
        }),
        root,
        json!({"@id": "#press", "@type": "Organization", "name": "Example Press"}),
    ];
    graph.extend(authors.as_array().cloned().unwrap_or_default());
    json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": graph}).to_string()
}

#[tokio::test]
async fn preview_reports_structural() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let draft_id = mint(&test, group_id, "datasets/structural")?;
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            draft_id,
        );
    let jsonld = json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph_iri}
            },
            {"@id": graph_iri, "@type": "Dataset", "name": "No description"}
        ]
    })
    .to_string();
    let preview = preview_submission(test.context.as_ref(), Some(group_id), &jsonld).await?;
    assert!(!preview.accepted());
    assert_eq!(preview.status.state, ProfileValidationState::NotProfiled);
    assert!(
        !preview.structural_violations.is_empty(),
        "an incomplete root data entity must be reported"
    );
    Ok(())
}

#[tokio::test]
async fn create_refuses_structural() -> Result<(), Box<dyn std::error::Error>> {
    // The write must refuse exactly what preview_reports_structural reports.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let document_id = mint(&test, group_id, "datasets/structural-write")?;
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let jsonld = json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph_iri}
            },
            {"@id": graph_iri, "@type": "Dataset", "name": "No description"}
        ]
    })
    .to_string();
    let error = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/structural-write",
        jsonld,
    )
    .await
    .expect_err("an incomplete root data entity must be rejected");
    let CreateDocumentError::MetadataError(MetadataError::Validation(violations)) = error else {
        panic!("expected structural violations");
    };
    assert!(!violations.is_empty());
    assert_eq!(event_count(&test, document_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn binds_untargeted_root() -> Result<(), Box<dyn std::error::Error>> {
    // Portal Profiles leave root shapes untargeted, with or without a crate base.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    for (suffix, shapes) in [("based", portal_shape(true)), ("bare", portal_shape(false))] {
        let (profile_id, _) = register_profile(&test, group_id, &shapes).await?;
        let tag = profile_public_iri(profile_id);
        let path = format!("datasets/portal-{suffix}");
        let document_id = mint(&test, group_id, &path)?;
        let preview = preview_submission(
            test.context.as_ref(),
            Some(group_id),
            &portal_crate(document_id, &tag, false),
        )
        .await?;
        assert!(!preview.accepted());
        assert!(
            preview.status.findings.iter().any(|finding| {
                finding.rule == "http://www.w3.org/ns/shacl#minCount"
                    && finding.focus_node.as_deref() == Some("./")
            }),
            "{suffix}: {:#?}",
            preview.status.findings
        );
        let complete = preview_submission(
            test.context.as_ref(),
            Some(group_id),
            &portal_crate(document_id, &tag, true),
        )
        .await?;
        assert!(complete.accepted(), "{suffix}: {:#?}", complete.status);
    }
    Ok(())
}

#[tokio::test]
async fn rejects_crate_local() -> Result<(), Box<dyn std::error::Error>> {
    // Craqle stores non-root crate ids in relative form its compiler rejects.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(
        &test,
        group_id,
        r#"
          @prefix sh: <http://www.w3.org/ns/shacl#> .
          @prefix schema: <http://schema.org/> .
          @base <arcp://name,aruna-portal/crate/> .
          <urn:test:local> a sh:NodeShape ;
            sh:property [ sh:path schema:hasPart ; sh:hasValue <#person-1> ] .
        "#,
    )
    .await?;
    let tag = profile_public_iri(profile_id);
    let document_id = mint(&test, group_id, "datasets/crate-local")?;
    let preview = preview_submission(
        test.context.as_ref(),
        Some(group_id),
        &portal_crate(document_id, &tag, true),
    )
    .await?;
    assert!(!preview.accepted());
    assert!(
        preview.status.findings.iter().any(|finding| {
            finding.code == "unsupported_constraint" && finding.rule == "crate_local_reference"
        }),
        "{:#?}",
        preview.status.findings
    );
    Ok(())
}

#[tokio::test]
async fn invalid_replace_retryable() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    let document_id = mint(&test, group_id, "datasets/replace")?;
    let created = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/replace",
        crate_json(document_id, None, true, true),
    )
    .await?;
    drain_projection_queue(test.context.as_ref()).await?;
    // A replace plans its batch against the local graph, so it must be applied.
    process_materialization_batch(test.context.as_ref()).await?;
    let tag = profile_public_iri(profile_id);

    let error = drive(
        UpdateEntryOperation::new(
            UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: test.actor.clone(),
                group_id,
                document_id,
                public: Some(true),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: crate_json(document_id, Some(&tag), false, true),
                },
                expected_revision: None,
            }),
            test.context
                .as_ref()
                .net_handle
                .as_ref()
                .map(|net| net.node_id()),
        ),
        test.context.as_ref(),
    )
    .await
    .expect_err("invalid replacement must fail before commit");
    assert!(matches!(
        error,
        UpdateDocumentError::MetadataError(MetadataError::ProfileValidation(_))
    ));
    assert_eq!(event_count(&test, document_id).await?, 1);
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("original status remains");
    assert_eq!(status.dataset_revision, created.event_id);

    let updated = drive(
        UpdateEntryOperation::new(
            UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: test.actor.clone(),
                group_id,
                document_id,
                public: Some(true),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: crate_json(document_id, Some(&tag), true, true),
                },
                expected_revision: None,
            }),
            test.context
                .as_ref()
                .net_handle
                .as_ref()
                .map(|net| net.node_id()),
        ),
        test.context.as_ref(),
    )
    .await?;
    assert_eq!(event_count(&test, document_id).await?, 2);
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("replacement commits status");
    assert_eq!(status.dataset_revision, updated.last_event_id);
    Ok(())
}

#[tokio::test]
async fn rejects_graph_alias() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    let document_id = mint(&test, group_id, "datasets/graph-alias")?;
    let tag =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            profile_id,
        );
    let error = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/graph-alias",
        crate_json(document_id, Some(&tag), true, true),
    )
    .await
    .expect_err("the graph IRI is not a Profile PID");
    assert_profile_code(error, "profile_not_registered");
    Ok(())
}

#[tokio::test]
async fn rejects_private_profile() -> Result<(), Box<dyn std::error::Error>> {
    // The Dataset lives in a second group, so only the foreign-group rule
    // can refuse it.
    let test = build_context(false).await?;
    let owner_group = Ulid::generate();
    let other_group = Ulid::generate();
    let (profile_id, _) = register_profile(&test, owner_group, minimum_shape()).await?;
    seed_group(&test, other_group).await?;
    make_private(&test, owner_group, profile_id).await?;
    let document_id = mint(&test, other_group, "datasets/private-probe")?;

    let error = preview_submission(
        test.context.as_ref(),
        Some(other_group),
        &crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await
    .expect_err("a private Profile is not available to preview");
    let MetadataError::ProfileValidation(findings) = error else {
        panic!("expected structured Profile validation findings");
    };
    assert!(
        findings
            .iter()
            .any(|finding| finding.code == "profile_not_registered")
    );
    Ok(())
}

#[tokio::test]
async fn accepts_group_profile() -> Result<(), Box<dyn std::error::Error>> {
    // A group's own Profile validates its Datasets while it is not public.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    let revision = make_private(&test, group_id, profile_id).await?;
    let document_id = mint(&test, group_id, "datasets/group-profile")?;

    let created = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/group-profile",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await?;
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("an accepted create commits its status");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.profile_id, Some(profile_id));
    assert_eq!(status.profile_revision, Some(revision.to_string()));
    assert_eq!(status.dataset_revision, created.event_id);
    Ok(())
}

#[tokio::test]
async fn rejects_foreign_profile() -> Result<(), Box<dyn std::error::Error>> {
    // A private Profile of another group answers exactly as an unknown one.
    let test = build_context(false).await?;
    let owner_group = Ulid::generate();
    let other_group = Ulid::generate();
    let (profile_id, _) = register_profile(&test, owner_group, minimum_shape()).await?;
    seed_group(&test, other_group).await?;
    make_private(&test, owner_group, profile_id).await?;
    let document_id = mint(&test, other_group, "datasets/foreign-profile")?;

    let error = create_crate(
        &test,
        other_group,
        document_id,
        "datasets/foreign-profile",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await
    .expect_err("a foreign group's private Profile must not resolve");
    assert_profile_code(error, "profile_not_registered");
    assert_eq!(event_count(&test, document_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn public_crosses_groups() -> Result<(), Box<dyn std::error::Error>> {
    // Publishing a Profile keeps it usable by every group's Datasets.
    let test = build_context(false).await?;
    let owner_group = Ulid::generate();
    let other_group = Ulid::generate();
    let (profile_id, revision) = register_profile(&test, owner_group, minimum_shape()).await?;
    seed_group(&test, other_group).await?;
    let document_id = mint(&test, other_group, "datasets/public-profile")?;

    create_crate(
        &test,
        other_group,
        document_id,
        "datasets/public-profile",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await?;
    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("an accepted create commits its status");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.profile_revision, Some(revision.to_string()));
    Ok(())
}

#[tokio::test]
async fn preview_needs_group() -> Result<(), Box<dyn std::error::Error>> {
    // Without a group the preview resolves public Profiles only.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    make_private(&test, group_id, profile_id).await?;
    let draft_id = mint(&test, group_id, "datasets/preview-group")?;
    let jsonld = crate_json(draft_id, Some(&profile_public_iri(profile_id)), true, true);

    let error = preview_submission(test.context.as_ref(), None, &jsonld)
        .await
        .expect_err("a group Profile does not resolve without its group");
    let MetadataError::ProfileValidation(findings) = error else {
        panic!("expected structured Profile validation findings");
    };
    assert!(
        findings
            .iter()
            .any(|finding| finding.code == "profile_not_registered")
    );

    let preview = preview_submission(test.context.as_ref(), Some(group_id), &jsonld).await?;
    assert!(preview.accepted(), "{:#?}", preview.status);
    Ok(())
}

#[tokio::test]
async fn render_resolves_group() -> Result<(), Box<dyn std::error::Error>> {
    // Materialization has no caller at all, so the merged render reaches the
    // group's own Profile through the validation channel.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    make_private(&test, group_id, profile_id).await?;
    let document_id = mint(&test, group_id, "datasets/render-group")?;
    create_crate(
        &test,
        group_id,
        document_id,
        "datasets/render-group",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await?;
    drain_projection_queue(test.context.as_ref()).await?;
    process_materialization_batch(test.context.as_ref()).await?;

    let status = load_validation_status(test.context.as_ref(), document_id)
        .await?
        .expect("materialization writes a status");
    assert_eq!(status.state, ProfileValidationState::Valid);
    assert_eq!(status.profile_id, Some(profile_id));
    Ok(())
}

#[tokio::test]
async fn channel_refuses_datasets() -> Result<(), Box<dyn std::error::Error>> {
    // Serving `profiles/` and nothing else is the whole authorization of a
    // fetch that carries no caller.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    seed_group(&test, group_id).await?;
    let document_id = mint(&test, group_id, "datasets/not-a-profile")?;
    let created = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/not-a-profile",
        crate_json(document_id, None, true, true),
    )
    .await?;

    let refusal = drive(
        ProfileLocalOperation::new(
            test.actor.realm_id,
            document_id,
            created.record.last_event_id,
        ),
        test.context.as_ref(),
    )
    .await
    .expect_err("a Dataset is never served on the validation channel");
    assert_eq!(refusal, MetadataReadError::NotFound);
    Ok(())
}

#[test]
fn channel_refuses_devices() {
    // A device may vouch for its owner only, so it never joins a channel that
    // asserts no user.
    let realm_id = RealmId([53u8; 32]);
    let server = iroh::SecretKey::from_bytes(&[11u8; 32]).public();
    let device = iroh::SecretKey::from_bytes(&[12u8; 32]).public();
    let stranger = iroh::SecretKey::from_bytes(&[13u8; 32]).public();
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(server, RealmNodeKind::Server);
    config.ensure_node(
        device,
        RealmNodeKind::User {
            owner: UserId::local(Ulid::generate(), realm_id),
        },
    );

    assert!(admits_profile_peer(&config, server, realm_id));
    assert!(!admits_profile_peer(&config, device, realm_id));
    assert!(!admits_profile_peer(&config, stranger, realm_id));
    assert!(!admits_profile_peer(&config, server, RealmId([54u8; 32])));
}

#[tokio::test]
async fn channel_fences_revision() -> Result<(), Box<dyn std::error::Error>> {
    // A holder answers the exact revision the requester read, or nothing.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, revision) = register_profile(&test, group_id, minimum_shape()).await?;

    drive(
        ProfileLocalOperation::new(test.actor.realm_id, profile_id, revision),
        test.context.as_ref(),
    )
    .await
    .expect("the requested revision is served");
    let refusal = drive(
        ProfileLocalOperation::new(test.actor.realm_id, profile_id, Ulid::generate()),
        test.context.as_ref(),
    )
    .await
    .expect_err("a mismatched revision is refused");
    assert_eq!(refusal, MetadataReadError::Unavailable);
    Ok(())
}

#[tokio::test]
async fn cache_skips_refetch() -> Result<(), Box<dyn std::error::Error>> {
    // One fetch serves every validation of the same Profile revision.
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, _) = register_profile(&test, group_id, minimum_shape()).await?;
    let draft_id = mint(&test, group_id, "datasets/cache")?;
    let jsonld = crate_json(draft_id, Some(&profile_public_iri(profile_id)), true, true);
    let metadata = test
        .context
        .graph_handle
        .as_ref()
        .ok_or("graph handle is configured")?;

    let before = metadata.profile_loads();
    preview_submission(test.context.as_ref(), Some(group_id), &jsonld).await?;
    let after = metadata.profile_loads();
    preview_submission(test.context.as_ref(), Some(group_id), &jsonld).await?;

    assert_eq!(after, before + 1);
    assert_eq!(metadata.profile_loads(), after);
    Ok(())
}

async fn make_private(
    test: &TestContext,
    group_id: Ulid,
    profile_id: Ulid,
) -> Result<Ulid, Box<dyn std::error::Error>> {
    let updated = drive(
        UpdateEntryOperation::new(
            UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: test.actor.clone(),
                group_id,
                document_id: profile_id,
                public: Some(false),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: profile_json(profile_id, minimum_shape()),
                },
                expected_revision: None,
            }),
            test.context
                .as_ref()
                .net_handle
                .as_ref()
                .map(|net| net.node_id()),
        ),
        test.context.as_ref(),
    )
    .await?;
    Ok(updated.last_event_id)
}

#[tokio::test]
async fn revision_change_repins() -> Result<(), Box<dyn std::error::Error>> {
    let test = build_context(false).await?;
    let group_id = Ulid::generate();
    let (profile_id, original_revision) =
        register_profile(&test, group_id, minimum_shape()).await?;
    let document_id = mint(&test, group_id, "datasets/revalidate")?;
    let created = create_crate(
        &test,
        group_id,
        document_id,
        "datasets/revalidate",
        crate_json(
            document_id,
            Some(&profile_public_iri(profile_id)),
            true,
            true,
        ),
    )
    .await?;
    drain_projection_queue(test.context.as_ref()).await?;

    let updated_profile = drive(
        UpdateEntryOperation::new(
            UpdateDocumentOperation::new(UpdateDocumentConfig {
                actor: test.actor.clone(),
                group_id,
                document_id: profile_id,
                public: Some(true),
                mutation: UpdateDocumentMutation::ReplaceRoCrate {
                    jsonld: profile_json(profile_id, minimum_shape()),
                },
                expected_revision: None,
            }),
            test.context
                .as_ref()
                .net_handle
                .as_ref()
                .map(|net| net.node_id()),
        ),
        test.context.as_ref(),
    )
    .await?;
    assert_ne!(updated_profile.last_event_id, original_revision);

    let stale = current_validation_status(test.context.as_ref(), &created.record).await?;
    assert_eq!(stale.state, ProfileValidationState::Stale);
    assert_eq!(
        stale.stale_reason.as_deref(),
        Some("profile_revision_changed")
    );
    assert_eq!(stale.profile_revision, Some(original_revision.to_string()));

    let refreshed = revalidate_current(test.context.as_ref(), &created.record).await?;
    assert_eq!(refreshed.state, ProfileValidationState::Valid);
    assert_eq!(
        refreshed.profile_revision,
        Some(updated_profile.last_event_id.to_string())
    );
    assert_eq!(refreshed.dataset_revision, created.event_id);
    Ok(())
}

fn assert_profile_code(error: CreateDocumentError, code: &str) {
    let CreateDocumentError::MetadataError(MetadataError::ProfileValidation(findings)) = error
    else {
        panic!("expected structured Profile validation findings");
    };
    assert!(findings.iter().any(|finding| finding.code == code));
}

fn portal_shape(with_base: bool) -> String {
    let base = if with_base {
        "@base <arcp://name,aruna-portal/crate/> ."
    } else {
        ""
    };
    format!(
        r#"
          @prefix sh: <http://www.w3.org/ns/shacl#> .
          @prefix schema: <http://schema.org/> .
          {base}
          <urn:test:portal-root> a sh:NodeShape ;
            sh:property [ sh:path schema:identifier ; sh:minCount 1 ] .
        "#
    )
}

fn portal_crate(document_id: Ulid, tag: &str, complete: bool) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let mut root = json!({
        "@id": graph_iri,
        "@type": "Dataset",
        "name": "Portal Dataset",
        "description": "Portal profile fixture",
        "datePublished": "2026-08-22",
        "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
        "conformsTo": {"@id": tag}
    });
    let mut entries = vec![json!({
        "@id": "ro-crate-metadata.json",
        "@type": "CreativeWork",
        "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
        "about": {"@id": graph_iri}
    })];
    if complete {
        root["identifier"] = json!("portal-identifier");
        root["hasPart"] = json!({"@id": "#person-1"});
        entries.push(root);
        entries.push(json!({"@id": "#person-1", "@type": "Person", "name": "Ada"}));
    } else {
        entries.push(root);
    }
    json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": entries}).to_string()
}

fn versioned_crate(document_id: Ulid, tag: &str, version: &str, valid: bool) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let specification = format!("https://w3id.org/ro/crate/{version}");
    let mut root = json!({
        "@id": graph_iri,
        "@type": "Dataset",
        "name": "Versioned Dataset",
        "description": "Profile validation contract fixture",
        "datePublished": "2026-08-22",
        "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
        "conformsTo": {"@id": tag}
    });
    if valid {
        root["identifier"] = json!("dataset-identifier");
    }
    json!({
        "@context": format!("{specification}/context"),
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": specification},
                "about": {"@id": graph_iri}
            },
            root
        ]
    })
    .to_string()
}

async fn graph_exists(
    test: &TestContext,
    document_id: Ulid,
) -> Result<bool, Box<dyn std::error::Error>> {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    match aruna_runner::testing::send_metadata_effect(
        &test.context,
        MetadataEffect::ContainsGraph { graph_iri },
    )
    .await
    {
        Event::Metadata(MetadataEvent::ContainsGraphResult { exists, .. }) => Ok(exists),
        other => Err(format!("unexpected graph existence result: {other:?}").into()),
    }
}

async fn register_profile(
    test: &TestContext,
    group_id: Ulid,
    shapes: &str,
) -> Result<(Ulid, Ulid), Box<dyn std::error::Error>> {
    seed_group(test, group_id).await?;
    let path = format!("profiles/{}", Ulid::generate());
    let profile_id = mint(test, group_id, &path)?;
    let created = create_crate(
        test,
        group_id,
        profile_id,
        &path,
        profile_json(profile_id, shapes),
    )
    .await?;
    drain_projection_queue(test.context.as_ref()).await?;
    process_materialization_batch(test.context.as_ref()).await?;
    Ok((profile_id, created.event_id))
}

async fn seed_group(test: &TestContext, group_id: Ulid) -> Result<(), Box<dyn std::error::Error>> {
    let realm = RealmAuthorizationDocument::default_realm_doc(test.actor.realm_id);
    let auth = GroupAuthorizationDocument::default_group_doc(
        test.actor.user_id,
        test.actor.realm_id,
        group_id,
    );
    let group = Group {
        display_name: "profiles".to_string(),
        group_id,
        realm_id: test.actor.realm_id,
        roles: auth.roles.keys().copied().collect(),
        owner: test.actor.user_id,
    };
    let writes = vec![
        (
            AUTH_KEYSPACE,
            test.actor.realm_id.as_bytes().to_vec().into(),
            realm.to_bytes(&test.actor)?.into(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec().into(),
            auth.to_bytes(&test.actor)?.into(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec().into(),
            group.to_bytes(&test.actor)?.into(),
        ),
    ];
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected authorization seed: {other:?}").into()),
    }
}

fn profile_json(profile_id: Ulid, shapes: &str) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            profile_id,
        );
    json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph_iri}
            },
            {
                "@id": graph_iri,
                "@type": ["Dataset", "http://www.w3.org/ns/dx/prof/Profile"],
                "name": "Test Profile",
                "description": "Profile validation contract fixture",
                "datePublished": "2026-08-19",
                "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                "hasPart": {"@id": "#shapes"}
            },
            {
                "@id": "#shapes",
                "@type": "File",
                "name": "Profile shapes",
                "encodingFormat": "text/turtle",
                "text": shapes
            }
        ]
    })
    .to_string()
}

fn minimum_shape() -> &'static str {
    r#"
      @prefix sh: <http://www.w3.org/ns/shacl#> .
      @prefix schema: <http://schema.org/> .
      <urn:test:dataset> a sh:NodeShape ;
        sh:targetClass schema:Dataset ;
        sh:property [ sh:path schema:identifier ; sh:minCount 1 ] .
    "#
}

fn crate_json(document_id: Ulid, tag: Option<&str>, valid: bool, extra: bool) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let mut root = json!({
        "@id": graph_iri,
        "@type": "Dataset",
        "name": "Profile-gated Dataset",
        "description": "Profile validation contract fixture",
        "datePublished": "2026-08-19",
        "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
    });
    if let Some(tag) = tag {
        root["conformsTo"] = json!({"@id": tag});
    }
    if valid {
        root["identifier"] = json!("dataset-identifier");
    }
    if extra {
        root["keywords"] = json!(["open", "world"]);
    }
    json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph_iri}
            },
            root
        ]
    })
    .to_string()
}

/// A Process Run Crate the built-in Profile is meant to accept. `complete`
/// adds the instrument the profile requires.
fn run_crate_json(document_id: Ulid, complete: bool) -> String {
    let graph_iri =
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord::graph_iri_for(
            document_id,
        );
    let mut action = json!({
        "@id": "#run-1",
        "@type": "CreateAction",
        "name": "Variant calling",
        "description": "/usr/bin/tool --in in.txt",
        "startTime": "2026-08-19T09:00:00+00:00",
        "endTime": "2026-08-19T09:05:00+00:00",
        "agent": {"@id": "#agent-1"},
        "result": [{"@id": "s3://runs/out.txt"}],
        "actionStatus": {"@id": "http://schema.org/CompletedActionStatus"}
    });
    if complete {
        action["instrument"] = json!({"@id": "#software-1"});
    }
    json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph_iri}
            },
            {
                "@id": graph_iri,
                "@type": "Dataset",
                "name": "Variant calling",
                "description": "Call variants for sample one",
                "datePublished": "2026-08-19",
                "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                "hasPart": [{"@id": "s3://runs/out.txt"}],
                "mentions": {"@id": "#run-1"},
                "conformsTo": {"@id": CRATE_PROFILE_IRI}
            },
            action,
            {"@id": "#agent-1", "@type": "Person", "name": "Ada"},
            {
                "@id": "#software-1",
                "@type": "SoftwareApplication",
                "name": "tool",
                "url": "https://example.test/tool"
            },
            {"@id": "s3://runs/out.txt", "@type": "File", "name": "out.txt"}
        ]
    })
    .to_string()
}

async fn create_crate(
    test: &TestContext,
    group_id: Ulid,
    document_id: Ulid,
    path: &str,
    jsonld: String,
) -> Result<aruna_ops_data::metadata::create_document::CreateDocumentResult, CreateDocumentError> {
    match drive(
        RouteCreateOperation::new(
            CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
                actor: test.actor.clone(),
                group_id,
                document_id,
                document_path: path.to_string(),
                public: true,
                payload: CreateDocumentPayload::RoCrate { jsonld },
            }),
            test.context.net_handle.as_ref().map(|net| net.node_id()),
            None,
        ),
        &test.context,
    )
    .await
    {
        Ok(created) => Ok(created),
        Err(MetadataWriteError::Create(error)) => Err(error),
        Err(error) => Err(CreateDocumentError::MetadataError(MetadataError::Backend(
            error.to_string(),
        ))),
    }
}

fn mint(test: &TestContext, group_id: Ulid, path: &str) -> Result<Ulid, CreateDocumentError> {
    Ok(mint_local_document(
        &test.config,
        &test.actor,
        group_id,
        path,
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid())
}

async fn event_count(
    test: &TestContext,
    document_id: Ulid,
) -> Result<usize, Box<dyn std::error::Error>> {
    match test
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: EVENT_LOG_KEYSPACE,
            prefix: Some(event_log_prefix(document_id)),
            start: None,
            limit: 10,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => Ok(values.len()),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(format!("unexpected event-log read: {other:?}").into()),
    }
}

async fn build_context(
    validator_disabled: bool,
) -> Result<TestContext, Box<dyn std::error::Error>> {
    let test_lock = PROFILE_TEST_LOCK.clone().lock_owned().await;
    let metadata_dir = tempfile::tempdir()?;
    let storage = MemoryStorage::open();
    let realm_id = RealmId([77u8; 32]);
    let node_id = accepting_node();
    let graph = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default().with_validation_disabled(validator_disabled),
    )?;
    storage.install_metadata_indexes(metadata_dir.path());
    let actor = Actor {
        node_id,
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(*realm_id.as_bytes()),
            value: ByteView::from(config.to_bytes(&actor)?),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => return Err(format!("unexpected realm config write: {other:?}").into()),
    }
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    Ok(TestContext {
        _test_lock: test_lock,
        _metadata_dir: metadata_dir,
        actor,
        config,
        context,
    })
}
