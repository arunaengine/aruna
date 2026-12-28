//! Tests the metadata routes for documents, queries, references, RO-Crate and validation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::documents::*;
use super::query::*;
use super::references::*;
use super::rocrate::*;
use super::validation::*;
use crate::auth::{RealmAuth, UnrestrictedAuth};
use crate::error::{JsonBody, ServerError, ServerResult};
use crate::metadata::model::*;
use crate::metadata::*;
use crate::server::state::ServerState;
use crate::tests::metadata_fixtures::{
    create_test_document, drain_metadata_background, state_realm_nodes, test_realm_id, write_doc,
};
use crate::tests::metadata_state::{TestState, setup_network_state, setup_state};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_ops_data::metadata::api::read_types::ApiQueryMode;
use aruna_ops_data::metadata::api::realm_search::search_metadata as run_search_metadata;
use aruna_ops_data::metadata::api::search_types::MetadataSearchRequest;
use aruna_runner::driver::drive;
use aruna_runner::testing::installed_graph_handle;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use ulid::Ulid;

use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, GROUP_KEYSPACE,
    PATHS_INDEX_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::metadata::{
    GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord, MetadataDeleteRecord,
    MetadataLifecycleRecord,
};
use aruna_core::storage_entries::{materialization_status_entry, registry_delete_entries};
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendRef, BlobHeadKey, BlobVersion, BucketInfo, CurrentVersionPointer, HashIndex,
    VersionKey,
};
use aruna_core::task::{TaskEvent, TaskKey};
use aruna_ops_data::metadata::repository::write_document_lifecycle;
use aruna_runner::driver::DriverContext;
use aruna_storage::storage;
use aruna_test_harness::metadata::process_materialization_batch;
use aruna_test_harness::metadata::{process_graph_tombstones, prune_jobs_exist};
use aruna_test_harness::projection::drain_projection_queue;
use aruna_test_harness::projection::schedule_projection_drain;
use serde_json::json;
use std::collections::HashSet;
use std::time::SystemTime;

fn projected(response: MetadataRoCrateResponse) -> ProjectedRoCrateResponse {
    match response {
        MetadataRoCrateResponse::Projected(response) => response,
        MetadataRoCrateResponse::Raw(_) => panic!("expected projected RO-Crate response"),
    }
}

async fn write_status(state: &ServerState, status: &MaterializationStatusRecord) {
    let (key_space, key, value) = materialization_status_entry(status).unwrap();
    match state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected status write: {other:?}"),
    }
}

// Create and replace name the property names that they do not keep, and refuse invalid values
// before anything is stored.
#[tokio::test]
async fn left_out_named() {
    let test = setup_network_state().await;
    let dataset = |extra: serde_json::Value| {
        let mut root = json!({
            "@id": "urn:aruna-test:named", "@type": "Dataset", "name": "Runs",
            "description": "Runs", "datePublished": "2026-01-01",
            "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
        });
        let fields = extra.as_object().unwrap().clone();
        root.as_object_mut().unwrap().extend(fields);
        json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": "urn:aruna-test:named"}},
            root,
        ]})
    };
    let create = async |path: &str, rocrate| {
        create_metadata_document(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            JsonBody(CreateMetadataRequest::RoCrate(CreateRoCrateRequest {
                group_id: test.group_id.to_string(),
                path: path.to_string(),
                public: false,
                rocrate,
                message: None,
                storage_location: None,
            })),
        )
        .await
        .map(|(_, Json(created))| created.summary)
    };
    let invalid = json!({"name": {"@value": "Runs", "@language": "not a tag"}});
    let refused = create("datasets/invalid", dataset(invalid.clone())).await;
    assert!(matches!(refused, Err(ServerError::MetadataValidation(_))));
    let preview = async |rocrate| {
        let request = ProfilePreviewRequest {
            rocrate,
            group_id: None,
            public: false,
        };
        let preview = preview_profile_validation(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            JsonBody(request),
        );
        let (_, Json(answer)) = preview.await.unwrap();
        let codes = answer
            .structural_violations
            .into_iter()
            .map(|found| found.code);
        (answer.accepted, codes.collect::<Vec<_>>())
    };
    let (accepted, codes) = preview(dataset(invalid)).await;
    assert!(!accepted && codes.iter().any(|code| code == "invalid_language"));
    assert_eq!(preview(dataset(json!({}))).await, (true, Vec::new()));
    let known = create("datasets/known", dataset(json!({}))).await.unwrap();
    assert!(known.unknown_properties.is_none());
    let unknown = json!({"sampleBatch": "ab", "size": "1"});
    let created = create("datasets/unknown", dataset(unknown.clone())).await;
    let created = created.unwrap();
    let named = |summary: &MetadataDocumentSummary| {
        let unknown = summary.unknown_properties.as_ref().unwrap();
        (unknown.names.clone(), unknown.total)
    };
    assert_eq!(named(&created), (vec!["sampleBatch".to_string()], 1));
    // A dataset with such names can be saved again.
    crate::tests::metadata_fixtures::drain_metadata_background(&test.state).await;
    let replaced = replace_metadata_rocrate(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(created.document_id.clone()),
        JsonBody(ReplaceRoCrateRequest {
            rocrate: dataset(unknown),
            public: None,
            expected_revision: None,
            message: None,
        }),
    );
    let (_, Json(replaced)) = replaced.await.unwrap();
    assert_eq!(named(&replaced), named(&created));
}

#[tokio::test]
async fn public_routes_work() {
    let test = setup_network_state().await;

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/public-dataset".to_string(),
            name: "Public Dataset".to_string(),
            description: "Visible metadata".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();

    let document_id = created.summary.document_id.clone();

    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert!(listed.documents.is_empty());

    let fetched = get_metadata_document(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
    )
    .await;
    assert!(matches!(fetched, Err(ServerError::NotFound)));

    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert_eq!(listed.documents[0].document_id, created.summary.document_id);

    // A document created from fields has no raw revision: its raw view is the projected crate.
    let (_, Json(scaffold)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Raw),
            limit: None,
            offset: None,
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let MetadataRoCrateResponse::Raw(scaffold) = scaffold else {
        panic!("expected the raw view of a scaffold");
    };
    let (_, Json(full)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams::default()),
    )
    .await
    .unwrap();
    let full = projected(full);
    assert_eq!(scaffold.raw, full.rocrate);
    assert_eq!(full.revision.as_ref(), Some(&scaffold.winning_event_id));
    assert_eq!(scaffold.projection_state, "materialized");
    assert_eq!(
        scaffold.projected_event_id.as_ref(),
        Some(&scaffold.winning_event_id)
    );
    assert!(scaffold.merged.is_none());

    let paged_jsonld = format!(
        r#"{{
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {{
      "@id": "ro-crate-metadata.json",
      "@type": "CreativeWork",
      "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
      "about": {{"@id": "https://w3id.org/aruna/{document_id}"}}
    }},
    {{
      "@id": "https://w3id.org/aruna/{document_id}",
      "@type": "Dataset",
      "name": "Public Dataset",
      "description": "Visible metadata",
      "datePublished": "2026-01-01",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}},
      "hasPart": [
        {{"@id": "./data/file-0.txt"}},
        {{"@id": "./data/file-1.txt"}},
        {{"@id": "./data/file-2.txt"}}
      ]
    }},
    {{
      "@id": "./data/file-0.txt",
      "@type": "File",
      "name": "file-0"
    }},
    {{
      "@id": "./data/file-1.txt",
      "@type": "File",
      "name": "file-1"
    }},
    {{
      "@id": "./data/file-2.txt",
      "@type": "File",
      "name": "file-2"
    }}
  ]
}}"#
    );

    let _ = replace_metadata_rocrate(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(ReplaceRoCrateRequest {
            rocrate: serde_json::from_str(&paged_jsonld).unwrap(),
            public: Some(true),
            expected_revision: None,
            message: None,
        }),
    )
    .await
    .unwrap();

    let (_, Json(raw)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Raw),
            limit: None,
            offset: None,
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let MetadataRoCrateResponse::Raw(raw) = raw else {
        panic!("expected raw RO-Crate response");
    };
    assert_eq!(raw.projection_state, "pending");
    assert!(raw.raw.to_string().contains("file-2.txt"));
    assert_eq!(raw.context_digest.len(), 64);
    assert_eq!(raw.dataset_digest.as_deref().map(str::len), Some(64));
    assert!(raw.projected_event_id.is_none());
    let projected_jsonld = aruna_test_harness::metadata::export_rocrate_jsonld(
        test.state.get_ctx().as_ref(),
        created.summary.graph_iri.clone(),
    )
    .await
    .unwrap();
    assert!(!projected_jsonld.contains("file-2.txt"));
    let failed_event_id = Ulid::from_string(&raw.winning_event_id).unwrap();
    let mut failed_status = MaterializationStatusRecord {
        document_id: Ulid::from_string(&document_id).unwrap(),
        event_id: failed_event_id,
        graph_iri: created.summary.graph_iri.clone(),
        context_digest: Some(
            hex::decode(&raw.context_digest)
                .unwrap()
                .try_into()
                .unwrap(),
        ),
        dataset_digest: raw
            .dataset_digest
            .as_deref()
            .map(hex::decode)
            .transpose()
            .unwrap()
            .map(|digest| digest.try_into().unwrap()),
        state: MaterializationState::Failed,
        attempts: 1,
        failures: 0,
        last_error: Some("projection failed".to_string()),
        updated_at_ms: 1,
    };
    write_status(test.state.as_ref(), &failed_status).await;
    let (_, Json(failed)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Raw),
            limit: None,
            offset: None,
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let MetadataRoCrateResponse::Raw(failed) = failed else {
        panic!("expected failed raw RO-Crate response");
    };
    assert_eq!(failed.projection_state, "failed");
    assert!(failed.projected_event_id.is_none());
    failed_status.state = MaterializationState::Pending;
    failed_status.attempts = 0;
    failed_status.last_error = None;
    write_status(test.state.as_ref(), &failed_status).await;

    drain_metadata_background(test.state.as_ref()).await;

    let (_, Json(bound)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Raw),
            limit: None,
            offset: None,
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let MetadataRoCrateResponse::Raw(bound) = bound else {
        panic!("expected materialized raw RO-Crate response");
    };
    assert_eq!(bound.projected_event_id, Some(bound.winning_event_id));

    let (_, Json(response)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams::default()),
    )
    .await
    .unwrap();
    let response = projected(response);
    assert_eq!(response.revision, bound.projected_event_id);
    assert!(
        response
            .rocrate
            .to_string()
            .contains(&format!("https://w3id.org/aruna/{document_id}"))
    );

    let (_, Json(summary)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Summary),
            limit: None,
            offset: None,
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let summary = projected(summary);
    assert!(summary.rocrate.to_string().contains(&format!(
        "https://w3id.org/aruna/{document_id}?view=summary"
    )));
    assert!(!summary.rocrate.to_string().contains("file-0.txt"));

    let (_, Json(page)) = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams {
            view: Some(MetadataRoCrateView::Page),
            limit: Some(2),
            offset: Some(0),
            after: None,
            here: false,
        }),
    )
    .await
    .unwrap();
    let page = projected(page);
    assert!(page.rocrate.to_string().contains(&format!(
        "https://w3id.org/aruna/{document_id}?view=page&limit=2&offset=0"
    )));
    assert_eq!(page.total_data_entities, Some(3));
    assert_eq!(page.returned_data_entities, Some(2));
    assert_eq!(page.next_offset, Some(2));
    assert!(page.next_cursor.is_some());
    assert!(
        page.rocrate.to_string().contains("file-0.txt")
            || page.rocrate.to_string().contains("file-1.txt")
    );

    let (_, Json(result)) = query_metadata_document(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(SparqlQueryRequest {
            query: "ASK WHERE { ?s <http://schema.org/name> \"Public Dataset\" }".to_string(),
            mode: None,
            allow_partial: true,
        }),
    )
    .await
    .unwrap();
    assert!(matches!(result.result, MetadataQueryResult::Boolean(true)));
    assert_eq!(result.nodes_queried, 1);
    assert_eq!(result.nodes_failed, 0);

    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let (_, Json(search)) = search_metadata(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Query(MetadataSearchParams {
            q: "Public".to_string(),
            conforms_to: None,
            group_id: None,
            limit: Some(10),
            cursor: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    assert!(!search.hits.is_empty());
    assert_eq!(search.nodes_queried, 1);
    assert_eq!(search.nodes_failed, 0);
    let dataset_hit = search
        .hits
        .iter()
        .find(|hit| hit.title == "Public Dataset")
        .expect("root dataset hit is enriched with its schema:name title");
    assert!(
        dataset_hit
            .snippet
            .as_deref()
            .is_some_and(|snippet| snippet.to_lowercase().contains("public")),
        "snippet should window the matched query term: {:?}",
        dataset_hit.snippet
    );
    assert_eq!(
        dataset_hit.subject_types,
        vec!["http://schema.org/Dataset".to_string()]
    );

    let (_, Json(parts)) = search_metadata(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Query(MetadataSearchParams {
            q: "file".to_string(),
            conforms_to: None,
            group_id: None,
            limit: Some(10),
            cursor: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    // A file entity matches as its own subject, so only its rdf:type tells
    // it apart from the dataset it belongs to.
    let file_hit = parts
        .hits
        .iter()
        .find(|hit| hit.subject_iri.ends_with("file-1.txt"))
        .expect("file entity matches as its own subject");
    assert_eq!(
        file_hit.subject_types,
        vec!["http://schema.org/MediaObject".to_string()]
    );
    assert_eq!(file_hit.document_id, document_id);
    let entities = |group_id| {
        super::entities::search_entities(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Query(super::entities::EntityQuery {
                q: Some("file-1".into()),
                entity_type: Some("http://schema.org/MediaObject".into()),
                group_id: Some(group_id),
                limit: Some(1),
                cursor: None,
            }),
        )
    };
    let Json(found) = entities(test.group_id.to_string()).await.unwrap();
    assert_eq!(found.entities.len(), 1);
    assert_eq!(found.entities[0].document_id, document_id);
    assert_eq!(found.entities[0].subject_iri, file_hit.subject_iri);
    assert_eq!(found.entities[0].name.as_deref(), Some("file-1"));
    assert_eq!(found.entities[0].types, ["http://schema.org/MediaObject"]);
    let page = |cursor| {
        super::entities::search_entities(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Query(super::entities::EntityQuery {
                q: Some("file-".into()),
                entity_type: Some("http://schema.org/MediaObject".into()),
                group_id: Some(test.group_id.to_string()),
                limit: Some(1),
                cursor,
            }),
        )
    };
    let Json(first) = page(None).await.unwrap();
    let Json(second) = page(Some(first.next_cursor.unwrap())).await.unwrap();
    assert_ne!(
        first.entities[0].subject_iri,
        second.entities[0].subject_iri
    );
    let Json(other) = entities(Ulid::nil().to_string()).await.unwrap();
    assert!(other.entities.is_empty());

    let (_, Json(conforming)) = search_metadata(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Query(MetadataSearchParams {
            q: String::new(),
            conforms_to: Some("https://w3id.org/ro/crate/1.2".to_string()),
            group_id: None,
            limit: Some(10),
            cursor: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(conforming.hits.len(), 1);
    assert_eq!(conforming.hits[0].document_id, document_id);

    let (_, Json(nonconforming)) = search_metadata(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Query(MetadataSearchParams {
            q: "Public".to_string(),
            conforms_to: Some("https://w3id.org/ro/crate/1.1".to_string()),
            group_id: None,
            limit: Some(10),
            cursor: None,
            mode: None,
        }),
    )
    .await
    .unwrap();
    assert!(nonconforming.hits.is_empty());
}

#[tokio::test]
async fn portal_searches_description() {
    let test = setup_state().await;
    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::RoCrate(CreateRoCrateRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/portal-array-context".to_string(),
            public: true,
            rocrate: json!({
                "@context": [
                    "https://w3id.org/ro/crate/1.2/context",
                    {
                        "portalTerm": "https://example.org/portalTerm"
                    }
                ],
                "@graph": [
                    {
                        "@id": "ro-crate-metadata.json",
                        "@type": "CreativeWork",
                        "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                        "about": { "@id": "urn:dataset:portal-search" }
                    },
                    {
                        "@id": "urn:dataset:portal-search",
                        "@type": "Dataset",
                        "name": "Portal Search Dataset",
                        "description": "A plain multi word constellation dataset description",
                        "datePublished": "2026-07-18",
                        "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" },
                        "portalTerm": "portal-shape"
                    }
                ]
            }),
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (_, Json(search)) = search_metadata(
                State(test.state.clone()),
                Extension(None),
                Extension(None),
                Query(MetadataSearchParams {
                    q: "constellation".to_string(),
                    conforms_to: None,
                    group_id: None,
                    limit: Some(10),
                    cursor: None,
                    mode: Some(MetadataQueryMode::Local),
                }),
            )
            .await
            .unwrap();
            if search
                .hits
                .iter()
                .any(|hit| hit.document_id == created.summary.document_id)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("woken search worker indexes the portal crate");
}

#[tokio::test]
async fn rocrate_routes_work() {
    let test = setup_state().await;

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::RoCrate(CreateRoCrateRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/rocrate-dataset".to_string(),
            public: true,
            rocrate: json!({
                "@context": "https://w3id.org/ro/crate/1.2/context",
                "@graph": [
                    {
                        "@id": "ro-crate-metadata.json",
                        "@type": "CreativeWork",
                        "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                        "about": { "@id": "urn:dataset:rocrate-create" }
                    },
                    {
                        "@id": "urn:dataset:rocrate-create",
                        "@type": "Dataset",
                        "name": "Created From RO-Crate",
                        "description": "Created from inline JSON-LD",
                        "datePublished": "2026-01-01",
                        "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" }
                    }
                ]
            }),
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();

    let document_id = created.summary.document_id.clone();
    assert_eq!(created.summary.document_path, "datasets/rocrate-dataset");
    assert!(created.summary.created_at.ends_with('Z'));
    assert!(created.summary.updated_at.ends_with('Z'));
    drain_metadata_background(test.state.as_ref()).await;

    let _ = add_contextual_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(json!({
            "@id": "#person-ada",
            "@type": "Person",
            "name": "Ada Lovelace"
        })),
    )
    .await
    .unwrap();
    // The next change waits for the graph of this one, which only this call builds here.
    drain_metadata_background(test.state.as_ref()).await;

    let _ = add_data_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(json!({
            "@id": "./data/run-42.raw",
            "@type": "File",
            "name": "run-42.raw",
            "creator": { "@id": "#person-ada" }
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    let (_, Json(exported)) = export_metadata_rocrate(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(document_id.clone()),
        Query(RoCrateExportParams::default()),
    )
    .await
    .unwrap();

    let exported = projected(exported);
    let json = exported.rocrate.to_string();
    assert!(json.contains(&format!("https://w3id.org/aruna/{document_id}")));
    assert!(json.contains("Created From RO-Crate"));
    assert!(json.contains("Ada Lovelace"));
    assert!(json.contains("run-42.raw"));
}

#[tokio::test]
async fn upsert_keeps_rest() {
    // Omitted properties stay, a null or empty one goes, and the text of both routes says so.
    let test = setup_state().await;
    let (group, auth) = (test.group_id, test.auth.clone());
    let document_id =
        create_linking_doc(&test, auth, group, "datasets/up", "Upsert", true, &[]).await;
    drain_metadata_background(test.state.as_ref()).await;
    for entity in [
        json!({"@id": "./a.raw", "@type": "File", "name": "old", "description": "kept",
            "encodingFormat": "text/plain", "keywords": "raw"}),
        json!({"@id": "./a.raw", "@type": "File", "name": "new",
            "encodingFormat": null, "keywords": []}),
    ] {
        let _ = add_data_entity(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            Path(document_id.clone()),
            JsonBody(entity),
        )
        .await
        .unwrap();
        drain_metadata_background(test.state.as_ref()).await;
    }
    let (_, Json(exported)) = export_metadata_rocrate(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(document_id),
        Query(RoCrateExportParams::default()),
    )
    .await
    .unwrap();
    let exported = projected(exported).rocrate;
    let file = (exported["@graph"].as_array().unwrap().iter())
        .find(|entity| entity["name"] == "new")
        .unwrap();
    assert_eq!(file["description"], "kept");
    assert_eq!(
        (file.get("encodingFormat"), file.get("keywords")),
        (None, None)
    );

    let openapi = serde_json::to_value(aruna_api::openapi::ApiDoc::openapi()).unwrap();
    for kind in ["data", "contextual"] {
        let path = format!("/metadata/{{document_id}}/rocrate/entities/{kind}");
        let text = openapi["paths"][path]["post"]["description"]
            .as_str()
            .unwrap();
        assert!(text.contains("omitted properties stay"), "{kind}: {text}");
    }
}

#[tokio::test]
async fn data_entity_removal() {
    // A removal at the read revision drops the file; one at an older revision answers 412, and
    // the root or a missing entity is refused with nothing changed.
    let test = setup_state().await;
    let (group, auth) = (test.group_id, test.auth.clone());
    let document_id =
        create_linking_doc(&test, auth, group, "datasets/rm", "Removal", true, &[]).await;
    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(added)) = add_data_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(json!({"@id": "./data/run-42.raw", "@type": "File", "name": "run-42.raw"})),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let revision = added.revision.clone().unwrap();
    let remove = |id: &str, expected_revision: &str| {
        let query = RemovalQuery {
            id: id.to_string(),
            expected_revision: expected_revision.to_string(),
        };
        let (state, auth) = (test.state.clone(), test.auth.clone());
        remove_data_entity(
            State(state),
            RealmAuth(auth),
            Extension(None),
            Path(document_id.clone()),
            Query(query),
        )
    };
    for refused in ["./", "./data/missing.raw"] {
        let error = remove(refused, &revision).await.unwrap_err();
        assert!(
            matches!(error, ServerError::BadRequestReason(_)),
            "{refused}: {error:?}"
        );
    }
    let stale = Ulid::from_parts(1, 1).to_string();
    let error = remove("./data/run-42.raw", &stale).await.unwrap_err();
    assert!(
        matches!(error, ServerError::PreconditionFailed(_)),
        "{error:?}"
    );
    let (_, Json(removed)) = remove("./data/run-42.raw", &revision).await.unwrap();
    assert_ne!(removed.revision, Some(revision));
    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(exported)) = export_metadata_rocrate(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(document_id),
        Query(RoCrateExportParams::default()),
    )
    .await
    .unwrap();
    assert!(
        !projected(exported)
            .rocrate
            .to_string()
            .contains("run-42.raw")
    );
}

#[tokio::test]
async fn unbuildable_entity_refused() {
    // A change that no node could build is answered with 400 and the value, and the document
    // stays readable.
    let test = setup_state().await;
    let (group, auth) = (test.group_id, test.auth.clone());
    let document_id =
        create_linking_doc(&test, auth, group, "datasets/terms", "Terms", true, &[]).await;
    drain_metadata_background(test.state.as_ref()).await;
    for (field, value, named) in [
        ("@type", json!("My Type"), "My Type"),
        ("my field", json!("x"), "my field"),
        (
            "headline",
            json!({"@value": "x", "@language": "de_DE"}),
            "de_DE",
        ),
    ] {
        let mut entity = json!({"@id": "#a", "@type": "Person", "name": "a"});
        entity[field] = value;
        let answer = add_contextual_entity(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            Path(document_id.clone()),
            JsonBody(entity),
        )
        .await;
        let Err(ServerError::BadRequestReason(reason)) = answer else {
            panic!("{named} is not refused by its terms: {answer:?}");
        };
        assert!(reason.contains(named), "{named}: {reason}");
    }
    drain_metadata_background(test.state.as_ref()).await;
    let exported = export_metadata_rocrate(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(document_id),
        Query(RoCrateExportParams::default()),
    )
    .await;
    assert!(exported.is_ok(), "{:?}", exported.err());
}

#[tokio::test]
async fn spaced_ids_meet() {
    // An id with a space names the same entry in a whole crate, in a single entry, in a reference
    // and in a removal. The text of its `contentUrl` and of a licence stays as it was sent.
    let test = setup_state().await;
    let (group, auth) = (test.group_id, test.auth.clone());
    let document_id =
        create_linking_doc(&test, auth, group, "datasets/spaced", "Spaced", true, &[]).await;
    drain_metadata_background(test.state.as_ref()).await;
    let export = async || {
        let exported = export_metadata_rocrate(
            State(test.state.clone()),
            Extension(None),
            Extension(None),
            Path(document_id.clone()),
            Query(RoCrateExportParams::default()),
        );
        let (_, Json(exported)) = exported.await.unwrap();
        projected(exported).rocrate
    };
    let file = |name: &str| {
        json!({"@id": "./data/my file [1].txt", "@type": "File", "name": name,
            "contentUrl": "s3://bucket/my file [1].txt", "license": "CC BY 4.0",
            "author": {"@id": "#Ada L"}})
    };
    let files = |crated: &Value| -> Vec<Value> {
        let entities = crated["@graph"].as_array().unwrap().iter();
        let files = entities.filter(|entity| entity["contentUrl"].is_string());
        files.cloned().collect()
    };

    let mut whole = export().await;
    let entities = whole["@graph"].as_array_mut().unwrap();
    let root = entities
        .iter_mut()
        .find(|entity| entity["name"] == "Spaced");
    root.unwrap()["hasPart"] = json!([{"@id": "./data/my file [1].txt"}]);
    entities.push(file("first"));
    entities.push(json!({"@id": "#Ada L", "@type": "Person", "name": "Ada"}));
    let _ = replace_metadata_rocrate(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(ReplaceRoCrateRequest {
            rocrate: whole,
            public: None,
            message: None,
            expected_revision: None,
        }),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let first = files(&export().await);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["@id"], "./data/my%20file%20%5B1%5D.txt");
    assert_eq!(first[0]["author"]["@id"], "#Ada%20L");

    let (_, Json(added)) = add_data_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(file("second")),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let second = files(&export().await);
    let mut expected = first;
    expected[0]["name"] = json!("second");
    assert_eq!(second, expected);
    assert_eq!(second[0]["contentUrl"], "s3://bucket/my file [1].txt");
    assert_eq!(second[0]["license"], "CC BY 4.0");

    let _ = remove_data_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        Query(RemovalQuery {
            id: "./data/my file [1].txt".to_string(),
            expected_revision: added.revision.unwrap(),
        }),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    assert!(files(&export().await).is_empty());
}

#[tokio::test]
async fn stale_removal_conflicts() {
    // A removal based on an older revision answers 412, also when its entity is already gone.
    let test = setup_state().await;
    let (group, auth) = (test.group_id, test.auth.clone());
    let document_id =
        create_linking_doc(&test, auth, group, "datasets/st", "Stale", true, &[]).await;
    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(added)) = add_data_entity(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(json!({"@id": "./data/gone.raw", "@type": "File", "name": "gone.raw"})),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let revision = added.revision.clone().unwrap();
    let remove = || {
        let query = RemovalQuery {
            id: "./data/gone.raw".to_string(),
            expected_revision: revision.clone(),
        };
        let (state, auth) = (test.state.clone(), test.auth.clone());
        remove_data_entity(
            State(state),
            RealmAuth(auth),
            Extension(None),
            Path(document_id.clone()),
            Query(query),
        )
    };
    let (_, Json(_)) = remove().await.unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let error = remove().await.unwrap_err();
    assert!(
        matches!(error, ServerError::PreconditionFailed(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn export_here_copy() {
    let test = setup_state().await;
    let document_id = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/here",
        "Held here",
        true,
        &[],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;
    let export = |id: String, here: bool| {
        let state = test.state.clone();
        async move {
            export_metadata_rocrate(
                State(state),
                Extension(None),
                Extension(None),
                Path(id),
                Query(RoCrateExportParams {
                    here,
                    ..Default::default()
                }),
            )
            .await
        }
    };
    let (_, Json(own)) = export(document_id.clone(), true).await.unwrap();
    assert!(projected(own).rocrate.to_string().contains("Held here"));
    // This node holds no copy of an unknown document and asks nobody else.
    let missing = export(Ulid::from_bytes([77; 16]).to_string(), true).await;
    assert!(matches!(missing, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn list_uses_registry() {
    let test = setup_state().await;
    let ctx = test.state.get_ctx();
    ctx.graph_handle
        .as_ref()
        .expect("graph store installed")
        .expire_caches();

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/cache-served".to_string(),
            name: "Cache Served Dataset".to_string(),
            description: "Served from the registry".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    ctx.graph_handle
        .as_ref()
        .expect("graph store installed")
        .expire_caches();

    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert_eq!(listed.documents[0].document_id, created.summary.document_id);

    let status = delete_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(created.summary.document_id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert!(listed.documents.is_empty());
}

#[tokio::test]
async fn tombstone_hides_listing() {
    let test = setup_state().await;
    let ctx = test.state.get_ctx();
    ctx.graph_handle
        .as_ref()
        .expect("graph store installed")
        .expire_caches();

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/inbound-tombstone".to_string(),
            name: "Inbound Tombstone Dataset".to_string(),
            description: "Deleted by document lifecycle only".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    let document_id = parse_document_id(&created.summary.document_id).unwrap();
    let record = load_document_record(test.state.as_ref(), document_id)
        .await
        .unwrap();
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);

    let tombstone = GraphLifecycleRecord::deleted(
        record.graph_iri.clone(),
        record.realm_id,
        record.group_id,
        record.document_id,
        2,
    );
    let lifecycle = MetadataLifecycleRecord::Delete {
        event: MetadataDeleteRecord {
            event_id: Ulid::generate(),
            tombstone: tombstone.clone(),
            deleted_after_id: record.last_event_id,
        },
    };
    let (key_space, key, value) =
        aruna_core::storage_entries::graph_lifecycle_entry(&tombstone).unwrap();
    let graph_lifecycle = Effect::Storage(StorageEffect::Write {
        key_space,
        key,
        value,
        txn_id: None,
    });
    for effect in [
        graph_lifecycle,
        write_document_lifecycle(&lifecycle, None).unwrap(),
    ] {
        match ctx.storage_handle.send_effect(effect).await {
            Event::Storage(StorageEvent::WriteResult { .. }) => {}
            other => panic!("unexpected lifecycle write event: {other:?}"),
        }
    }
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::BatchDelete {
            deletes: registry_delete_entries(&record),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchDeleteResult { .. }) => {}
        other => panic!("unexpected registry delete event: {other:?}"),
    }

    let processed = process_graph_tombstones(ctx.as_ref(), vec![tombstone]).await;

    assert_eq!(processed.enqueued, 1);
    assert!(prune_jobs_exist(ctx.as_ref()).await.unwrap());
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert!(listed.documents.is_empty());
    let fetched = get_metadata_document(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(created.summary.document_id),
    )
    .await;
    assert!(matches!(fetched, Err(ServerError::NotFound)));
}

// A deleted dataset keeps its graph and its history for a change that no deletion had seen. Until
// one arrives, each way to read it answers as if there had never been such a dataset.
#[tokio::test]
async fn hidden_answers_missing() {
    use crate::auth::ValidatedBearer;
    use crate::tests::datasets::describe;
    use aruna_core::keyspaces::{EVENT_LOG_KEYSPACE, HIDDEN_RECORD_KEYSPACE};
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, header};
    use tower::ServiceExt;

    let test = setup_network_state().await;
    let (router, _) = super::router()
        .merge(crate::routes::git::router())
        .merge(crate::routes::pid::router())
        .split_for_parts();
    let router = router
        .layer(Extension(Some(test.auth.clone())))
        .layer(Extension(Option::<ValidatedBearer>::None))
        .with_state(test.state.clone());
    let send = async |method: &str, uri: &str, body: Value| {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let answer = router.clone().oneshot(request).await.unwrap();
        let status = answer.status();
        let bytes = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    };
    let group = test.group_id;
    let query = "SELECT DISTINCT ?name WHERE { ?s <http://schema.org/name> ?name } LIMIT 10";
    let query = json!({ "query": query });
    // What each way to read answers for the dataset `id`, with `{id}` in place of its id.
    let read_all = async |id: Ulid| {
        let mut answers = Vec::new();
        for uri in [
            "/metadata/{id}",
            "/metadata/{id}/rocrate",
            "/metadata/{id}/rocrate?view=raw",
            "/metadata/{id}/pids",
            "/pid/{id}",
            "/metadata/{id}/versions",
            "/metadata/{id}/versions/main",
            "/metadata/{id}/versions/main/rocrate",
            "/metadata/{id}/compare?to=main",
            "/metadata/{id}/branches",
            "/metadata/{id}/tags",
            "/metadata/{id}/conflicts",
            "/metadata/{id}/git",
            "/metadata/{id}/storage-location",
            "/git/{id}.git/info/refs?service=git-upload-pack",
            "/metadata",
            "/metadata/groups/{group}",
            "/metadata/groups/{group}/path?path=datasets/kept",
            "/metadata/search?q=Described",
        ] {
            let named = uri.replace("{id}", &id.to_string());
            let named = named.replace("{group}", &group.to_string());
            answers.push((uri, send("GET", &named, Value::Null).await));
        }
        for uri in ["/metadata/{id}/sparql/query", "/metadata/sparql/query"] {
            let named = uri.replace("{id}", &id.to_string());
            answers.push((uri, send("POST", &named, query.clone()).await));
        }
        for (_, (_, text)) in &mut answers {
            *text = text.replace(&id.to_string(), "{id}");
        }
        answers
    };

    let id = describe(&test, "datasets/kept", true, "https://example.org/kept/").await;
    let ctx = test.state.get_ctx();
    let graphs = installed_graph_handle(ctx.as_ref());
    graphs.flush_search_updates().await.unwrap();
    let shown = read_all(id).await;
    let (status, _) = send("DELETE", &format!("/metadata/{id}"), Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let hidden = read_all(id).await;

    // The last bit is random, so this id lies in a range that the realm knows as well.
    let missing = read_all(Ulid(id.0 ^ 1)).await;
    for ((shown, hidden), missing) in shown.iter().zip(&hidden).zip(&missing) {
        assert_ne!(
            shown, missing,
            "the way to read shows a dataset that is there"
        );
        assert_eq!(hidden, missing);
        let (uri, (_, text)) = hidden;
        assert!(!text.contains("Described"), "{uri}: {text}");
        assert!(
            uri.contains("{id}") || !text.contains("{id}"),
            "{uri}: {text}"
        );
    }
    let storage = &test.state.get_ctx().storage_handle;
    for key_space in [HIDDEN_RECORD_KEYSPACE, EVENT_LOG_KEYSPACE] {
        let read = StorageEffect::Iter {
            key_space,
            prefix: Some(id.to_bytes().to_vec().into()),
            start: None,
            limit: 1,
            txn_id: None,
        };
        let Event::Storage(StorageEvent::IterResult { values, .. }) =
            storage.send_storage_effect(read).await
        else {
            panic!("the rows of {key_space} are readable");
        };
        assert_eq!(values.len(), 1, "{key_space} keeps the dataset");
    }
}

#[tokio::test]
async fn drain_timer_armed() {
    let test = setup_state().await;
    let ctx = test.state.get_ctx();
    let minute = Duration::from_secs(60);

    schedule_projection_drain(ctx.as_ref(), minute)
        .await
        .expect("projection drain scheduled");

    // An idle timer keeps the wake that is armed already and tells when it is due.
    let tasks = ctx.task_handle.as_ref().expect("the test runs tasks");
    let armed = tasks.schedule_idle_timer(TaskKey::DrainProjectionQueue, minute * 60);
    let TaskEvent::TimerScheduled { after, .. } = armed.await else {
        panic!("the projection drain is not armed");
    };
    assert!(after <= minute);
}

#[tokio::test]
async fn private_metadata_hidden() {
    let test = setup_state().await;

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/private-dataset".to_string(),
            name: "Private Dataset".to_string(),
            description: "Private metadata".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: false,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(ListMetadataQuery::default()),
    )
    .await
    .unwrap();
    assert!(listed.documents.is_empty());

    let result = export_metadata_rocrate(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(created.summary.document_id),
        Query(RoCrateExportParams::default()),
    )
    .await;
    assert!(matches!(result, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn strangers_export_public() {
    // Any account of the realm may export a public document, only a reader a private one.
    let test = setup_state().await;
    let address = "127.0.0.1:0".parse().unwrap();
    let public_url = Some("https://node.example.test");
    test.state.register_rest_public(address, public_url).await;
    let realm_id = test.auth.realm_id;
    for public in [true, false] {
        let (_, Json(created)) = create_metadata_document(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
                group_id: test.group_id.to_string(),
                path: format!("datasets/export-{public}"),
                name: "Exported".to_string(),
                description: "Exported metadata".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                public,
                message: None,
                storage_location: None,
            })),
        )
        .await
        .unwrap();
        drain_metadata_background(test.state.as_ref()).await;
        let stranger = AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        };
        let exported = submit_rocrate_export(
            State(test.state.clone()),
            UnrestrictedAuth(stranger),
            Path(created.summary.document_id.clone()),
            JsonBody(SubmitExportRequest {
                destination: None,
                idempotency_key: None,
            }),
        )
        .await;
        match public {
            true => assert_eq!(exported.unwrap().0, StatusCode::ACCEPTED),
            false => assert!(matches!(exported, Err(ServerError::Forbidden))),
        }
    }
}

#[tokio::test]
async fn hides_document_existence() {
    // Present-but-unreadable and truly-absent both answer NotFound so a
    // caller cannot probe document existence by id.
    let test = setup_state().await;
    let realm_id = test.auth.realm_id;

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/secret".to_string(),
            name: "Secret".to_string(),
            description: "Secret metadata".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: false,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let document_id = created.summary.document_id.clone();

    let owner = get_metadata_document(
        State(test.state.clone()),
        Extension(Some(test.auth.clone())),
        Extension(None),
        Path(document_id.clone()),
    )
    .await;
    assert!(owner.is_ok());

    let stranger = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let stranger_result = get_metadata_document(
        State(test.state.clone()),
        Extension(Some(stranger)),
        Extension(None),
        Path(document_id.clone()),
    )
    .await;
    assert!(matches!(stranger_result, Err(ServerError::NotFound)));

    let anonymous_result = get_metadata_document(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(document_id),
    )
    .await;
    assert!(matches!(anonymous_result, Err(ServerError::NotFound)));

    let absent = get_metadata_document(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(Ulid::generate().to_string()),
    )
    .await;
    assert!(matches!(absent, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn missing_query_notfound() {
    let test = setup_state().await;

    let result = query_metadata_document(
        State(test.state),
        Extension(None),
        Extension(None),
        Path(Ulid::generate().to_string()),
        JsonBody(SparqlQueryRequest {
            query: "ASK WHERE { ?s ?p ?o }".to_string(),
            mode: None,
            allow_partial: true,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn realm_nodes_fallback() {
    let state = setup_closed_storage().await;

    let nodes = state_realm_nodes(state.as_ref()).await.unwrap();

    assert_eq!(nodes, vec![state.get_node_id()]);
}

fn draft_crate() -> Value {
    json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                "about": { "@id": "./" }
            },
            {
                "@id": "./",
                "@type": "Dataset",
                "name": "Draft Dataset",
                "description": "validated before it is saved",
                "datePublished": "2026-01-01"
            }
        ]
    })
}

#[tokio::test]
async fn preview_refuses_stranger() {
    // A group scope resolves that group's non-public Profiles, so a
    // same-realm caller without READ on its metadata must be refused.
    let test = setup_state().await;
    let realm_id = test.state.get_realm_id();
    let stranger = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };

    let result = preview_profile_validation(
        State(test.state.clone()),
        RealmAuth(stranger),
        JsonBody(ProfilePreviewRequest {
            rocrate: draft_crate(),
            group_id: Some(test.group_id.to_string()),
            public: false,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn preview_admits_member() {
    let test = setup_state().await;

    let (status, Json(preview)) = preview_profile_validation(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        JsonBody(ProfilePreviewRequest {
            rocrate: draft_crate(),
            group_id: Some(test.group_id.to_string()),
            public: false,
        }),
    )
    .await
    .unwrap();

    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview.state, "not_profiled");
    assert!(preview.restricted_files.is_empty());
}

const PREVIEW_BUCKET: &str = "preview-reads";
const PREVIEW_KEY: &str = "raw/one.csv";

/// Seeds one stored object and returns the draft crate that references it
/// by content identity, the way the portal writes data entities.
async fn seed_preview_object(test: &TestState) -> Value {
    let hash = [44u8; 32];
    let version_id = Ulid::generate();
    let ctx = test.state.get_ctx();
    let bucket_info = BucketInfo {
        group_id: test.group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: test.auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    write_doc(
        &ctx,
        S3_BUCKET_KEYSPACE,
        PREVIEW_BUCKET.as_bytes().into(),
        bucket_info.to_bytes().unwrap().into(),
    )
    .await;
    write_doc(
        &ctx,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            hash,
            version_id,
            test.state.get_realm_id(),
            test.group_id,
            test.state.get_node_id(),
            PREVIEW_BUCKET,
            PREVIEW_KEY,
        )
        .to_bytes()
        .unwrap()
        .into(),
        Vec::<u8>::new().into(),
    )
    .await;
    let mut crate_value = draft_crate();
    crate_value["@graph"].as_array_mut().unwrap().push(json!({
        "@id": format!(
            "{}{}",
            aruna_core::structs::storage::replication::ARUNA_DATA_PREFIX,
            hex::encode(hash)
        ),
        "@type": "File",
        "name": "one.csv",
        "contentUrl": format!("s3://{PREVIEW_BUCKET}/{PREVIEW_KEY}")
    }));
    crate_value
}

async fn grant_anonymous_read(test: &TestState) {
    let realm_id = test.state.get_realm_id();
    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: test.auth.user_id,
        realm_id,
    };
    let mut realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let role_id = Ulid::generate();
    realm_auth.roles.insert(
        role_id,
        aruna_core::structs::identity::auth::Role {
            role_id,
            name: "everyone".to_string(),
            permissions: std::collections::HashMap::from([(
                format!("/{realm_id}/g/{}/**", test.group_id),
                Permission::READ,
            )]),
            assigned_users: HashSet::from([aruna_core::user::id::UserId::nil(realm_id)]),
        },
    );
    write_doc(
        &test.state.get_ctx(),
        AUTH_KEYSPACE,
        (*realm_id.as_bytes()).into(),
        realm_auth.to_bytes(&actor).unwrap().into(),
    )
    .await;
}

#[tokio::test]
async fn preview_lists_restricted() {
    let test = setup_state().await;
    let rocrate = seed_preview_object(&test).await;

    let (_, Json(preview)) = preview_profile_validation(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        JsonBody(ProfilePreviewRequest {
            rocrate,
            group_id: Some(test.group_id.to_string()),
            public: true,
        }),
    )
    .await
    .unwrap();

    assert_eq!(preview.restricted_files.len(), 1);
    assert_eq!(preview.restricted_files_complete, Some(true));
    let restricted = &preview.restricted_files[0];
    assert_eq!(restricted.group_id, Some(test.group_id.to_string()));
    assert_eq!(restricted.bucket.as_deref(), Some(PREVIEW_BUCKET));
    assert_eq!(restricted.key.as_deref(), Some(PREVIEW_KEY));
    assert_eq!(
        restricted.permission_path.as_deref(),
        Some(
            aruna_core::structs::storage::blob::object_permission_path(
                test.state.get_realm_id(),
                test.group_id,
                test.state.get_node_id(),
                PREVIEW_BUCKET,
                PREVIEW_KEY,
            )
            .as_str()
        )
    );
}

#[tokio::test]
async fn preview_skips_readable() {
    let test = setup_state().await;
    let rocrate = seed_preview_object(&test).await;
    grant_anonymous_read(&test).await;

    let (_, Json(preview)) = preview_profile_validation(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        JsonBody(ProfilePreviewRequest {
            rocrate,
            group_id: Some(test.group_id.to_string()),
            public: true,
        }),
    )
    .await
    .unwrap();

    assert!(preview.restricted_files.is_empty());
    assert_eq!(preview.restricted_files_complete, Some(true));
}

#[tokio::test]
async fn preview_skips_private() {
    let test = setup_state().await;
    let rocrate = seed_preview_object(&test).await;

    let (_, Json(preview)) = preview_profile_validation(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        JsonBody(ProfilePreviewRequest {
            rocrate,
            group_id: Some(test.group_id.to_string()),
            public: false,
        }),
    )
    .await
    .unwrap();

    assert!(preview.restricted_files.is_empty());
    assert_eq!(preview.restricted_files_complete, None);
}

#[tokio::test]
async fn pending_export_unavailable() {
    let test = setup_state().await;
    let ctx = test.state.get_ctx();

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/pending-dataset".to_string(),
            name: "Pending Dataset".to_string(),
            description: "Not yet materialized".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();

    let result = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(created.summary.document_id.clone()),
        Query(RoCrateExportParams::default()),
    )
    .await;
    assert!(matches!(result, Err(ServerError::NotFound)));

    let projected = drain_projection_queue(ctx.as_ref()).await.unwrap();
    assert_eq!(projected.markers_examined, 1);
    assert_eq!(projected.projected, 1);
    let result = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(created.summary.document_id.clone()),
        Query(RoCrateExportParams::default()),
    )
    .await;
    assert!(matches!(result, Err(ServerError::ServiceUnavailable)));

    let materialized = process_materialization_batch(ctx.as_ref()).await.unwrap();
    assert_eq!(materialized.processed, 1);
    let result = export_metadata_rocrate(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(created.summary.document_id),
        Query(RoCrateExportParams::default()),
    )
    .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn pending_summary_tolerated() {
    let test = setup_state().await;

    let (_, Json(_created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/pending-summary".to_string(),
            name: "Pending Summary".to_string(),
            description: "Summary projection in flight".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();

    let summary_query = ListMetadataQuery {
        include: Some("summary".to_string()),
        ..ListMetadataQuery::default()
    };

    // No drain_metadata_background: the graph projection is still pending,
    // the list must stay 200 with a null summary for that document.
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(summary_query.clone()),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert!(listed.documents[0].rocrate_summary.is_none());

    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(summary_query),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert!(listed.documents[0].rocrate_summary.is_some());
}

#[tokio::test]
async fn replacement_summary_withheld() {
    let test = setup_state().await;

    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/replaced-summary".to_string(),
            name: "Original Dataset".to_string(),
            description: "before the replace".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    let document_id = created.summary.document_id.clone();
    drain_metadata_background(test.state.as_ref()).await;

    let summary_query = ListMetadataQuery {
        include: Some("summary".to_string()),
        ..ListMetadataQuery::default()
    };
    // Prime the summary cache with the pre-update revision.
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(summary_query.clone()),
    )
    .await
    .unwrap();
    let primed = serde_json::to_string(&listed.documents[0].rocrate_summary).unwrap();
    assert!(primed.contains("Original Dataset"));

    let rocrate = format!(
        r#"{{"@context":"https://w3id.org/ro/crate/1.2/context","@graph":[{{"@id":"ro-crate-metadata.json","@type":"CreativeWork","conformsTo":{{"@id":"https://w3id.org/ro/crate/1.2"}},"about":{{"@id":"https://w3id.org/aruna/{document_id}"}}}},{{"@id":"https://w3id.org/aruna/{document_id}","@type":"Dataset","name":"Renamed Dataset","description":"after the replace","datePublished":"2026-01-01","license":{{"@id":"https://creativecommons.org/licenses/by/4.0/"}}}}]}}"#
    );
    let _ = replace_metadata_rocrate(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id),
        JsonBody(ReplaceRoCrateRequest {
            rocrate: serde_json::from_str(&rocrate).unwrap(),
            public: Some(true),
            expected_revision: None,
            message: None,
        }),
    )
    .await
    .unwrap();

    // Withhold and avoid caching the replaced summary while rematerialization is pending.
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(summary_query.clone()),
    )
    .await
    .unwrap();
    assert_eq!(listed.documents.len(), 1);
    assert!(
        listed.documents[0].rocrate_summary.is_none(),
        "a pending update must list without a summary, not the replaced content"
    );

    drain_metadata_background(test.state.as_ref()).await;
    let (_, Json(listed)) = list_metadata_documents(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        Path(test.group_id.to_string()),
        Query(summary_query),
    )
    .await
    .unwrap();
    let refreshed = serde_json::to_string(&listed.documents[0].rocrate_summary).unwrap();
    assert!(
        refreshed.contains("Renamed Dataset"),
        "the materialized summary must carry the new revision, got: {refreshed}"
    );
}

#[test]
fn openapi_metadata_complete() {
    let openapi = serde_json::to_value(aruna_api::openapi::ApiDoc::openapi()).unwrap();

    assert_eq!(
        openapi["components"]["schemas"]["MetadataRoCrateView"]["type"],
        json!("string")
    );

    let export_params = openapi["paths"]["/metadata/{document_id}/rocrate"]["get"]["parameters"]
        .as_array()
        .unwrap();
    let view_param = export_params
        .iter()
        .find(|param| param["name"] == "view")
        .unwrap();
    assert_eq!(
        view_param["schema"]["$ref"],
        json!("#/components/schemas/MetadataRoCrateView")
    );
    let export_submit = &openapi["paths"]["/metadata/{document_id}/rocrate/exports"]["post"];
    assert!(export_submit["responses"].get("202").is_some());
    assert_eq!(export_submit["security"][0]["bearer_auth"], json!([]));

    let create_examples = openapi["paths"]["/metadata"]["post"]["requestBody"]["content"]
            ["application/json"]["examples"]
            .as_object()
            .unwrap();
    assert!(create_examples.contains_key("ScaffoldCreate"));
    assert!(create_examples.contains_key("RoCrateCreate"));

    let create_response_description =
        openapi["paths"]["/metadata"]["post"]["responses"]["201"]["description"]
            .as_str()
            .unwrap();
    assert!(create_response_description.contains("durable event/projection pipeline"));
    assert!(create_response_description.contains("fully materialized"));
    assert!(create_response_description.contains("replicated yet"));

    for (path, method) in [
        ("/metadata/{document_id}/rocrate", "put"),
        ("/metadata/{document_id}/rocrate/entities/data", "post"),
        (
            "/metadata/{document_id}/rocrate/entities/contextual",
            "post",
        ),
    ] {
        let description = openapi["paths"][path][method]["responses"]["200"]["description"]
            .as_str()
            .unwrap();
        assert!(description.contains("durable event/projection pipeline"));
        assert!(description.contains("fully materialized"));
        assert!(description.contains("replicated yet"));
    }

    let document_query_request =
        &openapi["paths"]["/metadata/{document_id}/sparql/query"]["post"]["requestBody"];
    assert!(
        document_query_request["description"]
            .as_str()
            .unwrap()
            .contains("complete result")
    );

    let query_all_request = &openapi["paths"]["/metadata/sparql/query"]["post"]["requestBody"];
    assert!(
        query_all_request["description"]
            .as_str()
            .unwrap()
            .contains("best-effort")
    );
    for path in [
        "/metadata/{document_id}/sparql/query",
        "/metadata/sparql/query",
    ] {
        let description = openapi["paths"][path]["post"]["description"]
            .as_str()
            .unwrap();
        assert!(description.contains("`ORDER BY`"));
    }

    let search_params = openapi["paths"]["/metadata/search"]["get"]["parameters"]
        .as_array()
        .unwrap();
    let search_mode_param = search_params
        .iter()
        .find(|param| param["name"] == "mode")
        .unwrap();
    assert!(
        search_mode_param["description"]
            .as_str()
            .unwrap()
            .contains("best-effort")
    );
    let search_cursor_param = search_params
        .iter()
        .find(|param| param["name"] == "cursor")
        .unwrap();
    assert!(
        search_cursor_param["description"]
            .as_str()
            .unwrap()
            .contains("best-effort")
    );

    let data_entity_examples = openapi["paths"]["/metadata/{document_id}/rocrate/entities/data"]
            ["post"]["requestBody"]["content"]["application/json"]["examples"]
            .as_object()
            .unwrap();
    assert!(data_entity_examples.contains_key("DataEntity"));

    let contextual_examples = openapi["paths"]
            ["/metadata/{document_id}/rocrate/entities/contextual"]["post"]["requestBody"]
            ["content"]["application/json"]["examples"]
            .as_object()
            .unwrap();
    assert!(contextual_examples.contains_key("ContextualEntity"));

    let summary_properties =
        openapi["components"]["schemas"]["MetadataDocumentSummary"]["properties"]
            .as_object()
            .unwrap();
    assert!(summary_properties.contains_key("replicas"));
    assert!(summary_properties.contains_key("created_at"));
    assert!(summary_properties.contains_key("updated_at"));
    assert!(!summary_properties.contains_key("holder_count"));
    assert!(!summary_properties.contains_key("created_at_ms"));
    assert!(!summary_properties.contains_key("updated_at_ms"));
}

#[tokio::test]
async fn local_partition_executes() {
    let test = setup_network_state().await;

    let _ = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/local-partition".to_string(),
            name: "Local Partition Dataset".to_string(),
            description: "Coordinator partition".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;

    // Without remote nodes or a net handle, the coordinator partition must run locally.
    let (_, Json(result)) = query_all_metadata(
        State(test.state.clone()),
        Extension(None),
        Extension(None),
        JsonBody(SparqlQueryRequest {
            query: "SELECT DISTINCT ?name WHERE { ?s <http://schema.org/name> ?name } LIMIT 10"
                .to_string(),
            mode: Some(MetadataQueryMode::Distributed),
            allow_partial: true,
        }),
    )
    .await
    .unwrap();

    assert_eq!(result.nodes_queried, 1);
    assert_eq!(result.nodes_failed, 0);
    let MetadataQueryResult::Solutions(rows) = result.result else {
        panic!("expected solutions");
    };
    assert!(rows.iter().any(|row| {
        row.values()
            .any(|value| value.contains("Local Partition Dataset"))
    }));
}

#[tokio::test]
async fn query_applies_visibility() {
    let test = setup_state().await;

    for (path, name, public) in [
        ("datasets/lazy-public", "Lazy Public Dataset", true),
        ("datasets/lazy-private", "Lazy Private Dataset", false),
    ] {
        let _ = create_metadata_document(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
                group_id: test.group_id.to_string(),
                path: path.to_string(),
                name: name.to_string(),
                description: "Lazy visibility".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                public,
                message: None,
                storage_location: None,
            })),
        )
        .await
        .unwrap();
    }
    drain_metadata_background(test.state.as_ref()).await;

    let query_names = async |auth: Option<AuthContext>| {
        let (_, Json(result)) = query_all_metadata(
            State(test.state.clone()),
            Extension(auth),
            Extension(None),
            JsonBody(SparqlQueryRequest {
                query: "SELECT ?name WHERE { ?s <http://schema.org/name> ?name }".to_string(),
                mode: Some(MetadataQueryMode::Local),
                allow_partial: true,
            }),
        )
        .await
        .unwrap();
        let MetadataQueryResult::Solutions(rows) = result.result else {
            panic!("expected solutions");
        };
        rows.into_iter()
            .flat_map(|row| row.into_values())
            .collect::<Vec<_>>()
    };

    let anonymous = query_names(None).await;
    assert!(anonymous.iter().any(|name| name.contains("Lazy Public")));
    assert!(!anonymous.iter().any(|name| name.contains("Lazy Private")));

    let authorized = query_names(Some(test.auth.clone())).await;
    assert!(authorized.iter().any(|name| name.contains("Lazy Public")));
    assert!(authorized.iter().any(|name| name.contains("Lazy Private")));
}

async fn run_search_route(
    state: &Arc<ServerState>,
    auth: &AuthContext,
    query: &str,
    limit: usize,
    cursor: Option<String>,
    mode: Option<MetadataQueryMode>,
) -> ServerResult<SearchResultsResponse> {
    search_metadata(
        State(state.clone()),
        Extension(Some(auth.clone())),
        Extension(None),
        Query(MetadataSearchParams {
            q: query.to_string(),
            conforms_to: None,
            group_id: None,
            limit: Some(limit),
            cursor,
            mode,
        }),
    )
    .await
    .map(|(_, Json(response))| response)
}

// The realm config names the holders, so a node that holds every document answers whole, even
// while it cannot discover the other nodes.
#[tokio::test]
async fn holder_needs_none() {
    let test = setup_state().await;
    let _ = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/discovery-partial".to_string(),
            name: "Discovery Partial Dataset".to_string(),
            description: "discovery failure fixture".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let no_net_ctx = DriverContext {
        net_handle: None,
        ..ctx.as_ref().clone()
    };

    let result = drive(
        run_search_metadata(
            test.state.get_realm_id(),
            test.state.get_node_id(),
            MetadataSearchRequest {
                auth: Some(test.auth.clone()),
                bearer_token: None,
                graph_iris: None,
                query: "Discovery".to_string(),
                conforms_to: None,
                group_id: None,
                limit: Some(10),
                cursor: None,
                mode: Some(ApiQueryMode::Distributed),
                target_nodes: None,
            },
        ),
        &no_net_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.fanout_stats.nodes_queried, 1);
    assert_eq!(result.fanout_stats.nodes_failed, 0);
    assert_eq!(result.hits.len(), 1);
    assert!(!result.truncated);
}

#[tokio::test]
async fn invalid_cursor_rejected() {
    let test = setup_network_state().await;
    let _ = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/alpha".to_string(),
            name: "Alpha Widget".to_string(),
            description: "cursor fixture".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let page = run_search_route(
        &test.state,
        &test.auth,
        "Widget",
        1,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    let cursor = page.next_cursor.clone();

    let malformed = run_search_route(
        &test.state,
        &test.auth,
        "Widget",
        1,
        Some("!!!not-a-cursor!!!".to_string()),
        Some(MetadataQueryMode::Local),
    )
    .await;
    assert!(matches!(malformed, Err(ServerError::BadRequestMessage(_))));

    if let Some(cursor) = cursor {
        let mut tampered = cursor.as_bytes().to_vec();
        let tamper_index = tampered.len() / 2;
        tampered[tamper_index] = if tampered[tamper_index] == b'A' {
            b'B'
        } else {
            b'A'
        };
        let tampered = String::from_utf8(tampered).unwrap();
        let tampered_result = run_search_route(
            &test.state,
            &test.auth,
            "Widget",
            1,
            Some(tampered),
            Some(MetadataQueryMode::Local),
        )
        .await;
        assert!(matches!(
            tampered_result,
            Err(ServerError::BadRequestMessage(_))
        ));

        let mismatched = run_search_route(
            &test.state,
            &test.auth,
            "Different",
            1,
            Some(cursor),
            Some(MetadataQueryMode::Local),
        )
        .await;
        match mismatched {
            Err(ServerError::BadRequestMessage(message)) => {
                assert!(message.contains("does not match query"), "{message}");
            }
            other => panic!("expected a query-mismatch rejection, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn cursor_suppresses_churn() {
    let test = setup_network_state().await;
    for index in 0..5 {
        let _ = create_metadata_document(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Extension(None),
            JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
                group_id: test.group_id.to_string(),
                path: format!("datasets/widget-{index}"),
                name: format!("Widget {index}"),
                description: "churn fixture".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                public: true,
                message: None,
                storage_location: None,
            })),
        )
        .await
        .unwrap();
    }
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let page1 = run_search_route(
        &test.state,
        &test.auth,
        "Widget",
        2,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    let page1_keys: HashSet<(String, String)> = page1
        .hits
        .iter()
        .map(|hit| (hit.graph_iri.clone(), hit.subject_iri.clone()))
        .collect();
    let cursor = page1.next_cursor.clone().expect("more pages remain");

    // Introduce a matching document between pages (churn).
    let _ = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/widget-extra".to_string(),
            name: "Widget Extra".to_string(),
            description: "churn fixture".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let page2 = run_search_route(
        &test.state,
        &test.auth,
        "Widget",
        2,
        Some(cursor),
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    for hit in &page2.hits {
        let key = (hit.graph_iri.clone(), hit.subject_iri.clone());
        assert!(
            !page1_keys.contains(&key),
            "already emitted hits must not repeat under churn"
        );
    }

    let fresh = run_search_route(
        &test.state,
        &test.auth,
        "Widget",
        10,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    assert!(
        fresh
            .hits
            .iter()
            .any(|hit| hit.document_path == "datasets/widget-extra"),
        "a fresh search must surface the churned document"
    );
}

#[tokio::test]
async fn page_size_clamped() {
    let test = setup_network_state().await;
    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/capacity".to_string(),
            name: "Placeholder Dataset".to_string(),
            description: "placeholder".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    let document_id = created.summary.document_id.clone();
    drain_metadata_background(test.state.as_ref()).await;

    let files: String = (0..105)
            .map(|index| {
                format!(
                    r#"{{"@id":"./data/capacity-{index}.txt","@type":"File","name":"Capacity file {index}"}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
    let parts: String = (0..105)
        .map(|index| format!(r#"{{"@id":"./data/capacity-{index}.txt"}}"#))
        .collect::<Vec<_>>()
        .join(",");
    let rocrate = format!(
        r#"{{"@context":"https://w3id.org/ro/crate/1.2/context","@graph":[{{"@id":"ro-crate-metadata.json","@type":"CreativeWork","conformsTo":{{"@id":"https://w3id.org/ro/crate/1.2"}},"about":{{"@id":"https://w3id.org/aruna/{document_id}"}}}},{{"@id":"https://w3id.org/aruna/{document_id}","@type":"Dataset","name":"Capacity Dataset","description":"capacity","datePublished":"2026-01-01","license":{{"@id":"https://creativecommons.org/licenses/by/4.0/"}},"hasPart":[{parts}]}},{files}]}}"#
    );
    let _ = replace_metadata_rocrate(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Path(document_id.clone()),
        JsonBody(ReplaceRoCrateRequest {
            rocrate: serde_json::from_str(&rocrate).unwrap(),
            public: Some(true),
            expected_revision: None,
            message: None,
        }),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let response = run_search_route(
        &test.state,
        &test.auth,
        "Capacity",
        250,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    assert!(
        response.hits.len() <= 100,
        "page size must be clamped to the cap, got {}",
        response.hits.len()
    );
    assert!(
        response.next_cursor.is_some(),
        "a corpus larger than the cap must offer a continuation"
    );

    // A request at exactly the cap fills a full page rather than being reduced.
    let boundary = run_search_route(
        &test.state,
        &test.auth,
        "Capacity",
        100,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    assert_eq!(boundary.hits.len(), 100);
    assert!(boundary.next_cursor.is_some());
}

async fn install_group_auth(test: &TestState, group_id: Ulid) {
    let realm_id = test.state.get_realm_id();
    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: test.auth.user_id,
        realm_id,
    };
    let group_auth =
        GroupAuthorizationDocument::default_group_doc(test.auth.user_id, realm_id, group_id);
    let group = Group {
        display_name: "second-metadata-group".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner: test.auth.user_id,
    };
    let ctx = test.state.get_ctx();
    write_doc(
        &ctx,
        AUTH_KEYSPACE,
        group_id.to_bytes().into(),
        group_auth.to_bytes(&actor).unwrap().into(),
    )
    .await;
    write_doc(
        &ctx,
        GROUP_KEYSPACE,
        group_id.to_bytes().into(),
        group.to_bytes(&actor).unwrap().into(),
    )
    .await;
}

async fn search_group_scoped(
    test: &TestState,
    query: &str,
    group_id: Option<Ulid>,
    limit: usize,
    cursor: Option<String>,
) -> ServerResult<SearchResultsResponse> {
    search_metadata(
        State(test.state.clone()),
        Extension(Some(test.auth.clone())),
        Extension(None),
        Query(MetadataSearchParams {
            q: query.to_string(),
            conforms_to: None,
            group_id: group_id.map(|id| id.to_string()),
            limit: Some(limit),
            cursor,
            mode: Some(MetadataQueryMode::Local),
        }),
    )
    .await
    .map(|(_, Json(response))| response)
}

#[tokio::test]
async fn group_filter_scopes() {
    // Filtered search returns only the named group's hits; unfiltered spans groups.
    let test = setup_network_state().await;
    let other_group = Ulid::generate();
    install_group_auth(&test, other_group).await;
    create_test_document(
        test.state.clone(),
        test.auth.clone(),
        test.group_id,
        "datasets/scoped-alpha",
        "Scoped Alpha",
        true,
    )
    .await;
    create_test_document(
        test.state.clone(),
        test.auth.clone(),
        other_group,
        "datasets/scoped-beta",
        "Scoped Beta",
        true,
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let unfiltered = search_group_scoped(&test, "Scoped", None, 10, None)
        .await
        .unwrap();
    let paths: HashSet<String> = unfiltered
        .hits
        .iter()
        .map(|hit| hit.document_path.clone())
        .collect();
    assert!(paths.contains("datasets/scoped-alpha"));
    assert!(paths.contains("datasets/scoped-beta"));

    let primary = search_group_scoped(&test, "Scoped", Some(test.group_id), 10, None)
        .await
        .unwrap();
    assert_eq!(primary.hits.len(), 1);
    assert_eq!(primary.hits[0].group_id, test.group_id.to_string());
    assert_eq!(primary.hits[0].document_path, "datasets/scoped-alpha");

    let other = search_group_scoped(&test, "Scoped", Some(other_group), 10, None)
        .await
        .unwrap();
    assert_eq!(other.hits.len(), 1);
    assert_eq!(other.hits[0].group_id, other_group.to_string());
}

#[tokio::test]
async fn cursor_binds_filter() {
    // A cursor is bound to its group filter: adding or dropping the filter on
    // replay must be rejected rather than silently paging a different set.
    let test = setup_network_state().await;
    for index in 0..2 {
        create_test_document(
            test.state.clone(),
            test.auth.clone(),
            test.group_id,
            &format!("datasets/bound-{index}"),
            &format!("Bound Widget {index}"),
            true,
        )
        .await;
    }
    drain_metadata_background(test.state.as_ref()).await;
    let ctx = test.state.get_ctx();
    installed_graph_handle(ctx.as_ref())
        .flush_search_updates()
        .await
        .unwrap();

    let filtered = search_group_scoped(&test, "Bound", Some(test.group_id), 1, None)
        .await
        .unwrap();
    let filtered_cursor = filtered.next_cursor.expect("filtered page continues");
    let dropped = search_group_scoped(&test, "Bound", None, 1, Some(filtered_cursor.clone())).await;
    assert!(matches!(dropped, Err(ServerError::BadRequestMessage(_))));

    let plain = search_group_scoped(&test, "Bound", None, 1, None)
        .await
        .unwrap();
    let plain_cursor = plain.next_cursor.expect("plain page continues");
    let added =
        search_group_scoped(&test, "Bound", Some(test.group_id), 1, Some(plain_cursor)).await;
    assert!(matches!(added, Err(ServerError::BadRequestMessage(_))));
}

#[tokio::test]
async fn search_tolerates_pending() {
    let test = setup_state().await;
    let _ = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/pending".to_string(),
            name: "Pending Dataset".to_string(),
            description: "pending fixture".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public: true,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();

    // Search before draining the projection queue: it must not 5xx, and any
    // hit that does surface must still carry an enriched, non-empty title.
    let response = run_search_route(
        &test.state,
        &test.auth,
        "Pending",
        10,
        None,
        Some(MetadataQueryMode::Local),
    )
    .await
    .unwrap();
    for hit in &response.hits {
        assert!(!hit.title.is_empty(), "title must always be populated");
    }
}

async fn references_route(
    test: &TestState,
    auth: Option<AuthContext>,
    iri: &str,
    predicate: Option<&str>,
    limit: Option<usize>,
    resolve: bool,
) -> ServerResult<MetadataReferencesResponse> {
    metadata_references(
        State(test.state.clone()),
        RealmAuth(crate::auth::require_realm_auth(&test.state, auth)?),
        Extension(None),
        Query(MetadataReferencesParams {
            iri: iri.to_string(),
            predicate: predicate.map(str::to_string),
            limit,
            resolve,
            after: None,
        }),
    )
    .await
    .map(|(_, Json(response))| response)
}

async fn preflight_route(
    test: &TestState,
    auth: Option<AuthContext>,
    target: PreflightTargetBody,
    mode: MetadataQueryMode,
    allow_partial: bool,
    limit: Option<usize>,
    cursor: Option<String>,
) -> ServerResult<PreflightResponse> {
    metadata_reference_preflight(
        State(test.state.clone()),
        RealmAuth(crate::auth::require_realm_auth(&test.state, auth)?),
        Extension(None),
        JsonBody(PreflightBody {
            target,
            mode: Some(mode),
            allow_partial,
            limit,
            cursor,
        }),
    )
    .await
    .map(|(_, Json(response))| response)
}

fn preflight_w3id(hash: [u8; 32]) -> String {
    format!("https://w3id.org/aruna/data/{}", hex::encode(hash))
}

async fn create_linking_doc(
    test: &TestState,
    auth: AuthContext,
    group_id: Ulid,
    path: &str,
    name: &str,
    public: bool,
    links: &[(&str, &str)],
) -> String {
    let mut root = serde_json::Map::new();
    root.insert("@id".to_string(), json!("urn:aruna-test:root"));
    root.insert("@type".to_string(), json!("Dataset"));
    root.insert("name".to_string(), json!(name));
    root.insert("description".to_string(), json!("Reference lookup fixture"));
    root.insert("datePublished".to_string(), json!("2026-01-01"));
    root.insert(
        "license".to_string(),
        json!({ "@id": "https://creativecommons.org/licenses/by/4.0/" }),
    );
    for (predicate, object) in links {
        root.insert((*predicate).to_string(), json!({ "@id": object }));
    }
    let rocrate = json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                "about": { "@id": "urn:aruna-test:root" }
            },
            Value::Object(root)
        ]
    });
    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(auth),
        Extension(None),
        JsonBody(CreateMetadataRequest::RoCrate(CreateRoCrateRequest {
            group_id: group_id.to_string(),
            path: path.to_string(),
            public,
            rocrate,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    created.summary.document_id
}

async fn seed_owned_group(test: &TestState, group_id: Ulid, owner: aruna_core::user::id::UserId) {
    let realm_id = test.state.get_realm_id();
    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    let group_auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let group = Group {
        display_name: "foreign-metadata-group".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner,
    };
    let ctx = test.state.get_ctx();
    write_doc(
        &ctx,
        AUTH_KEYSPACE,
        group_id.to_bytes().into(),
        group_auth.to_bytes(&actor).unwrap().into(),
    )
    .await;
    write_doc(
        &ctx,
        GROUP_KEYSPACE,
        group_id.to_bytes().into(),
        group.to_bytes(&actor).unwrap().into(),
    )
    .await;
}

#[tokio::test]
async fn references_lists_docs() {
    let test = setup_state().await;
    let alpha = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/alpha",
        "Alpha",
        true,
        &[("license", "https://example.test/target-a")],
    )
    .await;
    create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/beta",
        "Beta",
        true,
        &[("license", "https://example.test/target-b")],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let response = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/target-a",
        None,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(response.references.len(), 1);
    let entry = &response.references[0];
    assert_eq!(entry.document_id, alpha);
    assert_eq!(entry.document_path, "datasets/alpha");
    assert_eq!(
        entry.predicate.as_deref(),
        Some("http://schema.org/license")
    );
    assert_eq!(entry.title.as_deref(), Some("Alpha"));
    assert!(!entry.subject_iris.is_empty());
}

#[tokio::test]
async fn references_filters_predicate() {
    let test = setup_state().await;
    let doc = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/linker",
        "Linker",
        true,
        &[
            ("license", "https://example.test/shared"),
            ("creator", "https://example.test/shared"),
        ],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let all = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/shared",
        None,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(all.references.len(), 2);
    let predicates: HashSet<String> = all
        .references
        .iter()
        .filter_map(|r| r.predicate.clone())
        .collect();
    assert!(predicates.contains("http://schema.org/license"));
    assert!(predicates.contains("http://schema.org/creator"));

    let filtered = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/shared",
        Some("http://schema.org/license"),
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(filtered.references.len(), 1);
    assert_eq!(
        filtered.references[0].predicate.as_deref(),
        Some("http://schema.org/license")
    );
    assert_eq!(filtered.references[0].document_id, doc);
}

#[tokio::test]
async fn references_omits_unauthorized() {
    // A private backlink from a group the caller cannot read is dropped.
    let test = setup_state().await;
    let realm_id = test.state.get_realm_id();
    let foreign_user = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let foreign_group = Ulid::generate();
    seed_owned_group(&test, foreign_group, foreign_user).await;
    let foreign_auth = AuthContext {
        user_id: foreign_user,
        realm_id,
        path_restrictions: None,
        session: None,
    };

    let visible = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/visible",
        "Visible",
        true,
        &[("license", "https://example.test/shared")],
    )
    .await;
    let hidden = create_linking_doc(
        &test,
        foreign_auth.clone(),
        foreign_group,
        "datasets/hidden",
        "Hidden",
        false,
        &[("license", "https://example.test/shared")],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let caller = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/shared",
        None,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(caller.references.len(), 1);
    assert_eq!(caller.references[0].document_id, visible);

    // The owner sees the hidden doc, proving the filter is authorization.
    let owner = references_route(
        &test,
        Some(foreign_auth),
        "https://example.test/shared",
        None,
        None,
        false,
    )
    .await
    .unwrap();
    let ids: HashSet<String> = owner
        .references
        .iter()
        .map(|r| r.document_id.clone())
        .collect();
    assert!(ids.contains(&hidden));
    assert!(ids.contains(&visible));
}

#[tokio::test]
async fn references_resolves_graph() {
    let test = setup_state().await;
    let doc = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/graphdoc",
        "Graph Doc",
        true,
        &[],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;
    let graph_iri = format!("https://w3id.org/aruna/{doc}");

    let response = references_route(&test, Some(test.auth.clone()), &graph_iri, None, None, true)
        .await
        .unwrap();
    assert_eq!(response.references.len(), 1);
    let entry = &response.references[0];
    assert_eq!(entry.document_id, doc);
    assert_eq!(entry.graph_iri, graph_iri);
    assert!(entry.predicate.is_none());
    assert!(entry.subject_iris.is_empty());
    assert_eq!(entry.title.as_deref(), Some("Graph Doc"));
}

#[tokio::test]
async fn references_unknown_empty() {
    let test = setup_state().await;
    create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/any",
        "Any",
        true,
        &[("license", "https://example.test/known")],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let response = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/absent",
        None,
        None,
        false,
    )
    .await
    .unwrap();
    assert!(response.references.is_empty());
}

#[tokio::test]
async fn references_requires_auth() {
    let test = setup_state().await;
    let result = references_route(&test, None, "https://example.test/x", None, None, false).await;
    assert!(matches!(result, Err(ServerError::Unauthorized)));
}

#[tokio::test]
async fn references_clamps_limit() {
    // limit 0 clamps up to 1; a small limit caps the returned backlinks.
    let test = setup_state().await;
    create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/one",
        "One",
        true,
        &[("license", "https://example.test/shared")],
    )
    .await;
    create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/two",
        "Two",
        true,
        &[("license", "https://example.test/shared")],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let clamped = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/shared",
        None,
        Some(0),
        false,
    )
    .await
    .unwrap();
    assert_eq!(clamped.references.len(), 1);

    let full = references_route(
        &test,
        Some(test.auth.clone()),
        "https://example.test/shared",
        None,
        Some(100),
        false,
    )
    .await
    .unwrap();
    assert_eq!(full.references.len(), 2);
}

#[tokio::test]
async fn preflight_distinguishes_states() {
    let test = setup_state().await;
    let w3id = preflight_w3id([31u8; 32]);
    let target = || PreflightTargetBody::ContentW3ids {
        content_w3ids: vec![w3id.clone()],
        remove_resolvable_locations: false,
    };

    let no_references = preflight_route(
        &test,
        Some(test.auth.clone()),
        target(),
        MetadataQueryMode::Local,
        true,
        None,
        None,
    )
    .await
    .unwrap();
    assert!(no_references.complete);
    assert!(no_references.targets[0].visible_references.is_empty());
    assert!(!no_references.targets[0].hidden_references_exist);
    assert!(!no_references.coverage.realm_coverage_complete);
    let excluded_forms = no_references
        .coverage
        .excluded_forms
        .iter()
        .map(|excluded| excluded.form.as_str())
        .collect::<HashSet<_>>();
    assert_eq!(
        excluded_forms,
        HashSet::from([
            "literal_content_url",
            "imported_relative_identity",
            "imported_external_identity",
        ])
    );

    create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/pending-preflight",
        "Pending preflight",
        true,
        &[("license", &w3id)],
    )
    .await;
    let incomplete = preflight_route(
        &test,
        Some(test.auth.clone()),
        target(),
        MetadataQueryMode::Local,
        true,
        None,
        None,
    )
    .await
    .unwrap();
    assert!(!incomplete.complete);
    assert!(
        incomplete
            .coverage
            .node_freshness
            .iter()
            .any(|freshness| { matches!(freshness.index_state.as_str(), "pending" | "mixed") })
    );
    let strict = preflight_route(
        &test,
        Some(test.auth.clone()),
        target(),
        MetadataQueryMode::Local,
        false,
        None,
        None,
    )
    .await;
    assert!(matches!(strict, Err(ServerError::ServiceUnavailable)));

    let unauthorized = preflight_route(
        &test,
        None,
        target(),
        MetadataQueryMode::Local,
        true,
        None,
        None,
    )
    .await;
    assert!(matches!(unauthorized, Err(ServerError::Unauthorized)));
}

#[tokio::test]
async fn hidden_references_concealed() {
    let test = setup_state().await;
    let realm_id = test.state.get_realm_id();
    let foreign_user = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let foreign_group = Ulid::generate();
    seed_owned_group(&test, foreign_group, foreign_user).await;
    let foreign_auth = AuthContext {
        user_id: foreign_user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let w3id = preflight_w3id([32u8; 32]);
    let visible_id = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/visible-preflight",
        "Visible preflight",
        true,
        &[("license", &w3id)],
    )
    .await;
    let hidden_id = create_linking_doc(
        &test,
        foreign_auth,
        foreign_group,
        "datasets/hidden-preflight",
        "Restricted preflight secret",
        false,
        &[("license", &w3id)],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let response = preflight_route(
        &test,
        Some(test.auth.clone()),
        PreflightTargetBody::ContentW3ids {
            content_w3ids: vec![w3id],
            remove_resolvable_locations: false,
        },
        MetadataQueryMode::Local,
        true,
        None,
        None,
    )
    .await
    .unwrap();
    let target = &response.targets[0];
    assert!(target.hidden_references_exist);
    assert_eq!(target.visible_references.len(), 1);
    assert_eq!(target.visible_references[0].document_id, visible_id);
    let serialized = serde_json::to_string(&response).unwrap();
    assert!(!serialized.contains(&hidden_id));
    assert!(!serialized.contains("Restricted preflight secret"));
    assert!(!serialized.contains("hidden_references_count"));
}

#[tokio::test]
async fn preflight_finds_ids() {
    let test = setup_state().await;
    test.state
        .register_s3_interface("127.0.0.1:9000".parse().unwrap(), "https://s3.example.test")
        .await;
    let bucket = "preflight-bucket";
    let key = "folder/file.bin";
    let hash = [33u8; 32];
    let version_id = Ulid::generate();
    let ctx = test.state.get_ctx();
    let bucket_info = BucketInfo {
        group_id: test.group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: test.auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    write_doc(
        &ctx,
        S3_BUCKET_KEYSPACE,
        bucket.as_bytes().into(),
        bucket_info.to_bytes().unwrap().into(),
    )
    .await;
    write_doc(
        &ctx,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new(bucket, key).to_bytes().unwrap().into(),
        CurrentVersionPointer::new(version_id)
            .to_bytes()
            .unwrap()
            .into(),
    )
    .await;
    write_doc(
        &ctx,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version_id)
            .to_bytes()
            .unwrap()
            .into(),
        BlobVersion::materialized(
            hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            test.auth.user_id,
            None,
        )
        .to_bytes()
        .unwrap()
        .into(),
    )
    .await;
    write_doc(
        &ctx,
        PATHS_INDEX_KEYSPACE,
        HashIndex::new(
            hash,
            version_id,
            test.state.get_realm_id(),
            test.group_id,
            test.state.get_node_id(),
            bucket,
            key,
        )
        .to_bytes()
        .unwrap()
        .into(),
        Vec::<u8>::new().into(),
    )
    .await;
    let document_id = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/legacy-s3-reference",
        "Legacy S3 reference",
        true,
        &[("license", &format!("s3://{bucket}/{key}"))],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;

    let response = preflight_route(
        &test,
        Some(test.auth.clone()),
        PreflightTargetBody::BucketPrefix {
            bucket: bucket.to_string(),
            prefix: Some("folder/".to_string()),
            operation: PreflightStorageBody::AllVersionsPurge,
        },
        MetadataQueryMode::Local,
        true,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(response.targets.len(), 1);
    let target = &response.targets[0];
    assert_eq!(target.content_w3id, Some(preflight_w3id(hash)));
    assert_eq!(target.location_iri, None);
    assert_eq!(target.targeted_versions.len(), 1);
    assert_eq!(target.visible_references[0].document_id, document_id);
    assert!(target.would_remove_location);
    assert!(response.coverage.path_style_complete);
}

// A key whose bytes were never read is a target by its location, so its s3 backlinks are found
// and resolution is complete; coverage names the content w3ids that cannot be searched.
#[tokio::test]
async fn preflight_locates_unread() {
    let test = setup_state().await;
    let (bucket, key) = ("unread-bucket", "genomes/b.fna");
    let version_id = Ulid::generate();
    let ctx = test.state.get_ctx();
    let bucket_info = BucketInfo {
        group_id: test.group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: test.auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let pending = BlobVersion::pending(
        ArchiveKey::new(Ulid::generate(), BackendRef::node_default()),
        SystemTime::UNIX_EPOCH,
        test.auth.user_id,
        None,
    );
    let rows = [
        (
            S3_BUCKET_KEYSPACE,
            bucket.as_bytes().to_vec(),
            bucket_info.to_bytes().unwrap(),
        ),
        (
            BLOB_HEAD_KEYSPACE,
            BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
            CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
        ),
        (
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
            pending.to_bytes().unwrap(),
        ),
    ];
    for (key_space, row, value) in rows {
        write_doc(&ctx, key_space, row.into(), value.into()).await;
    }
    let document_id = create_linking_doc(
        &test,
        test.auth.clone(),
        test.group_id,
        "datasets/unread-reference",
        "Unread reference",
        true,
        &[("license", &format!("s3://{bucket}/{key}"))],
    )
    .await;
    drain_metadata_background(test.state.as_ref()).await;
    let purge = || PreflightTargetBody::BucketPrefix {
        bucket: bucket.to_string(),
        prefix: Some(key.to_string()),
        operation: PreflightStorageBody::AllVersionsPurge,
    };

    // Without an S3 endpoint no path-style IRI of the key is queried, so coverage says so.
    let mode = || MetadataQueryMode::Local;
    let auth = Some(test.auth.clone());
    let response = preflight_route(&test, auth.clone(), purge(), mode(), true, None, None)
        .await
        .unwrap();
    assert!(!response.coverage.path_style_complete);
    assert!(!response.targets[0].would_remove_location);

    test.state
        .register_s3_interface("127.0.0.1:9000".parse().unwrap(), "https://s3.example.test")
        .await;
    let response = preflight_route(&test, auth, purge(), mode(), true, None, None)
        .await
        .unwrap();
    assert!(response.coverage.path_style_complete);
    assert_eq!(response.targets.len(), 1);
    let target = &response.targets[0];
    assert_eq!(target.content_w3id, None);
    assert_eq!(
        target.location_iri.as_deref(),
        Some("s3://unread-bucket/genomes/b.fna")
    );
    assert_eq!(target.visible_references[0].document_id, document_id);
    assert!(target.would_remove_location);
    assert!(response.coverage.target_resolution_complete);
    let excluded = response.coverage.excluded_forms.iter();
    assert!(
        excluded
            .map(|form| form.form.as_str())
            .any(|form| form == "unread_content_w3id")
    );
}

async fn setup_closed_storage() -> Arc<ServerState> {
    let (storage_handle, receivers) = storage::handle::StorageHandle::new();
    drop(receivers);

    let realm_id = test_realm_id(3);
    let node_id = iroh::SecretKey::from_bytes(&[14u8; 32]).public();
    Arc::new(
        ServerState::new(
            Arc::new(DriverContext {
                storage_handle,
                net_handle: None,
                blob_handle: None,
                graph_handle: None,
                task_handle: None,
                compute_handle: None,
                outbound_handle: None,
                vfs_handle: None,
                jobs_runtime: None,
                query_handle: None,
            }),
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    )
}

/// Route-family contract tests for D016/D017: every protected metadata route
/// runs in-process for the unauthenticated, foreign-realm, stranger, allowed,
/// and public cases, and a refusal leaves evidence that no write happened.
mod authorization {
    use super::*;

    fn foreign_auth() -> AuthContext {
        let realm_id = RealmId::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[99u8; 32])
                .verifying_key()
                .to_bytes(),
        );
        AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    fn stranger_auth(state: &ServerState) -> AuthContext {
        let realm_id = state.get_realm_id();
        AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    fn scaffold(group_id: Ulid, path: &str, public: bool) -> CreateMetadataRequest {
        CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: group_id.to_string(),
            path: path.to_string(),
            name: "Authorization fixture".to_string(),
            description: "a refused write must leave no trace".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
            public,
            message: None,
            storage_location: None,
        })
    }

    async fn create(
        test: &TestState,
        auth: Option<AuthContext>,
        path: &str,
        public: bool,
    ) -> ServerResult<(StatusCode, Json<CreateMetadataResponse>)> {
        create_metadata_document(
            State(test.state.clone()),
            RealmAuth(crate::auth::require_realm_auth(&test.state, auth)?),
            Extension(None),
            JsonBody(scaffold(test.group_id, path, public)),
        )
        .await
    }

    async fn document_count(test: &TestState) -> usize {
        drain_metadata_background(test.state.as_ref()).await;
        run_document_list(
            &test.state,
            (Some(test.auth.clone()), None),
            ListMetadataQuery::default(),
            None,
        )
        .await
        .unwrap()
        .documents
        .len()
    }

    #[tokio::test]
    async fn unauthorized_create_denied() {
        let test = setup_network_state().await;
        let denied = create(&test, None, "datasets/anonymous", false).await;
        assert!(matches!(denied, Err(ServerError::Unauthorized)));
        assert_eq!(document_count(&test).await, 0);
    }

    #[tokio::test]
    async fn foreign_create_denied() {
        let test = setup_network_state().await;
        let denied = create(&test, Some(foreign_auth()), "datasets/foreign", false).await;
        assert!(matches!(denied, Err(ServerError::Forbidden)));
        assert_eq!(document_count(&test).await, 0);
    }

    #[tokio::test]
    async fn stranger_create_denied() {
        let test = setup_network_state().await;
        let denied = create(
            &test,
            Some(stranger_auth(&test.state)),
            "datasets/stranger",
            false,
        )
        .await;
        assert!(matches!(denied, Err(ServerError::Forbidden)));
        assert_eq!(document_count(&test).await, 0);
    }

    #[tokio::test]
    async fn member_create_allowed() {
        let test = setup_network_state().await;
        let (status, Json(created)) =
            create(&test, Some(test.auth.clone()), "datasets/allowed", false)
                .await
                .unwrap();
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created.summary.group_id, test.group_id.to_string());
        assert_eq!(document_count(&test).await, 1);
    }

    #[tokio::test]
    async fn stranger_delete_denied() {
        let test = setup_network_state().await;
        let (_, Json(created)) = create(&test, Some(test.auth.clone()), "datasets/guarded", false)
            .await
            .unwrap();
        drain_metadata_background(test.state.as_ref()).await;
        let document_id = created.summary.document_id.clone();

        let denied = delete_metadata_document(
            State(test.state.clone()),
            RealmAuth(stranger_auth(&test.state)),
            Extension(None),
            Path(document_id.clone()),
        )
        .await;
        assert!(matches!(denied, Err(ServerError::Forbidden)));

        let still_readable = get_metadata_document(
            State(test.state.clone()),
            Extension(Some(test.auth.clone())),
            Extension(None),
            Path(document_id),
        )
        .await
        .unwrap();
        assert_eq!(still_readable.1.0.document_id, created.summary.document_id);
    }

    #[tokio::test]
    async fn read_visibility() {
        let test = setup_network_state().await;
        let (_, Json(public)) = create(&test, Some(test.auth.clone()), "datasets/public", true)
            .await
            .unwrap();
        let (_, Json(private)) = create(&test, Some(test.auth.clone()), "datasets/private", false)
            .await
            .unwrap();
        drain_metadata_background(test.state.as_ref()).await;

        let anonymous_public = get_metadata_document(
            State(test.state.clone()),
            Extension(None),
            Extension(None),
            Path(public.summary.document_id),
        )
        .await;
        assert!(
            anonymous_public.is_ok(),
            "an intentionally public document is readable anonymously"
        );

        let anonymous_private = get_metadata_document(
            State(test.state.clone()),
            Extension(None),
            Extension(None),
            Path(private.summary.document_id),
        )
        .await;
        assert!(
            matches!(anonymous_private, Err(ServerError::NotFound)),
            "a private document stays hidden from anonymous readers"
        );
    }
}

#[tokio::test]
async fn lookup_hides_private() {
    use crate::routes::pid::{
        LookupQuery, SecondaryKindView, list_persistent_ids, lookup_identifier,
    };
    use aruna_core::structs::secondary_id::{
        IdentifierOrigin, SecondaryIdKind, SecondaryIdentifier,
    };
    let test = setup_network_state().await;
    let (_, Json(created)) = create_metadata_document(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: test.group_id.to_string(),
            path: "datasets/imported".to_string(),
            name: "Imported".to_string(),
            description: "Imported from a repository".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
            public: false,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(test.state.as_ref()).await;
    let document_id = Ulid::from_string(&created.summary.document_id).unwrap();
    let identifiers = vec![
        SecondaryIdentifier::new(
            SecondaryIdKind::Doi,
            "10.5281/Zenodo.42",
            None,
            IdentifierOrigin::Imported,
        )
        .unwrap(),
        SecondaryIdentifier::new(
            SecondaryIdKind::InvenioParent,
            "abcde-12345",
            Some("https://zenodo.org/api/"),
            IdentifierOrigin::Published,
        )
        .unwrap(),
    ];
    use aruna_ops_data::metadata::persistent_id::forward::{PidRouteOperation, outcome_mapping};
    let ctx = test.state.get_ctx();
    let request = aruna_core::metadata::protocol::PersistentIdRequest::AddIdentifiers {
        identifiers,
        occurred_at_ms: aruna_clock::unix_timestamp_millis(),
    };
    let node = (
        test.state.get_realm_id(),
        ctx.node_and_realm().map(|(node, _)| node),
    );
    let caller = (None, Some(test.auth.clone()));
    let add = PidRouteOperation::new(node, document_id, request, caller);
    let (_, changed) = aruna_runner::driver::drive(add, ctx.as_ref())
        .await
        .and_then(outcome_mapping)
        .unwrap();
    assert!(changed);

    let lookup = |auth: Option<AuthContext>, value: &str| {
        lookup_identifier(
            State(test.state.clone()),
            Extension(auth),
            Extension(None),
            Query(LookupQuery {
                kind: SecondaryKindView::Doi,
                value: value.to_string(),
                endpoint: None,
            }),
        )
    };
    let Json(found) = lookup(Some(test.auth.clone()), "https://doi.org/10.5281/zenodo.42")
        .await
        .unwrap();
    let found = serde_json::to_value(found).unwrap();
    assert_eq!(
        found,
        serde_json::json!({
            "matches": [{
                "document_id": document_id.to_string(),
                "origin": "imported",
                "pid": format!("https://w3id.org/aruna/{document_id}")
            }],
            "incomplete": false
        })
    );
    let stranger = AuthContext {
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), test.auth.realm_id),
        ..test.auth.clone()
    };
    for auth in [None, Some(stranger.clone())] {
        let hidden = lookup(auth, "doi:10.5281/zenodo.42").await;
        assert!(matches!(hidden, Err(ServerError::NotFound)));
    }
    let missing = lookup(Some(test.auth.clone()), "10.5281/zenodo.43").await;
    assert!(matches!(missing, Err(ServerError::NotFound)));

    let Json(listed) = list_persistent_ids(
        State(test.state.clone()),
        Extension(Some(test.auth.clone())),
        Path(document_id.to_string()),
    )
    .await
    .unwrap();
    let listed = serde_json::to_value(listed).unwrap();
    assert_eq!(
        listed[0]["secondary_identifiers"],
        serde_json::json!([
            {"kind": "doi", "value": "10.5281/zenodo.42", "origin": "imported"},
            {"kind": "invenio_parent", "value": "abcde-12345", "endpoint": "https://zenodo.org/api",
                "origin": "published"}
        ])
    );
    // The private status stays hidden from an anonymous caller and refused to a stranger.
    let list = |auth| {
        let path = Path(document_id.to_string());
        list_persistent_ids(State(test.state.clone()), Extension(auth), path)
    };
    assert!(matches!(list(None).await, Err(ServerError::NotFound)));
    assert!(matches!(
        list(Some(stranger)).await,
        Err(ServerError::Forbidden)
    ));
}

// Matches found while another node failed come back with `incomplete`; without matches the
// same failure is a retryable 503 instead of a 404.
#[test]
fn lookup_flags_incomplete() {
    use crate::routes::pid::lookup_view;
    use aruna_core::metadata::api::IdentifierMatch;
    use aruna_core::structs::secondary_id::IdentifierOrigin;
    let document_id = Ulid::from_bytes([7; 16]);
    let found = vec![IdentifierMatch {
        document_id,
        pid: None,
        origin: IdentifierOrigin::Imported,
    }];
    let view = serde_json::to_value(lookup_view(found, true).unwrap()).unwrap();
    assert_eq!(
        view,
        serde_json::json!({
            "matches": [{"document_id": document_id.to_string(), "origin": "imported"}],
            "incomplete": true
        })
    );
    assert!(matches!(
        lookup_view(Vec::new(), true),
        Err(ServerError::ServiceUnavailable)
    ));
    assert!(matches!(
        lookup_view(Vec::new(), false),
        Err(ServerError::NotFound)
    ));
}

#[tokio::test]
async fn negotiates_bare_crate() {
    // A client asking for JSON-LD gets the crate itself; others keep the wrapper object.
    use axum::http::{HeaderMap, HeaderValue, header};
    let test = setup_state().await;
    let link = "https://example.org/negotiated/";
    let document_id = crate::tests::datasets::describe(&test, "negotiated", true, link).await;
    let export = |accept: &'static str| {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, HeaderValue::from_static(accept));
        negotiated_rocrate(
            State(test.state.clone()),
            Extension(None),
            Extension(None),
            headers,
            Path(document_id.to_string()),
            Query(RoCrateExportParams {
                view: None,
                limit: None,
                offset: None,
                after: None,
                here: false,
            }),
        )
    };
    let read = |response: axum::response::Response| async move {
        let typed = response.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .to_string();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (typed, serde_json::from_slice::<Value>(&body).unwrap())
    };
    let (typed, bare) = read(export("application/ld+json").await.unwrap()).await;
    assert_eq!(typed, "application/ld+json");
    assert!(bare.get("@graph").is_some(), "{bare}");
    let (typed, wrapped) = read(export("application/json").await.unwrap()).await;
    assert_eq!(typed, "application/json");
    assert!(wrapped["rocrate"].get("@graph").is_some(), "{wrapped}");
}

#[tokio::test]
async fn visitor_lists_public() {
    // Signed out, the realm-wide list in recent order pages through public datasets only.
    use crate::tests::datasets::describe;
    let test = setup_state().await;
    let first = describe(&test, "visible/one", true, "https://example.org/one/").await;
    describe(&test, "hidden/two", false, "https://example.org/two/").await;
    let second = describe(&test, "visible/three", true, "https://example.org/three/").await;
    let page = |offset| {
        list_all_documents(
            State(test.state.clone()),
            Extension(None),
            Extension(None),
            Query(ListMetadataQuery {
                limit: Some(1),
                offset: Some(offset),
                order: Some("recent".to_string()),
                ..Default::default()
            }),
        )
    };
    let mut seen = Vec::new();
    for offset in 0..3 {
        let (_, Json(listed)) = page(offset).await.unwrap();
        seen.extend(
            listed
                .documents
                .into_iter()
                .map(|document| document.document_id),
        );
    }
    assert_eq!(seen, vec![second.to_string(), first.to_string()]);
}

#[tokio::test]
async fn body_errors_documented() {
    // An unknown body field answers the documented 400 with an ErrorResponse on both routes,
    // while a body sent without a JSON content type keeps its 415.
    use crate::auth::ValidatedBearer;
    use crate::error::ErrorResponse;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, header};
    use tower::ServiceExt;

    let test = setup_state().await;
    let (router, _) = super::router().split_for_parts();
    let router = router
        .layer(Extension(Some(test.auth.clone())))
        .layer(Extension(Option::<ValidatedBearer>::None))
        .with_state(test.state.clone());
    let send = |uri: &str, content_type: &str, body: String| {
        let request = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::from(body))
            .unwrap();
        router.clone().oneshot(request)
    };
    let scaffold = json!({
        "group_id": test.group_id.to_string(),
        "path": "datasets/unknown-field",
        "name": "Unknown field",
        "description": "Carries a field the scaffold does not take",
        "date_published": "2026-01-01",
        "colour": "blue"
    })
    .to_string();
    let export = format!("/metadata/{}/rocrate/exports", Ulid::generate());
    let bodies = [
        ("/metadata", scaffold.clone()),
        (export.as_str(), json!({ "colour": "blue" }).to_string()),
    ];
    for (uri, body) in bodies {
        let response = send(uri, "application/json", body).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let error: ErrorResponse = serde_json::from_slice(&bytes).unwrap();
        assert!(error.error.contains("colour"), "{uri}: {}", error.error);
    }

    let response = send("/metadata", "text/plain", scaffold).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn missing_field_rejected() {
    // An empty object lacks the one required field of each body; the route answers 400 with an
    // ErrorResponse that names the field.
    use crate::auth::ValidatedBearer;
    use crate::error::ErrorResponse;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, header};
    use tower::ServiceExt;

    let test = setup_state().await;
    let (router, _) = super::router().split_for_parts();
    let router = router
        .layer(Extension(Some(test.auth.clone())))
        .layer(Extension(Option::<ValidatedBearer>::None))
        .with_state(test.state.clone());
    let id = Ulid::generate();
    let routes = [
        ("PUT", format!("/metadata/{id}/rocrate"), "rocrate"),
        ("POST", format!("/metadata/{id}/sparql/query"), "query"),
        ("POST", "/metadata/sparql/query".to_string(), "query"),
    ];
    for (method, uri, field) in routes {
        let request = Request::builder()
            .method(method)
            .uri(uri.as_str())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let error: ErrorResponse = serde_json::from_slice(&bytes).unwrap();
        assert!(
            error.error.contains(&format!("missing field `{field}`")),
            "{uri}: {}",
            error.error
        );
    }
}
