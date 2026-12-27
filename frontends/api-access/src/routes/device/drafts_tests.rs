//! Tests draft preview refusals, unchecked validation marks, and draft state mapping.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{DeviceDraft, QueueDraftRequest, get_draft, list_drafts, preview_draft, queue_draft};
use crate::auth::OwnerAuth;
use crate::error::{JsonBody, ServerError};
use crate::metadata::model::ProfilePreviewRequest;
use crate::server::state::ServerState;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::user::id::UserId;
use aruna_ops_data::device::enqueue_draft::{EnqueueDraftInput, EnqueueDraftOperation};
use aruna_ops_data::device::publish_queue::{PublishEntry, PublishState};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::extract::{Path, State};
use axum::{Extension, Json};
use std::sync::Arc;
use ulid::Ulid;

/// A user node enrolled for `owner`, holding only the realm configuration.
async fn user_node() -> (tempfile::TempDir, Arc<ServerState>, AuthContext) {
    let dir = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let owner = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
    let graph = aruna_rdf_graph::GraphHandle::open(
        dir.path().join("metadata"),
        node_id,
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage.install_metadata_indexes(dir.path().join("metadata"));
    let state = Arc::new(
        ServerState::new(
            Arc::new(DriverContext {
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
            }),
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await,
    );
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::User { owner });
    let event = state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: realm_id.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let auth = AuthContext {
        user_id: owner,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    (dir, state, auth)
}

#[tokio::test]
async fn preview_refuses_group() {
    // Owning the device does not prove READ on an arbitrary group's Profiles.
    let (_dir, state, auth) = user_node().await;

    let result = preview_draft(
        State(state),
        OwnerAuth(auth),
        JsonBody(ProfilePreviewRequest {
            rocrate: serde_json::json!({
                "@context": "https://w3id.org/ro/crate/1.2/context",
                "@graph": []
            }),
            group_id: Some(Ulid::generate().to_string()),
            public: false,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn preview_marks_unchecked() {
    let (_dir, state, auth) = user_node().await;
    let file = format!("https://w3id.org/aruna/data/{}", "09".repeat(32));
    let (_, Json(preview)) = preview_draft(
            State(state), OwnerAuth(auth), JsonBody(ProfilePreviewRequest {
                rocrate: serde_json::json!({
                    "@context": "https://w3id.org/ro/crate/1.3/context",
                    "@graph": [
                        {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                         "about": {"@id": "./"}, "conformsTo": {"@id": "https://w3id.org/ro/crate/1.3"}},
                        {"@id": "./", "@type": "Dataset", "name": "Draft", "description": "Draft",
                         "datePublished": "2026-09-08", "hasPart": {"@id": file}},
                        {"@id": file, "@type": "File"}
                    ]
                }),
                group_id: None, public: true,
            }),
        ).await.unwrap();
    assert_eq!(preview.restricted_files_complete, Some(false));
    assert!(preview.restricted_files.is_empty());
    assert_eq!(
        serde_json::to_value(preview).unwrap()["restricted_files_complete"],
        false
    );
}

// A value that the realm would drop is refused before the draft waits, and the preview names it.
#[tokio::test]
async fn invalid_values_refused() {
    let (_dir, state, auth) = user_node().await;
    for (language, valid) in [("en", true), ("not a tag", false)] {
        let rocrate = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                 "about": {"@id": "./"}, "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}},
                {"@id": "./", "@type": "Dataset", "description": "Draft",
                 "name": "Draft", "keywords": {"@value": "Draft", "@language": language},
                 "license": {"@id": "https://creativecommons.org/publicdomain/zero/1.0/"},
                 "datePublished": "2026-09-08"}
            ]
        });
        let asked = ProfilePreviewRequest {
            rocrate: rocrate.clone(),
            group_id: None,
            public: false,
        };
        let owner = OwnerAuth(auth.clone());
        let preview = preview_draft(State(state.clone()), owner, JsonBody(asked)).await;
        let (_, Json(preview)) = preview.unwrap();
        let mut codes = preview.structural_violations.iter().map(|v| &v.code);
        let named = codes.any(|code| code == "invalid_language");
        assert_eq!((preview.accepted, named), (valid, !valid));
        let draft = QueueDraftRequest {
            group_id: Ulid::generate().to_string(),
            path: "/notes".to_string(),
            public: false,
            rocrate,
        };
        let owner = OwnerAuth(auth.clone());
        let queued = queue_draft(
            State(state.clone()),
            owner,
            Extension(None),
            JsonBody(draft),
        );
        match queued.await {
            Ok(_) => assert!(valid),
            Err(ServerError::MetadataValidation(_)) => assert!(!valid),
            Err(error) => panic!("{error}"),
        }
    }
    let listed = list_drafts(State(state), OwnerAuth(auth)).await.unwrap();
    assert_eq!(listed.0.drafts.len(), 1);
}

fn entry() -> PublishEntry {
    PublishEntry::new(
        Ulid::generate(),
        UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
        Ulid::generate(),
        "/notes".to_string(),
        true,
        "{}".to_string(),
        aruna_clock::unix_timestamp_millis(),
    )
}

#[tokio::test]
async fn draft_keeps_text() {
    // The owner reads the text of one draft back, also when the realm refused it for good.
    let (_dir, state, auth) = user_node().await;
    let mut refused = entry();
    refused.jsonld = r#"{"@graph":[{"@id":"./","name":"Offline"}]}"#.to_string();
    refused.state = PublishState::Failed {
        reason: "denied".to_string(),
        retryable: false,
        document_id: None,
    };
    let draft_id = refused.draft_id.to_string();
    let queue = EnqueueDraftOperation::new(EnqueueDraftInput { entry: refused });
    drive(queue, &state.get_ctx()).await.unwrap();

    let owner = OwnerAuth(auth.clone());
    let Json(draft) = get_draft(State(state.clone()), owner, Path(draft_id))
        .await
        .unwrap();
    assert_eq!(draft.status, "failed");
    let text = serde_json::json!({"@graph": [{"@id": "./", "name": "Offline"}]});
    assert_eq!(draft.rocrate, Some(text));
    let Json(listed) = list_drafts(State(state), OwnerAuth(auth)).await.unwrap();
    assert_eq!(listed.drafts.len(), 1);
    assert!(listed.drafts[0].rocrate.is_none());
}

#[test]
fn maps_draft_states() {
    // The desktop reads the lifecycle from `status`, never from a flag mix.
    let document_id = Ulid::generate();
    let mut source = entry();
    let pending: DeviceDraft = source.clone().into();
    assert_eq!(pending.status, "pending");
    assert!(pending.document_id.is_none());

    source.state = PublishState::Publishing {
        document_id,
        due_at_ms: 0,
        attempts: 2,
    };
    let publishing: DeviceDraft = source.clone().into();
    assert_eq!(publishing.status, "publishing");
    assert_eq!(
        publishing.document_id.as_deref(),
        Some(document_id.to_string().as_str())
    );

    source.state = PublishState::Failed {
        reason: "denied".to_string(),
        retryable: false,
        document_id: None,
    };
    let failed: DeviceDraft = source.into();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.retryable, Some(false));
}
