//! Tests connector routes for secret redaction, permission checks and path handling.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::{RealmAuth, UnrestrictedAuth};
use crate::tests::routes::{
    seed_group_docs, seed_realm_auth, seed_realm_config, test_state, test_storage,
};
use aruna_api::openapi::ApiDoc;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::user::id::UserId;
use aruna_runner::testing::test_context;
use serde_json::json;
use tempfile::TempDir;

struct TestState {
    _storage_dir: TempDir,
    auth: AuthContext,
    other_auth: AuthContext,
    group_id: Ulid,
    state: Arc<ServerState>,
}

#[tokio::test]
async fn connector_crud_redacts() {
    let test = setup_state().await;

    let (_, Json(created)) = create_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        JsonBody(CreateConnectorRequest {
            name: "refdata".to_string(),
            kind: ApiConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".to_string(), "reads".to_string()),
                ("endpoint".to_string(), "https://s3.example.org".to_string()),
            ]),
            secret_config: HashMap::from([
                ("access_key_id".to_string(), "AKIA".to_string()),
                ("secret_access_key".to_string(), "super-secret".to_string()),
            ]),
            connector_id: None,
        }),
    )
    .await
    .unwrap();

    assert_eq!(created.name, "refdata");
    assert!(created.has_secret_config);
    assert!(!created.public_config.contains_key("access_key_id"));

    let (_, Json(listed)) = list_source_connectors(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();

    assert_eq!(listed.connectors.len(), 1);
    assert!(listed.connectors[0].has_secret_config);

    let (_, Json(second)) = create_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        JsonBody(CreateConnectorRequest {
            name: "Archive".into(),
            kind: ApiConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".into(), "archive".into()),
                ("skip_signature".into(), "true".into()),
                ("endpoint".into(), "https://s3.example.org".into()),
            ]),
            secret_config: HashMap::new(),
            connector_id: Some(Ulid::from(u128::MAX).to_string()),
        }),
    )
    .await
    .unwrap();
    let page = |cursor| {
        list_source_connectors(
            State(test.state.clone()),
            RealmAuth(test.auth.clone()),
            Path(test.group_id.to_string()),
            Query(InventoryQuery {
                cursor,
                limit: Some(1),
                q: Some("ARCH".into()),
            }),
        )
    };
    let (_, Json(first)) = page(None).await.unwrap();
    assert!(first.connectors.is_empty());
    let (_, Json(last)) = page(Some(first.next_cursor.unwrap())).await.unwrap();
    assert_eq!(last.connectors, [second]);
    assert!(last.next_cursor.is_none());
    let (_, Json(fetched)) = get_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path((test.group_id.to_string(), created.connector_id.clone())),
    )
    .await
    .unwrap();

    assert_eq!(fetched, created);

    let (_, Json(replaced)) = replace_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path((test.group_id.to_string(), created.connector_id.clone())),
        JsonBody(ReplaceConnectorRequest {
            name: "refdata-updated".to_string(),
            kind: ApiConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".to_string(), "reads-v2".to_string()),
                ("endpoint".to_string(), "https://s3.example.org".to_string()),
                ("skip_signature".to_string(), "true".to_string()),
            ]),
            secret_config: HashMap::new(),
        }),
    )
    .await
    .unwrap();

    assert_eq!(replaced.name, "refdata-updated");
    assert!(!replaced.has_secret_config);

    let delete_status = delete_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path((test.group_id.to_string(), created.connector_id.clone())),
    )
    .await
    .unwrap();

    assert_eq!(delete_status, StatusCode::NO_CONTENT);

    let get_result = get_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth),
        Path((test.group_id.to_string(), created.connector_id)),
    )
    .await;
    assert!(matches!(get_result, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn connectors_require_permission() {
    let test = setup_state().await;

    let result = create_source_connector(
        State(test.state),
        RealmAuth(test.other_auth),
        Path(test.group_id.to_string()),
        JsonBody(CreateConnectorRequest {
            name: "forbidden".to_string(),
            kind: ApiConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            secret_config: HashMap::new(),
            connector_id: None,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn check_requires_permission() {
    let test = setup_state().await;

    let result = check_source_connector(
        State(test.state),
        RealmAuth(test.other_auth),
        Path(test.group_id.to_string()),
        JsonBody(SourceConnectorRequest {
            name: "source".to_string(),
            kind: ApiConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            secret_config: HashMap::new(),
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn check_returns_failure() {
    let test = setup_state().await;

    let Json(result) = check_source_connector(
        State(test.state),
        RealmAuth(test.auth),
        Path(test.group_id.to_string()),
        JsonBody(SourceConnectorRequest {
            name: "source".to_string(),
            kind: ApiConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            secret_config: HashMap::new(),
        }),
    )
    .await
    .unwrap();

    assert!(matches!(
        result,
        ConnectorCheckResponse::Failure(ConnectorCheckFailure { ok: false, .. })
    ));
}

#[test]
fn check_maps_unreachable() {
    let error = aruna_ops_data::staging::check_source::CheckSourceError::Staging(
        aruna_core::errors::StagingSourceError::CheckError("connection refused".to_string()),
    );

    assert_eq!(check_error_message(&error), "connector is unreachable");
}

// A missing setting is named; provider text behind other creation failures stays hidden.
#[test]
fn check_names_setting() {
    use aruna_core::errors::StagingSourceError;
    use aruna_ops_data::staging::check_source::CheckSourceError;
    let missing = CheckSourceError::Staging(StagingSourceError::MissingSetting("region"));
    let failed = StagingSourceError::OperatorCreationFailed("secret-marker".to_string());

    assert_eq!(
        check_error_message(&missing),
        "the connector configuration names no region"
    );
    let hidden = check_error_message(&CheckSourceError::Staging(failed));
    assert_eq!(hidden, "connector configuration is invalid");
}

#[tokio::test]
async fn stored_check_resolves() {
    let test = setup_state().await;
    let (_, Json(connector)) = create_source_connector(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        JsonBody(CreateConnectorRequest {
            name: "stored-source".to_string(),
            kind: ApiConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".to_string(), "reads".to_string()),
                ("endpoint".to_string(), "https://s3.example.org".to_string()),
            ]),
            secret_config: HashMap::from([
                ("access_key_id".to_string(), "AKIA".to_string()),
                ("secret_access_key".to_string(), "stored-secret".to_string()),
            ]),
            connector_id: None,
        }),
    )
    .await
    .unwrap();

    let Json(result) = check_stored_connector(
        State(test.state),
        RealmAuth(test.auth),
        Path((test.group_id.to_string(), connector.connector_id)),
    )
    .await
    .unwrap();

    assert_eq!(
        result,
        ConnectorCheckResponse::Failure(ConnectorCheckFailure {
            ok: false,
            error: "connector check is unavailable".to_string(),
        })
    );
}

#[test]
fn check_serializes_success() {
    let result = ConnectorCheckResponse::Success(ConnectorCheckSuccess {
        ok: true,
        latency_ms: 12,
    });

    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!({"ok": true, "latency_ms": 12})
    );
}

#[tokio::test]
async fn entries_reject_traversal() {
    let test = setup_state().await;

    let result = list_connector_entries(
        State(test.state),
        UnrestrictedAuth(test.auth),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
        Query(ConnectorEntriesQuery {
            path: "../secret".to_string(),
            limit: None,
            cursor: None,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::BadRequest)));
}

#[tokio::test]
async fn entries_require_permission() {
    let test = setup_state().await;

    let result = list_connector_entries(
        State(test.state),
        UnrestrictedAuth(test.other_auth),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
        Query(ConnectorEntriesQuery {
            path: String::new(),
            limit: None,
            cursor: None,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[test]
fn entries_normalize_prefix() {
    assert_eq!(normalize_browse_path("prefix").unwrap(), "prefix/");
    assert_eq!(normalize_browse_path("prefix/").unwrap(), "prefix/");
    assert_eq!(normalize_browse_path("").unwrap(), "");
}

#[test]
fn cursor_round_trips() {
    for cursor in [
        ListCursor::After("datasets/run 1/ä.txt".to_string()),
        ListCursor::At("datasets/run 0".to_string()),
        ListCursor::Walk("datasets/run 2/b.txt".to_string()),
    ] {
        assert_eq!(decode_cursor(&encode_cursor(&cursor)).unwrap(), cursor);
    }
    for invalid in ["%%%", "", "eA", "aw"] {
        assert!(matches!(
            decode_cursor(invalid),
            Err(ServerError::BadRequestReason(_))
        ));
    }
    assert!(matches!(
        map_list_error(ListStagingError::Staging(
            aruna_core::errors::StagingSourceError::InvalidListing("past".to_string()),
        )),
        ServerError::BadRequestReason(reason) if reason == "past"
    ));
}

#[test]
fn list_preserves_reason() {
    use aruna_core::errors::StagingSourceError::{ListError, NoIndex};
    for error in [ListError, NoIndex].map(|kind| kind("not an index".to_string())) {
        assert!(matches!(
            map_list_error(ListStagingError::Staging(error)),
            ServerError::BadGatewayReason(message) if message == "List error: not an index"
        ));
    }
}

#[test]
fn referenced_connector_conflicts() {
    // A still-referenced credential is a policy refusal, not an internal error.
    assert!(matches!(
        ServerError::from(ReplaceSourceError::ReferencedObjectVersion),
        ServerError::Conflict(_)
    ));
    assert!(matches!(
        ServerError::from(DeleteSourceError::ReferencedObjectVersion),
        ServerError::Conflict(_)
    ));
}

#[test]
fn openapi_has_connectors() {
    let openapi = serde_json::to_value(ApiDoc::openapi()).unwrap();

    assert!(
        openapi["paths"]
            .get("/data/groups/{group_id}/connectors")
            .is_some()
    );
    assert!(
        openapi["paths"]
            .get("/data/groups/{group_id}/connectors/{connector_id}")
            .is_some()
    );
    assert!(
        openapi["paths"]
            .get("/data/groups/{group_id}/connectors/check")
            .is_some()
    );
    assert!(
        openapi["paths"]
            .get("/data/groups/{group_id}/connectors/{connector_id}/check")
            .is_some()
    );
    assert!(
        openapi["paths"]
            .get("/data/groups/{group_id}/connectors/{connector_id}/entries")
            .is_some()
    );
    assert_eq!(
        openapi["components"]["schemas"]["ApiSourceConnectorKind"]["type"],
        json!("string")
    );
}

async fn setup_state() -> TestState {
    let (storage_dir, storage_handle) = test_storage();
    let realm_id = aruna_core::structs::identity::realm::RealmId([3u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[11u8; 32]).public();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let other_user_id = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let driver_ctx = Arc::new(test_context(storage_handle));
    let group_id = Ulid::generate();

    // Request-policy loading fails closed without the realm config document.
    seed_realm_config(&driver_ctx, realm_id, &actor).await;
    seed_realm_auth(&driver_ctx, realm_id, &actor).await;
    seed_group_docs(
        &driver_ctx,
        realm_id,
        &actor,
        group_id,
        "connector-group",
        user_id,
    )
    .await;

    let state = Arc::new(
        test_state(
            driver_ctx,
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await,
    );

    TestState {
        _storage_dir: storage_dir,
        auth: AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        other_auth: AuthContext {
            user_id: other_user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        group_id,
        state,
    }
}

#[test]
fn requests_hide_secrets() {
    let secret = || HashMap::from([("token".to_string(), "canary-5b1e".to_string())]);
    let texts = [
        format!(
            "{:?}",
            CreateConnectorRequest {
                name: "n".into(),
                kind: ApiConnectorKind::Http,
                public_config: HashMap::new(),
                secret_config: secret(),
                connector_id: None,
            }
        ),
        format!(
            "{:?}",
            ReplaceConnectorRequest {
                name: "n".into(),
                kind: ApiConnectorKind::Http,
                public_config: HashMap::new(),
                secret_config: secret(),
            }
        ),
        format!(
            "{:?}",
            SourceConnectorRequest {
                name: "n".into(),
                kind: ApiConnectorKind::Http,
                public_config: HashMap::new(),
                secret_config: secret(),
            }
        ),
    ];
    for text in texts {
        assert!(!text.contains("canary-5b1e"), "{text}");
        assert!(text.contains("token"), "{text}");
    }
}

#[test]
fn pending_references_retry() {
    // A connector whose references are still being checked can be replaced or deleted later.
    assert!(matches!(
        ServerError::from(ReplaceSourceError::ReferencesPending),
        ServerError::ServiceUnavailableReason(_)
    ));
    assert!(matches!(
        ServerError::from(DeleteSourceError::ReferencesPending),
        ServerError::ServiceUnavailableReason(_)
    ));
    assert!(matches!(
        ServerError::from(ReplaceSourceError::ReferencedObjectVersion),
        ServerError::Conflict(_)
    ));
    assert!(matches!(
        ServerError::from(DeleteSourceError::NotFound),
        ServerError::NotFound
    ));
}
