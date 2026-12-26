//! Tests that group backend routes demand group admin and round trip the cleanup policy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    CleanupPolicy, CleanupStrategy, CreateBackendRequest, GroupBackendResponse,
    backend_reclaim_status, check_provider_bucket, create_group_backend, delete_group_backend,
    enable_group_backend, list_group_backends, list_import_roots,
};
use crate::auth::RealmAuth;
use crate::error::{JsonBody, ServerError};
use crate::routes::inventory::InventoryQuery;
use crate::tests::storage_routing::setup_state;
use aruna_core::structs::storage::backends::ImportRoot;
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_core::structs::storage::place::PlaceState;
use axum::Json;
use axum::extract::{Path, Query, State};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use ulid::Ulid;

#[tokio::test]
async fn requires_group_admin() {
    // Write rights are not enough: a backend receives the group's data.
    let test = setup_state().await;

    let result = list_group_backends(
        State(test.state.clone()),
        RealmAuth(test.other_auth.clone()),
        Path(test.group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await;

    assert!(matches!(result, Err(ServerError::Forbidden)));

    let disabled = delete_group_backend(
        State(test.state.clone()),
        RealmAuth(test.other_auth.clone()),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
    )
    .await;

    assert!(matches!(disabled, Err(ServerError::Forbidden)));

    let enabled = enable_group_backend(
        State(test.state.clone()),
        RealmAuth(test.other_auth.clone()),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
    )
    .await;

    assert!(matches!(enabled, Err(ServerError::Forbidden)));

    let status = backend_reclaim_status(
        State(test.state.clone()),
        RealmAuth(test.other_auth.clone()),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
    )
    .await;

    assert!(matches!(status, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn openapi_lists_enable() {
    let openapi = serde_json::to_value(aruna_api::openapi::ApiDoc::openapi()).unwrap();

    for path in ["enable", "reclaim/status", "buckets/{bucket}"] {
        assert!(
            openapi["paths"]
                .get(format!(
                    "/data/groups/{{group_id}}/storage/backends/{{backend_id}}/{path}"
                ))
                .is_some(),
            "{path}"
        );
    }
    for field in ["disabled", "cleanup"] {
        assert!(
            openapi["components"]["schemas"]["GroupBackendResponse"]["properties"]
                .get(field)
                .is_some()
        );
    }
}

#[test]
fn policy_round_trips() {
    // Omitted means retain, and a reclaim without a grace takes the default.
    assert_eq!(
        CleanupPolicy::resolve(None).unwrap(),
        CleanupStrategy::Retain
    );
    assert_eq!(
        CleanupPolicy::resolve(Some(CleanupPolicy {
            mode: "reclaim".to_string(),
            after_secs: None,
        }))
        .unwrap(),
        CleanupStrategy::Reclaim {
            after: CleanupStrategy::DEFAULT_RECLAIM_AFTER
        }
    );
    assert_eq!(
        CleanupPolicy::from(CleanupStrategy::Reclaim {
            after: std::time::Duration::from_secs(60)
        })
        .after_secs,
        Some(60)
    );
    for bad in [("reclaim", Some(0)), ("retain", Some(60)), ("purge", None)] {
        assert!(
            CleanupPolicy::resolve(Some(CleanupPolicy {
                mode: bad.0.to_string(),
                after_secs: bad.1,
            }))
            .is_err()
        );
    }
}

#[tokio::test]
async fn status_needs_backend() {
    // The record must exist and belong to the group before any queue scan.
    let test = setup_state().await;

    let result = backend_reclaim_status(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path((test.group_id.to_string(), Ulid::generate().to_string())),
    )
    .await;

    assert!(matches!(result, Err(ServerError::NotFound)));
}

#[tokio::test]
async fn rejects_unknown_kind() {
    // WebDAV is deliberately not a write backend.
    let test = setup_state().await;

    let result = create_group_backend(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        JsonBody(CreateBackendRequest {
            name: "tenant".to_string(),
            kind: "webdav".to_string(),
            public_config: HashMap::new(),
            secret_config: HashMap::new(),
            cleanup: None,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::BadRequestMessage(_))));
}

#[tokio::test]
async fn lists_empty_backends() {
    let test = setup_state().await;

    let Json(listed) = list_group_backends(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();

    assert!(listed.backends.is_empty());
}

#[tokio::test]
async fn lists_import_roots() {
    let test = setup_state().await;
    let root = |groups: Vec<Ulid>, writable| ImportRoot {
        path: "/srv/hidden-path".to_string(),
        groups,
        writable,
    };
    let roots = BTreeMap::from([
        ("scratch".to_string(), root(vec![test.group_id], true)),
        ("other".to_string(), root(vec![Ulid::nil()], false)),
        ("projects".to_string(), root(vec![test.group_id], false)),
    ]);
    let state = Arc::new((*test.state).clone().with_import_roots(roots));

    let Json(listed) = list_import_roots(
        State(state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();

    let names: Vec<_> = listed
        .roots
        .iter()
        .map(|root| (root.name.as_str(), root.writable))
        .collect();
    assert_eq!(names, [("projects", false), ("scratch", true)]);
    assert!(
        !serde_json::to_string(&listed)
            .unwrap()
            .contains("hidden-path")
    );
    let page = |cursor| {
        list_import_roots(
            State(state.clone()),
            RealmAuth(test.auth.clone()),
            Path(test.group_id.to_string()),
            Query(InventoryQuery {
                cursor,
                limit: Some(1),
                q: None,
            }),
        )
    };
    let Json(first) = page(None).await.unwrap();
    assert_eq!(first.roots, listed.roots[..1]);
    let Json(last) = page(Some(first.next_cursor.unwrap())).await.unwrap();
    assert_eq!(last.roots, listed.roots[1..]);
    assert!(last.next_cursor.is_none());
    let denied = list_import_roots(
        State(state),
        RealmAuth(test.other_auth.clone()),
        Path(test.group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await;
    assert!(matches!(denied, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn refuses_unoffered_root() {
    // A group names only a root the operator listed it in, never a path.
    let test = setup_state().await;

    let result = create_group_backend(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(test.group_id.to_string()),
        JsonBody(CreateBackendRequest {
            name: "share".to_string(),
            kind: "fs".to_string(),
            public_config: HashMap::from([("root".to_string(), "projects".to_string())]),
            secret_config: HashMap::new(),
            cleanup: None,
        }),
    )
    .await;

    assert!(matches!(result, Err(ServerError::BadRequestMessage(_))));
}

#[test]
fn request_hides_secrets() {
    let request = CreateBackendRequest {
        name: "n".into(),
        kind: "s3".into(),
        public_config: HashMap::new(),
        secret_config: HashMap::from([(
            "secret_access_key".to_string(),
            "canary-8d4f".to_string(),
        )]),
        cleanup: None,
    };
    let text = format!("{request:?}");
    assert!(!text.contains("canary-8d4f"), "{text}");
    assert!(text.contains("secret_access_key"), "{text}");
}

#[tokio::test]
async fn bucket_check_refuses() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
    let test = setup_state().await;
    let check = |auth, backend_id: Ulid, bucket: &str| {
        check_provider_bucket(
            State(test.state.clone()),
            RealmAuth(auth),
            Path((
                test.group_id.to_string(),
                backend_id.to_string(),
                bucket.to_string(),
            )),
        )
    };
    let fixed = GroupStorage {
        backend_id: Ulid::generate(),
        group_id: test.group_id,
        name: "fixed".to_string(),
        kind: GroupBackendKind::S3,
        public_config: HashMap::from([("bucket".to_string(), "data".to_string())]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: test.auth.user_id,
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    let writes = aruna_ops_identity::groups::backends::record_writes(&fixed).unwrap();
    test.state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;

    let other = check(test.other_auth.clone(), fixed.backend_id, "raw").await;
    assert!(matches!(other, Err(ServerError::Forbidden)));
    let missing = check(test.auth.clone(), Ulid::generate(), "raw").await;
    assert!(matches!(missing, Err(ServerError::NotFound)));
    // A fixed bucket holds every path, so there is no provider bucket to check.
    let fixed = check(test.auth.clone(), fixed.backend_id, "raw").await;
    assert!(matches!(fixed, Err(ServerError::BadRequestMessage(_))));
}

#[test]
fn notice_replaces_entries() {
    // People read why nothing is deleted for good, never what the servers noted about it.
    let mut record = GroupStorage {
        backend_id: Ulid::from_parts(1, 1),
        group_id: Ulid::from_parts(2, 2),
        name: "lab".to_string(),
        kind: GroupBackendKind::S3,
        public_config: HashMap::from([("bucket".to_string(), "lab".to_string())]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    let mut state = PlaceState::default();
    record.set_place("", &state);
    let shown = GroupBackendResponse::from(record.clone());
    assert_eq!(shown.public_config.len(), 1);
    assert!(shown.notice.is_some());
    state.waiting = Some(Default::default());
    record.set_place("", &state);
    assert_eq!(GroupBackendResponse::from(record).notice, None);
}
