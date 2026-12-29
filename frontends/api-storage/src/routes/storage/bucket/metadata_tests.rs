//! Tests that only an explicit `metadata` field changes a bucket's metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use axum::extract::FromRequest;
use serde_json::json;

use super::*;
use crate::auth::RealmAuth;
use crate::tests::distributed::{BUCKET, Node, node_state};

async fn put(node: &Node, body: serde_json::Value) -> ServerResult<BucketMetadataResponse> {
    let request = axum::http::Request::builder()
        .method("PUT")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let parsed = Json::<PutMetadataRequest>::from_request(request, &()).await;
    put_bucket_metadata(
        State(node.state.clone()),
        RealmAuth(node.owner.clone()),
        Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
        Path(BUCKET.to_string()),
        parsed,
    )
    .await
    .map(|Json(response)| response)
}

async fn stored(node: &Node) -> Option<BucketMetadataBody> {
    let Json(read) = get_bucket_metadata(
        State(node.state.clone()),
        RealmAuth(node.owner.clone()),
        Extension(None),
        Path(BUCKET.to_string()),
    )
    .await
    .unwrap();
    read.metadata
}

// A body without `metadata`, or with an unknown field, is refused and never clears what is set.
#[tokio::test]
async fn requires_metadata_field() {
    let node = node_state().await;
    put(&node, json!({"metadata": {"parser": null}}))
        .await
        .unwrap();

    let flat = put(&node, json!({"database": false})).await;
    assert!(
        matches!(flat, Err(ServerError::BadRequestReason(_))),
        "{flat:?}"
    );
    let extra = put(&node, json!({"metadata": {}, "dataset": "y"})).await;
    assert!(
        matches!(extra, Err(ServerError::BadRequestReason(_))),
        "{extra:?}"
    );
    assert!(stored(&node).await.is_some());

    let cleared = put(&node, json!({"metadata": null})).await.unwrap();
    assert!(cleared.metadata.is_none());
    assert!(stored(&node).await.is_none());
}

// A change that names the state it began from never writes over a newer one.
#[tokio::test]
async fn expected_state_compared() {
    let node = node_state().await;
    let rules = json!({"parser": {"rules": []}});
    let nothing = json!({"database": false});
    put(&node, json!({"metadata": rules, "expected": nothing}))
        .await
        .unwrap();
    let stale = put(
        &node,
        json!({"metadata": {"parser": null}, "expected": nothing}),
    )
    .await;
    assert!(matches!(stale, Err(ServerError::Conflict(_))), "{stale:?}");
    // What a read of an empty bucket answers can be sent back as it is.
    let stale = put(&node, json!({"metadata": null, "expected": null})).await;
    assert!(matches!(stale, Err(ServerError::Conflict(_))), "{stale:?}");
    assert!(stored(&node).await.unwrap().parser.is_some());
    put(
        &node,
        json!({"metadata": {"parser": null}, "expected": rules}),
    )
    .await
    .unwrap();
    assert!(stored(&node).await.unwrap().parser.is_none());
}

// The description lives only in the dataset: former description fields are refused, a database
// needs a dataset, and a dataset the caller cannot read is never linked.
#[tokio::test]
async fn description_in_dataset() {
    let node = node_state().await;
    for field in ["title", "description", "version", "license", "identifiers"] {
        let body = json!({"metadata": {"database": false, field: "x"}});
        let refused = put(&node, body).await;
        assert!(
            matches!(refused, Err(ServerError::BadRequestReason(_))),
            "{field}: {refused:?}"
        );
    }
    let without = put(&node, json!({"metadata": {"database": true}})).await;
    assert!(
        matches!(without, Err(ServerError::BadRequestReason(_))),
        "{without:?}"
    );
    let unknown = Ulid::from_bytes([77; 16]).to_string();
    let missing = put(&node, json!({"metadata": {"dataset": unknown}})).await;
    assert!(missing.is_err(), "{missing:?}");
    assert!(stored(&node).await.is_none(), "nothing was linked");
}

#[test]
fn conflict_maps_refusal() {
    // Exhausted transaction conflicts definitely did not commit and map to Conflict so dataset
    // creation cleans up the unlinked dataset; genuinely ambiguous storage faults stay Internal.
    assert!(matches!(
        put_metadata_error(PutMetadataError::Storage(StorageError::TransactionConflict)),
        ServerError::Conflict(_)
    ));
    assert!(matches!(
        put_metadata_error(PutMetadataError::Changed),
        ServerError::Conflict(_)
    ));
    assert!(matches!(
        put_metadata_error(PutMetadataError::Storage(StorageError::CommitFailed)),
        ServerError::InternalError(_)
    ));
    assert!(matches!(
        put_metadata_error(PutMetadataError::Storage(StorageError::Timeout)),
        ServerError::InternalError(_)
    ));
}

// Who may read all files of a bucket finds its name, but no setting, rule or size of it.
#[tokio::test]
async fn files_role_limits() {
    use crate::routes::storage::bucket::{keys, usage};
    use crate::routes::storage::{compression, distributed, encryption, objects, routing};
    use crate::tests::routes::{open_paths, send_json};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::storage::blob::bucket_permission_path;
    use axum::http::StatusCode;
    let node = node_state().await;
    let actor = Actor {
        node_id: node.state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id: node.owner.realm_id,
    };
    let bucket = bucket_permission_path(actor.realm_id, node.group_id, actor.node_id, BUCKET);
    let open = [format!("{bucket}/**")];
    open_paths(&node.state.get_ctx(), &actor, node.group_id, &open).await;
    let ask = async |auth: &AuthContext, what: &str| {
        let router = super::router()
            .merge(usage::router())
            .merge(keys::router())
            .merge(crate::routes::placement::router())
            .merge(compression::router())
            .merge(distributed::router())
            .merge(encryption::router())
            .merge(objects::router())
            .merge(routing::router());
        let uri = format!("/data/buckets/{BUCKET}/{what}");
        send_json(
            router,
            node.state.clone(),
            Some(auth.clone()),
            ("GET", &uri, ""),
        )
        .await
    };
    assert_eq!(ask(&node.stranger, "objects").await, StatusCode::OK);
    for closed in [
        "metadata",
        "usage",
        "distribution",
        "storage/routing",
        "storage/compression",
        "storage/encryption",
        "storage/encryption/tokens",
        "storage/encryption/holders",
        "placement",
    ] {
        let status = ask(&node.stranger, closed).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{closed}");
        let own = ask(&node.owner, closed).await;
        assert_ne!(own, StatusCode::FORBIDDEN, "{closed} exists for the owner");
    }
}
