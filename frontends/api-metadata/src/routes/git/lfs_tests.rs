//! Tests the LFS batch route, where an oversized object gets its own error and the rest is
//! answered, and the answer of an upload into a full group.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::datasets::describe;
use crate::tests::metadata_state::setup_network_state;

#[tokio::test]
async fn batch_reports_oversized() {
    let test = setup_network_state().await;
    test.state
        .register_rest_interface("127.0.0.1:3000".parse().unwrap())
        .await;
    let id = describe(&test, "datasets/lfs", false, "https://example.org/lfs/").await;
    let limit = test.state.rocrate_limits().import_source_bytes;
    let (small, large, edge) = ("a".repeat(64), "b".repeat(64), "c".repeat(64));
    let body = json!({"operation": "upload", "transfers": ["basic"], "objects": [
        {"oid": small, "size": 42},
        {"oid": large, "size": limit + 1},
        {"oid": edge, "size": limit},
    ]});
    let response = batch(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Path(format!("{id}.git")),
        Json(body),
    )
    .await
    .expect("a mixed batch is answered");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let answer: Value = serde_json::from_slice(&bytes).expect("json");
    let objects = answer["objects"].as_array().expect("objects");
    assert_eq!(objects.len(), 3);
    for (object, oid) in [(&objects[0], &small), (&objects[2], &edge)] {
        let target = format!("/git/{id}.git/info/lfs/objects/{oid}");
        let href = object["actions"]["upload"]["href"].as_str();
        assert!(href.is_some_and(|href| href.ends_with(&target)), "{oid}");
        assert!(object["error"].is_null());
    }
    assert_eq!(objects[1]["oid"], large);
    assert_eq!(objects[1]["error"]["code"], 422);
    assert!(objects[1]["actions"].is_null());
}

// A full group is told as such, without the advice to try again at once.
#[test]
fn full_group_conflicts() {
    let full = GitError::WriteRefused("the quota is used up".to_string());
    let response = ServerError::from(full).into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
}
