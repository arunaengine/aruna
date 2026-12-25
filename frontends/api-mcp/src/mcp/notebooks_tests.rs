//! Tests the notebook tools: session listing and the `.ipynb` search of one bucket.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::routes::storage::writes::{WriteObjectInput, store_text};
use crate::tests::distributed::{
    BUCKET, CLOSED_API, PEER, node_id, node_state, publish_api, replicate,
};

// Only keys ending in .ipynb are found, and a caller without sessions lists none.
#[tokio::test]
async fn finds_bucket_notebooks() {
    let node = node_state().await;
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    for key in ["work/one.ipynb", "work/two.txt", "three.ipynb"] {
        let input = WriteObjectInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            text: "{}".to_string(),
            content_type: None,
        };
        store_text(&node.state, &node.owner, &info, input, Default::default())
            .await
            .unwrap();
    }
    let server = McpServer::new(node.state.clone());
    let input = ListNotebooksInput {
        bucket: Some(BUCKET.to_string()),
        prefix: Some("work/".to_string()),
        cursor: None,
    };
    let found = server.list_notebooks(Extension(caller(&node.owner)), Parameters(input));
    let found = found.await.unwrap().0;
    let keys = found
        .notebooks
        .iter()
        .map(|hit| hit.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(keys, ["work/one.ipynb"]);
    assert_eq!(found.next_cursor, None);

    let input = ListSessionsInput::default();
    let sessions = server.list_sessions(Extension(caller(&node.owner)), Parameters(input));
    let sessions = sessions.await.unwrap().0.0;
    assert_eq!(sessions["jobs"], serde_json::json!([]), "{sessions}");
}

// A policy of the group on the path of one bucket reaches the search that names the bucket.
#[tokio::test]
async fn bucket_policy_stops() {
    use crate::tests::distributed::write;
    use aruna_core::keyspaces::AUTH_KEYSPACE;
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    let node = node_state().await;
    let (state, group_id) = (&node.state, node.group_id);
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id: state.get_realm_id(),
    };
    let mut group =
        GroupAuthorizationDocument::default_group_doc(actor.user_id, actor.realm_id, group_id);
    group.policies = vec![RequestPolicy {
        policy_id: ulid::Ulid::from_parts(8, 9),
        name: "no-search".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: format!("operation == 'mcp:list_notebooks' && path.endsWith('/{BUCKET}')"),
        enabled: true,
    }];
    let row = group.to_bytes(&actor).unwrap();
    write(state, AUTH_KEYSPACE, group_id.to_bytes().to_vec(), row).await;
    let server = McpServer::new(state.clone());
    let search = |bucket: Option<&str>| {
        let input = ListNotebooksInput {
            bucket: bucket.map(str::to_string),
            ..ListNotebooksInput::default()
        };
        server.list_notebooks(Extension(caller(&node.owner)), Parameters(input))
    };
    let refused = search(Some(BUCKET)).await.err().unwrap();
    assert_eq!(refused.structured_content.unwrap()["code"], "Forbidden");
    assert!(search(None).await.is_ok());
}

// A search of every bucket says how many realm nodes did not answer; their notebooks are missing.
#[tokio::test]
async fn failed_nodes_counted() {
    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let input = ListNotebooksInput::default();
    let found = server.list_notebooks(Extension(caller(&node.owner)), Parameters(input));
    let found = serde_json::to_value(found.await.unwrap().0).unwrap();
    assert_eq!(found["next_cursor"], serde_json::Value::Null, "{found}");
    assert_eq!(found["nodes_failed"], 1, "{found}");
}

// A search over a range a copy listed while its coordinator could not answer names that range.
#[tokio::test]
async fn notebook_search_stale() {
    let node = node_state().await;
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    let input = WriteObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: "one.ipynb".to_string(),
        text: "{}".to_string(),
        content_type: None,
    };
    store_text(&node.state, &node.owner, &info, input, Default::default())
        .await
        .unwrap();
    let snapshot = replicate(&node.state, node.group_id, BUCKET).await;
    publish_api(&node.state, node_id(PEER), CLOSED_API).await;
    let server = McpServer::new(node.state.clone());
    let input = ListNotebooksInput {
        bucket: Some(BUCKET.to_string()),
        prefix: None,
        cursor: None,
    };
    let found = server.list_notebooks(Extension(caller(&node.owner)), Parameters(input));
    let found = found.await.unwrap().0;
    assert_eq!(found.notebooks[0].key, "one.ipynb");
    let range_id = snapshot.config.ranges[0].range_id.to_string();
    assert_eq!(found.stale_ranges, [range_id]);
}

#[test]
fn scan_position_resumes() {
    let position = ScanPosition {
        buckets: Some("page".to_string()),
        index: 2,
        objects: Some("key".to_string()),
        nodes_failed: 1,
    };
    let text = aruna_core::cursor::encode_value(&position).unwrap();
    let read: ScanPosition = aruna_core::cursor::decode_value(text).unwrap();
    assert_eq!(read, position);
}
