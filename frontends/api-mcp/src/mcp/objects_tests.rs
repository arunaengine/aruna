//! Tests the object tools: delete, copy and move on one node, and who may run them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::mcp::data::ListObjectsInput;
use crate::routes::storage::writes::{WriteObjectInput, store_text};
use crate::tests::distributed::{BUCKET, Node, node_state};
use aruna_core::structs::storage::listing::ListVersionsItem;
use aruna_ops_data::s3::object::versions::{ListVersionsInput, ListVersionsOperation};

async fn seed(node: &Node, key: &str) {
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    let input = WriteObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        text: "x".to_string(),
        content_type: None,
    };
    store_text(&node.state, &node.owner, &info, input, Default::default())
        .await
        .unwrap();
}

async fn keys(server: &McpServer, node: &Node) -> Vec<String> {
    let input = ListObjectsInput {
        bucket: BUCKET.to_string(),
        prefix: None,
        cursor: None,
        limit: None,
        node_id: None,
    };
    let listed = server.list_objects(Extension(caller(&node.owner)), Parameters(input));
    let listed = listed.await.unwrap().0;
    listed
        .objects
        .into_iter()
        .map(|object| object.key)
        .collect()
}

/// Every version of the keys under `prefix`, delete markers included.
async fn versions(node: &Node, prefix: &str) -> Vec<ListVersionsItem> {
    let input = ListVersionsInput {
        bucket: BUCKET.to_string(),
        prefix: Some(prefix.to_string()),
        delimiter: None,
        key_marker: None,
        version_id_marker: None,
        max_keys: None,
    };
    let context = node.state.get_ctx();
    let listed = drive(ListVersionsOperation::new(input), &context).await;
    listed.unwrap().items
}

fn copy_input(source: &str, dest: &str) -> CopyInput {
    CopyInput {
        source_bucket: BUCKET.to_string(),
        source_key: source.to_string(),
        source_version_id: None,
        dest_bucket: BUCKET.to_string(),
        dest_key: dest.to_string(),
        node_id: None,
    }
}

// Copy adds a key, move replaces one, delete hides one, and a stranger changes nothing.
#[tokio::test]
async fn object_tools_apply() {
    let node = node_state().await;
    for key in ["a.md", "b.md", "c.md"] {
        seed(&node, key).await;
    }
    let server = McpServer::new(node.state.clone());
    let owner = || Extension(caller(&node.owner));

    let copied = server.copy_object(owner(), Parameters(copy_input("a.md", "copy/a.md")));
    let copied = copied.await.unwrap().0;
    assert_eq!((copied.key.as_str(), copied.size), ("copy/a.md", 1));
    let moved = server.move_object(owner(), Parameters(copy_input("b.md", "moved/b.md")));
    let moved = moved.await.unwrap().0;
    assert!(moved.deleted.delete_marker);
    let delete = DeleteInput {
        bucket: BUCKET.to_string(),
        key: "c.md".to_string(),
        node_id: None,
    };
    let deleted = server.delete_object(owner(), Parameters(delete.clone()));
    assert!(deleted.await.unwrap().0.delete_marker);
    assert_eq!(
        keys(&server, &node).await,
        ["a.md", "copy/a.md", "moved/b.md"]
    );

    let stranger = Extension(caller(&node.stranger));
    let refused = server.delete_object(stranger, Parameters(delete));
    assert!(refused.await.is_err());
    let missing = server.copy_object(owner(), Parameters(copy_input("none.md", "x.md")));
    assert!(missing.await.is_err());
}

// A move onto its own key is refused before the copy, so the object keeps its only version.
#[tokio::test]
async fn self_move_refused() {
    let node = node_state().await;
    seed(&node, "same.md").await;
    let server = McpServer::new(node.state.clone());
    let before = versions(&node, "same.md").await;
    assert!(matches!(
        before.as_slice(),
        [ListVersionsItem::Version {
            is_latest: true,
            ..
        }]
    ));

    let input = Parameters(copy_input("same.md", "same.md"));
    let moved = server.move_object(Extension(caller(&node.owner)), input);
    let body = crate::mcp::refused(moved.await).structured_content.unwrap();
    assert_eq!(body["code"], "Bad request");
    assert_eq!(versions(&node, "same.md").await, before);
    assert_eq!(keys(&server, &node).await, ["same.md"]);
}

// A source that got a newer version after the copy read it keeps that version as its head, and
// the conflict names the copy, which stays too.
#[tokio::test]
async fn changed_source_kept() {
    let node = node_state().await;
    seed(&node, "source.md").await;
    let server = McpServer::new(node.state.clone());
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    let first = versions(&node, "source.md").await;
    let [ListVersionsItem::Version { version_id, .. }] = first.as_slice() else {
        panic!("the seeded source has one version");
    };
    let input = copy_input("source.md", "dest.md");
    let copied = server.copy_here(&node.owner, &input, (&info, &info)).await;
    let copied = copied.unwrap();
    assert_eq!(copied.source_version_id, Some(version_id.to_string()));
    seed(&node, "source.md").await;
    let newer = versions(&node, "source.md").await;
    assert_eq!(newer.len(), 2);

    let place = (&info, BUCKET, "source.md");
    let kept = server.delete_source(&node.owner, place, &copied).await;
    let body = crate::mcp::refused(kept).structured_content.unwrap();
    assert_eq!(body["code"], "Conflict");
    let message = body["error"].as_str().unwrap();
    assert!(message.contains("source changed"), "{message}");
    assert!(message.contains(&copied.version_id), "{message}");
    assert_eq!(versions(&node, "source.md").await, newer);
    assert_eq!(keys(&server, &node).await, ["dest.md", "source.md"]);
}
