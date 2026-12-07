//! Tests the object tools: delete, copy and move on one node, and who may run them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::mcp::data::ListObjectsInput;
use crate::routes::storage::writes::{WriteObjectInput, store_text};
use crate::tests::distributed::{BUCKET, Node, node_state};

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
