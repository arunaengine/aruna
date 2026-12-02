//! Tests the plugin tools: the realm's published versions and who may list a group's installs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::tests::distributed::node_state;

// A realm without plugins lists none, and a stranger may not list the group's installs.
#[tokio::test]
async fn lists_realm_plugins() {
    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let listed = server.list_plugins(
        Extension(caller(&node.owner)),
        Parameters(PluginsInput::default()),
    );
    let listed = listed.await.unwrap().0.0;
    assert_eq!(listed["plugins"], serde_json::json!([]), "{listed}");
    let input = InstallsInput {
        group_id: node.group_id.to_string(),
        cursor: None,
        limit: None,
    };
    let refused = server.list_plugin_installs(Extension(caller(&node.stranger)), Parameters(input));
    let refused = crate::mcp::refused(refused.await)
        .structured_content
        .unwrap();
    assert_eq!(refused["code"], "Forbidden", "{refused}");
}
