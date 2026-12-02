//! Tests that the secret tools list metadata and never a secret value.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::routes::secrets::tests::{CANARY, auth, create, setup_state};

// A readable user secret lists with its field names, and its value appears nowhere in the answer.
#[tokio::test]
async fn secrets_hide_values() {
    let (_dir, state, admin) = setup_state().await;
    let mut readable = create("orcid");
    readable.0.readable = true;
    let owner = auth(&state, admin);
    let created = user::create_user_secret(
        State(state.clone()),
        UnrestrictedAuth(owner.clone()),
        readable,
    );
    let (status, _) = created.await.unwrap();
    assert_eq!(status, axum::http::StatusCode::CREATED);
    let server = McpServer::new(state.clone());
    let listed = server.list_user_secrets(
        Extension(caller(&owner)),
        Parameters(UserSecretsInput::default()),
    );
    let listed = listed.await.unwrap().0;
    let secret = &listed.secrets[0];
    assert_eq!(secret.name, "orcid");
    assert_eq!(secret.field_names, ["token"]);
    assert!(secret.readable);
    let text = serde_json::to_string(&listed).unwrap();
    assert!(!text.contains(CANARY), "{text}");

    let input = GroupSecretsInput {
        group_id: "not-a-group".to_string(),
        cursor: None,
        limit: None,
    };
    let refused = server.list_group_secrets(Extension(caller(&owner)), Parameters(input));
    assert!(refused.await.is_err());
}
