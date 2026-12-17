//! Creates the metadata documents the metadata route tests and the node crate's route tests share.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use aruna_api_core::tests::metadata_fixtures::*;

use crate::auth::RealmAuth;
use crate::error::JsonBody;
use crate::metadata::model::*;
use crate::routes::metadata::documents::*;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use axum::extract::State;
use axum::Extension;
use std::sync::Arc;
use ulid::Ulid;

pub async fn create_test_document(
    state: Arc<ServerState>,
    auth: AuthContext,
    group_id: Ulid,
    path: &str,
    name: &str,
    public: bool,
) {
    let _ = create_metadata_document(
        State(state),
        RealmAuth(auth),
        Extension(None),
        JsonBody(CreateMetadataRequest::Scaffold(CreateScaffoldRequest {
            group_id: group_id.to_string(),
            path: path.to_string(),
            name: name.to_string(),
            description: "Remote metadata access fixture".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            public,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
}
