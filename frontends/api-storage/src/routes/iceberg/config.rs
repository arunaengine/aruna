//! Answers the catalog configuration: the warehouse names the table bucket, and the endpoint
//! list names every route this catalog serves, so clients try no other.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::bucket_permission_path;
use axum::Json;
use axum::extract::{Query, State};
use serde::Deserialize;
use serde_json::json;

use super::{IcebergError, Warehouse};
use crate::auth::RealmAuth;
use crate::server::state::ServerState;

/// What `/config` names; a client takes only these, so no unsupported route is tried.
const ENDPOINTS: [&str; 12] = [
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "GET /v1/config",
];

#[derive(Debug, Deserialize)]
pub(super) struct ConfigParams {
    warehouse: Option<String>,
}

/// The warehouse names the table bucket; it becomes the prefix of every other route.
pub(super) async fn config(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(params): Query<ConfigParams>,
) -> Result<Json<serde_json::Value>, IcebergError> {
    let Some(bucket) = params.warehouse else {
        return Err(IcebergError::bad("the warehouse names the table bucket"));
    };
    // READ on the bucket comes first, so the bucket's kind is hidden from strangers.
    let info = crate::lookup::bucket_info(&state, &bucket).await?;
    let (realm, node) = (state.get_realm_id(), state.get_node_id());
    let path = bucket_permission_path(realm, info.group_id, node, &bucket);
    crate::auth::ensure_permission(&state, &auth, path, Permission::READ).await?;
    Warehouse::open(&state, &auth, &bucket).await?;
    Ok(Json(json!({
        "defaults": {},
        "overrides": { "prefix": bucket },
        "endpoints": ENDPOINTS,
    })))
}
