//! Creates, reads, lists and drops the namespaces of a table bucket: each is a `_namespace.json`
//! whose changes and every table create in it advance the namespace marker they guard on.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::table_bucket::{TABLES_PREFIX, namespace_key, valid_name};
use aruna_ops_data::s3::bucket::catalog::{
    CatalogError, CreateTableOperation, DropNamespaceOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::tables::{catalog_error, no_namespace};
use super::{Answer, IcebergError, Warehouse, internal, namespace_name};
use crate::auth::RealmAuth;
use crate::server::state::ServerState;

#[derive(Debug, Deserialize)]
pub(super) struct CreateNamespace {
    namespace: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

/// The body of `_namespace.json`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct NamespaceFile {
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

pub(super) async fn create(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(prefix): Path<String>,
    Json(request): Json<CreateNamespace>,
) -> Answer<Json<serde_json::Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(&request.namespace)?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::WRITE)
        .await?;
    let file = NamespaceFile {
        properties: request.properties.clone(),
    };
    let bytes = serde_json::to_vec(&file).map_err(internal)?;
    let key = namespace_key(namespace);
    let put = warehouse.prepare(&key, bytes).await?;
    let create = CreateTableOperation::namespace((&prefix, namespace), put);
    let stored = drive(create, state.get_ctx().as_ref()).await;
    let stored = stored.map_err(|error| match error {
        // A namespace drop or create that moved the marker first: the name may be free now.
        CatalogError::Raced => IcebergError::conflict(
            "AlreadyExistsException",
            format!("namespace {namespace} changed meanwhile; retry"),
        ),
        error => catalog_error(error),
    })?;
    warehouse.finish(&key, &stored).await;
    Ok(Json(serde_json::json!({
        "namespace": [namespace],
        "properties": request.properties,
    })))
}

pub(super) async fn list(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(prefix): Path<String>,
) -> Answer<Json<serde_json::Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    warehouse.allow(TABLES_PREFIX, Permission::READ).await?;
    let mut namespaces = Vec::new();
    for name in warehouse.children(TABLES_PREFIX).await? {
        // A folder without a live marker file is a dropped namespace's leftover, not a namespace.
        if valid_name(&name) && warehouse.read(&namespace_key(&name), None).await?.is_some() {
            namespaces.push(vec![name]);
        }
    }
    Ok(Json(serde_json::json!({ "namespaces": namespaces })))
}

pub(super) async fn load(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<Json<serde_json::Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
        .await?;
    let Some((_, bytes)) = warehouse.read(&namespace_key(namespace), None).await? else {
        return Err(no_namespace(namespace));
    };
    let file: NamespaceFile = serde_json::from_slice(&bytes).map_err(internal)?;
    Ok(Json(serde_json::json!({
        "namespace": [namespace],
        "properties": file.properties,
    })))
}

pub(super) async fn exists(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<StatusCode> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
        .await?;
    match warehouse.read(&namespace_key(namespace), None).await? {
        Some(_) => Ok(StatusCode::NO_CONTENT),
        None => Err(no_namespace(namespace)),
    }
}

/// Drops an empty namespace. The marker read first guards the delete, so a table created
/// meanwhile fails the drop, and a create after it finds no namespace.
pub(super) async fn drop(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<StatusCode> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::WRITE)
        .await?;
    let Some((head, _)) = warehouse.read(&namespace_key(namespace), None).await? else {
        return Err(no_namespace(namespace));
    };
    let delete = warehouse.delete(&namespace_key(namespace), head);
    let scope = (prefix.as_str(), warehouse.info.group_id);
    let dropped = DropNamespaceOperation::new(scope, namespace, delete);
    match drive(dropped, state.get_ctx().as_ref()).await {
        Ok(_) => Ok(StatusCode::NO_CONTENT),
        Err(CatalogError::Raced) => Err(IcebergError::conflict(
            "NamespaceNotEmptyException",
            format!("namespace {namespace} changed while it was dropped"),
        )),
        Err(error) => Err(catalog_error(error)),
    }
}
