//! Creates, reads, lists and drops the namespaces of a table bucket: each is a `_namespace.json`
//! whose changes and every table create in it advance the namespace marker they guard on.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, namespace_key, namespace_marker, pointer_key, valid_name,
};
use aruna_core::types::{Key, Value};
use aruna_ops_data::s3::bucket::table::ReadMarkerOperation;
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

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

fn no_namespace(namespace: &str) -> IcebergError {
    IcebergError::missing(
        "NoSuchNamespaceException",
        format!("namespace {namespace} does not exist"),
    )
}

/// A row a fenced write must still read as given.
type Guard = (String, Key, Option<Value>);

/// The guard that the namespace marker still reads `marker`, and the receipt that advances it.
pub(super) fn marker_fence(
    bucket: &str,
    namespace: &str,
    marker: Option<Value>,
) -> (Vec<Guard>, Vec<(String, Key)>) {
    let key: Key = namespace_marker(bucket, namespace).into();
    let space = TABLE_BUCKET_KEYSPACE.to_string();
    (
        vec![(space.clone(), key.clone(), marker)],
        vec![(space, key)],
    )
}

/// The namespace marker, read before a guarded change.
pub(super) async fn marker(warehouse: &Warehouse<'_>, namespace: &str) -> Answer<Option<Value>> {
    let read = ReadMarkerOperation::new(&warehouse.bucket, namespace);
    drive(read, warehouse.state.get_ctx().as_ref())
        .await
        .map_err(internal)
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
    let current = marker(&warehouse, namespace).await?;
    let (guards, receipts) = marker_fence(&prefix, namespace, current);
    let key = namespace_key(namespace);
    let stored = warehouse.store(&key, bytes, |operation| {
        operation.create_only().with_fence(guards, receipts)
    });
    stored.await.map_err(|error| match error.status {
        StatusCode::CONFLICT => IcebergError::conflict(
            "AlreadyExistsException",
            format!("namespace {namespace} exists"),
        ),
        _ => error,
    })?;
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
    let current = marker(&warehouse, namespace).await?;
    let Some((head, _)) = warehouse.read(&namespace_key(namespace), None).await? else {
        return Err(no_namespace(namespace));
    };
    for table in warehouse
        .children(&format!("{TABLES_PREFIX}{namespace}/"))
        .await?
    {
        if warehouse
            .read(&pointer_key(namespace, &table), None)
            .await?
            .is_some()
        {
            return Err(IcebergError::conflict(
                "NamespaceNotEmptyException",
                format!("namespace {namespace} still holds table {table}"),
            ));
        }
    }
    let (guards, receipts) = marker_fence(&prefix, namespace, current);
    let delete = DeleteObjectOperation::new(DeleteObjectInput {
        bucket: prefix.clone(),
        key: namespace_key(namespace),
        version_id: None,
        group_id: warehouse.info.group_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        deleted_by: auth.user_id,
    })
    .with_head(head)
    .with_table(warehouse.write())
    .with_restrictions(auth.path_restrictions.clone())
    .with_fence(guards, receipts);
    match drive(delete, state.get_ctx().as_ref()).await {
        Ok(_) => Ok(StatusCode::NO_CONTENT),
        Err(error) if is_raced(&error) => Err(IcebergError::conflict(
            "NamespaceNotEmptyException",
            format!("namespace {namespace} changed while it was dropped"),
        )),
        Err(error) => Err(internal(error)),
    }
}

/// A delete that lost its guard or head to a concurrent catalog change.
pub(super) fn is_raced(error: &aruna_ops_data::s3::object::delete::DeleteObjectError) -> bool {
    use aruna_ops_data::s3::object::delete::DeleteObjectError;
    matches!(
        error,
        DeleteObjectError::FenceTaken | DeleteObjectError::VersionChanged
    )
}
