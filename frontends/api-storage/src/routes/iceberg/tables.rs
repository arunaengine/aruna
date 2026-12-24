//! Creates, loads, commits and drops the tables of a namespace: `pointer.json` names the current
//! metadata file, and a commit writes the next one create-only and moves the pointer by CAS.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_clock::unix_timestamp_millis;
use aruna_core::query::{QueryOutput, QueryTask};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TABLES_PREFIX, TablePointer, namespace_key, pointer_key,
    removed_lists, table_root, valid_name,
};
use aruna_ops_data::s3::bucket::catalog::{CatalogError, CreateTableOperation, DropTableOperation};
use aruna_ops_data::s3::bucket::commit::{CommitTable, CommitTableError, CommitTableOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use ulid::Ulid;

use super::warehouse::ListQuery;
use super::{Answer, CallerToken, IcebergError, Warehouse, internal, namespace_name};
use crate::auth::RealmAuth;
use crate::routes::storage::query::run_catalog;
use crate::routes::storage::writes::put_server_error;
use crate::server::state::ServerState;

type TablePath = Path<(String, String, String)>;

fn no_table(namespace: &str, table: &str) -> IcebergError {
    IcebergError::missing(
        "NoSuchTableException",
        format!("table {namespace}.{table} does not exist"),
    )
}

pub(super) fn no_namespace(namespace: &str) -> IcebergError {
    IcebergError::missing(
        "NoSuchNamespaceException",
        format!("namespace {namespace} does not exist"),
    )
}

/// A refused catalog change as the Iceberg REST catalog answers it.
pub(super) fn catalog_error(error: CatalogError) -> IcebergError {
    match error {
        CatalogError::NoNamespace(namespace) => no_namespace(&namespace),
        CatalogError::Exists(name) => {
            IcebergError::conflict("AlreadyExistsException", format!("{name} exists"))
        }
        CatalogError::NotEmpty { namespace, table } => IcebergError::conflict(
            "NamespaceNotEmptyException",
            format!("namespace {namespace} still holds table {table}"),
        ),
        CatalogError::Raced => IcebergError::conflict(
            "CommitFailedException",
            "another change in the namespace came first; retry",
        ),
        CatalogError::Put(error) => put_server_error(error).into(),
        error => internal(error),
    }
}

/// A pointer move that did not happen, as the catalog answers it: a conflict to rebuild on,
/// a refusal of the files the commit names, or an outage to retry.
pub(super) fn commit_error(error: CommitTableError) -> IcebergError {
    match error {
        CommitTableError::Conflict => IcebergError::conflict(
            "CommitFailedException",
            "the table changed during the commit; retry on fresh metadata",
        ),
        CommitTableError::Invalid(reason) => IcebergError::bad(reason),
        CommitTableError::Retry(reason) => IcebergError::unavailable(reason),
        CommitTableError::Put(error) => put_server_error(error).into(),
        CommitTableError::Released(error) => internal(error),
    }
}

/// The checked namespace and table names of a request path.
pub(super) fn names<'p>(namespace: &'p String, table: &'p str) -> Answer<(&'p str, &'p str)> {
    let namespace = namespace_name(std::slice::from_ref(namespace))?;
    match valid_name(table) {
        true => Ok((namespace, table)),
        false => Err(IcebergError::bad(
            "table names are lowercase letters, digits and underscores",
        )),
    }
}

/// The names of a read. A name no table can have is a missing table: clients ask this way for
/// branches and metadata tables, and go on only after that answer.
fn read_names<'p>(namespace: &'p String, table: &'p str) -> Answer<(&'p str, &'p str)> {
    names(namespace, table).map_err(|_| no_table(namespace, table))
}

pub(super) fn table_path(namespace: &str, table: &str) -> String {
    format!("{TABLES_PREFIX}{namespace}/{table}")
}

/// A table's pointer and its version, `None` when the table does not exist.
pub(super) async fn pointer(
    warehouse: &Warehouse<'_>,
    namespace: &str,
    table: &str,
) -> Answer<Option<(Ulid, TablePointer)>> {
    let Some((version, bytes)) = warehouse.read(&pointer_key(namespace, table), None).await? else {
        return Ok(None);
    };
    let pointer = TablePointer::from_json(&bytes).map_err(internal)?;
    Ok(Some((version, pointer)))
}

/// The metadata JSON the pointer names, which must be one of its table's own files.
pub(super) async fn metadata(warehouse: &Warehouse<'_>, pointer: &TablePointer) -> Answer<String> {
    let key = warehouse.key_of(&pointer.metadata_location);
    let key = key.ok_or_else(|| internal("the pointer names a file of another bucket"))?;
    let Some((_, bytes)) = warehouse.read(key, None).await? else {
        return Err(internal("the pointer names a missing metadata file"));
    };
    String::from_utf8(bytes.to_vec()).map_err(internal)
}

/// The metadata file the worker built, checked to lie in `root`'s metadata folder.
fn built(warehouse: &Warehouse<'_>, output: QueryOutput, root: &str) -> Answer<(String, String)> {
    let QueryOutput::Metadata { location, json } = output else {
        return Err(internal("the worker answered another task"));
    };
    let key = warehouse.key_of(&location).unwrap_or_default();
    match key.starts_with(&format!("{root}metadata/")) {
        true => Ok((key.to_string(), json)),
        false => Err(internal("the worker named a file outside the table")),
    }
}

fn loaded(location: &str, json: &str) -> Answer<Json<Value>> {
    let metadata: Value = serde_json::from_str(json).map_err(internal)?;
    Ok(Json(json!({
        "metadata-location": location,
        "metadata": metadata,
        "config": {},
    })))
}

pub(super) async fn list(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
    Query(query): Query<ListQuery>,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    warehouse.require_namespace(namespace).await?;
    let (names, token) = warehouse.children(Some(namespace), query).await?;
    let identifiers: Vec<_> = names
        .into_iter()
        .map(|table| json!({ "namespace": [namespace], "name": table }))
        .collect();
    let mut body = json!({ "identifiers": identifiers });
    if let Some(token) = token {
        body["next-page-token"] = token.into();
    }
    Ok(Json(body))
}

/// Creates a table at a location the server chooses, `_tables/<ns>/<table>/<table_uuid>`. The
/// pointer is created with the namespace marker guarded, so a namespace drop never hides it.
pub(super) async fn create(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    CallerToken(token): CallerToken,
    Path((prefix, namespace)): Path<(String, String)>,
    Json(request): Json<Value>,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let table = request["name"].as_str().unwrap_or_default().to_string();
    let (namespace, table) = names(&namespace, &table)?;
    if request["stage-create"].as_bool() == Some(true) {
        return Err(IcebergError::bad("staged table creation is not supported"));
    }
    if !request["location"].is_null() {
        return Err(IcebergError::bad(
            "the catalog chooses every table location",
        ));
    }
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    if warehouse
        .read(&namespace_key(namespace), None)
        .await?
        .is_none()
    {
        return Err(no_namespace(namespace));
    }
    if pointer(&warehouse, namespace, table).await?.is_some() {
        let message = format!("{namespace}.{table} exists");
        return Err(IcebergError::conflict("AlreadyExistsException", message));
    }
    let ((_, pointer), json) = create_at(&warehouse, &token, (namespace, table), &request).await?;
    loaded(&pointer.metadata_location, &json)
}

/// Creates `namespace.table` from a REST create `request` at a fresh table UUID: its first
/// metadata create-only, then the pointer guarded on the namespace marker.
pub(super) async fn create_at(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    request: &Value,
) -> Answer<((Ulid, TablePointer), String)> {
    let table_uuid = uuid::Uuid::new_v4().to_string();
    let root = table_root(namespace, table, &table_uuid);
    let task = QueryTask::CreateTable {
        request: request.to_string(),
        location: warehouse.location(root.trim_end_matches('/')),
        table_uuid: table_uuid.clone(),
    };
    let built_output = run_catalog(warehouse.state, (warehouse.auth, token), task).await?;
    let (key, json) = built(warehouse, built_output, &root)?;
    let stored = warehouse.store(&key, json.clone().into_bytes(), |operation| {
        operation.create_only()
    });
    stored.await?;
    let pointer = TablePointer {
        table_uuid,
        format_version: 2,
        sequence_number: 0,
        metadata_location: warehouse.location(&key),
        updated_at_ms: unix_timestamp_millis(),
    };
    let bytes = pointer.to_json().map_err(internal)?;
    let key = pointer_key(namespace, table);
    let put = warehouse.prepare(&key, bytes).await?;
    let create = CreateTableOperation::new((&warehouse.bucket, namespace, table), put);
    let stored = drive(create, warehouse.state.get_ctx().as_ref()).await;
    let stored = stored.map_err(catalog_error)?;
    warehouse.finish(&key, &stored).await;
    Ok(((stored.version_id, pointer), json))
}

pub(super) async fn load(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace, table)): TablePath,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let (namespace, table) = read_names(&namespace, &table)?;
    warehouse
        .allow(&table_path(namespace, table), Permission::READ)
        .await?;
    let Some((_, pointer)) = pointer(&warehouse, namespace, table).await? else {
        return Err(no_table(namespace, table));
    };
    let json = metadata(&warehouse, &pointer).await?;
    loaded(&pointer.metadata_location, &json)
}

pub(super) async fn exists(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace, table)): TablePath,
) -> Answer<StatusCode> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let (namespace, table) = read_names(&namespace, &table)?;
    warehouse
        .allow(&table_path(namespace, table), Permission::READ)
        .await?;
    match pointer(&warehouse, namespace, table).await? {
        Some(_) => Ok(StatusCode::NO_CONTENT),
        None => Err(no_table(namespace, table)),
    }
}

/// Applies a commit: the worker checks its requirements against the metadata the pointer named,
/// the next metadata file is written create-only, and the pointer moves only from that version.
pub(super) async fn commit(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    CallerToken(token): CallerToken,
    Path((prefix, namespace, table)): TablePath,
    Json(request): Json<Value>,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let (namespace, table) = names(&namespace, &table)?;
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    let (location, json) = apply(&warehouse, &token, (namespace, table), &request).await?;
    Ok(Json(json!({
        "metadata-location": location,
        "metadata": serde_json::from_str::<Value>(&json).map_err(internal)?,
    })))
}

/// Applies a commit `request` to the table's current metadata and moves its pointer, retiring
/// the replaced metadata file in the same transaction; answers the new metadata and its file.
pub(super) async fn apply(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    request: &Value,
) -> Answer<(String, String)> {
    let Some((head, current)) = pointer(warehouse, namespace, table).await? else {
        return Err(no_table(namespace, table));
    };
    let before = metadata(warehouse, &current).await?;
    let read = TableRead {
        head,
        current,
        before,
    };
    apply_at(warehouse, token, (namespace, table), read, request).await
}

/// The pointer version a commit builds on, its pointer and the metadata JSON it names.
pub(super) struct TableRead {
    pub head: Ulid,
    pub current: TablePointer,
    pub before: String,
}

/// Applies `request` on exactly `read`: the move conflicts once the pointer moved past it.
pub(super) async fn apply_at(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    read: TableRead,
    request: &Value,
) -> Answer<(String, String)> {
    let TableRead {
        head,
        current,
        before,
    } = read;
    let task = QueryTask::CommitTable {
        metadata: before.clone(),
        metadata_location: current.metadata_location.clone(),
        commit: request.to_string(),
    };
    let root = table_root(namespace, table, &current.table_uuid);
    let output = run_catalog(warehouse.state, (warehouse.auth, token), task).await?;
    let (key, json) = built(warehouse, output, &root)?;
    let stored = warehouse.store(&key, json.clone().into_bytes(), |operation| {
        operation.create_only()
    });
    stored.await?;
    let read = TableRead {
        head,
        current,
        before,
    };
    let moved = move_pointer(warehouse, token, (namespace, table), read, (&key, json)).await;
    moved?.map_err(commit_error)
}

/// Moves the pointer read in `read` to the metadata file `key` holding `json`, retiring the
/// replaced metadata file in the same transaction; a refused move is answered as it is.
pub(super) async fn move_pointer(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table): (&str, &str),
    read: TableRead,
    (key, json): (&str, String),
) -> Answer<Result<(String, String), CommitTableError>> {
    let TableRead {
        head,
        current,
        before,
    } = read;
    let root = table_root(namespace, table, &current.table_uuid);
    let next = TablePointer {
        sequence_number: current.sequence_number + 1,
        metadata_location: warehouse.location(key),
        updated_at_ms: unix_timestamp_millis(),
        ..current.clone()
    };
    // The replaced metadata is retired with the pointer move, its grace running from now.
    let retired = RetirementEntry {
        kind: RetiredKind::ReplacedMetadata,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: current.table_uuid.clone(),
        metadata_location: current.metadata_location.clone(),
        removed_manifest_lists: removed_lists(&before, &json).map_err(internal)?,
        retired_at_ms: next.updated_at_ms,
    };
    let commit = CommitTable {
        head,
        before: current.metadata_location.clone(),
        next_pointer: next.clone(),
        retired,
        receipt: None,
        guards: Vec::new(),
        claim: None,
    };
    let pointer_file = pointer_key(namespace, table);
    let put = warehouse.prepare(&pointer_file, next.to_json().map_err(internal)?);
    let operation = CommitTableOperation::new((warehouse.scope(token), root), commit, put.await?);
    let stored = match drive(operation, warehouse.state.get_ctx().as_ref()).await {
        Ok(stored) => stored,
        Err(error) => return Ok(Err(error)),
    };
    warehouse.finish(&pointer_file, &stored).await;
    Ok(Ok((next.metadata_location, json)))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DropParams {
    #[serde(default)]
    purge_requested: bool,
    /// The table the caller means; a table replaced meanwhile is refused, not dropped.
    #[serde(default)]
    expected_table_uuid: Option<String>,
}

/// Refuses a drop that names another table than the one the pointer holds now.
fn expect_table(expected: Option<&str>, current: &TablePointer) -> Answer<()> {
    match expected {
        Some(expected) if expected != current.table_uuid => Err(IcebergError::conflict(
            "CommitFailedException",
            "the table changed before it was dropped",
        )),
        _ => Ok(()),
    }
}

/// Drops a table by covering its pointer. Its files are retired, never deleted here, so a
/// requested purge happens after the grace period and never takes a version a release pins.
pub(super) async fn drop(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace, table)): TablePath,
    Query(params): Query<DropParams>,
) -> Answer<StatusCode> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let (namespace, table) = names(&namespace, &table)?;
    warehouse
        .allow(&table_path(namespace, table), Permission::WRITE)
        .await?;
    let Some((head, current)) = pointer(&warehouse, namespace, table).await? else {
        return Err(no_table(namespace, table));
    };
    expect_table(params.expected_table_uuid.as_deref(), &current)?;
    drop_at(&warehouse, (namespace, table), (head, &current)).await?;
    let root = table_root(namespace, table, &current.table_uuid);
    tracing::debug!(purge = params.purge_requested, %root, "A table was dropped");
    Ok(StatusCode::NO_CONTENT)
}

/// Covers the pointer version `head`, which holds `current`, and retires the whole table with
/// it; a pointer that moved meanwhile is a conflict and stays.
pub(super) async fn drop_at(
    warehouse: &Warehouse<'_>,
    (namespace, table): (&str, &str),
    (head, current): (Ulid, &TablePointer),
) -> Answer<()> {
    // The whole incarnation is retired with the drop; a requested purge waits the same grace.
    let entry = RetirementEntry {
        kind: RetiredKind::DroppedTable,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: current.table_uuid.clone(),
        metadata_location: current.metadata_location.clone(),
        removed_manifest_lists: Vec::new(),
        retired_at_ms: unix_timestamp_millis(),
    };
    let delete = warehouse.delete(&pointer_key(namespace, table), head);
    let dropped = DropTableOperation::new(&warehouse.bucket, entry, delete);
    match drive(dropped, warehouse.state.get_ctx().as_ref()).await {
        Ok(_) => Ok(()),
        Err(CatalogError::Raced) => Err(IcebergError::conflict(
            "CommitFailedException",
            "the table changed while it was dropped",
        )),
        Err(error) => Err(catalog_error(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current() -> TablePointer {
        TablePointer {
            table_uuid: "0198a5b2-7c1e-7000-8000-000000000002".to_string(),
            format_version: 2,
            sequence_number: 1,
            metadata_location: "s3://lake/_tables/ns/events/metadata/00001.json".to_string(),
            updated_at_ms: 1,
        }
    }

    // A drop meant for a table that was replaced meanwhile leaves the replacement alone.
    #[test]
    fn replaced_table_refused() {
        let stale = expect_table(Some("0198a5b2-7c1e-7000-8000-000000000001"), &current());
        let refused = stale.expect_err("the replacement must not be dropped");
        assert_eq!(refused.status, StatusCode::CONFLICT);
    }

    #[test]
    fn current_table_drops() {
        let table = current();
        assert!(expect_table(Some(&table.table_uuid), &table).is_ok());
        assert!(expect_table(None, &table).is_ok());
    }
}
