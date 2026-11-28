//! Creates, loads, commits and drops the tables of a namespace: `pointer.json` names the current
//! metadata file, and a commit writes the next one create-only and moves the pointer by CAS.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, TABLE_RETIREMENT_KEYSPACE};
use aruna_core::query::{IcebergInput, QueryOutput, QueryTask};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TABLES_PREFIX, TablePointer, namespace_key, pointer_key,
    table_root, valid_name,
};
use aruna_core::types::Key;
use aruna_ops_data::s3::bucket::table::HeadRowOperation;
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_data::s3::object::head::{HeadObjectError, HeadObjectInput, HeadObjectOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use ulid::Ulid;

use super::namespaces::{is_raced, marker, marker_fence};
use super::{Answer, CallerToken, IcebergError, Warehouse, internal, namespace_name};
use crate::auth::RealmAuth;
use crate::error::ServerError;
use crate::routes::storage::query::{run_catalog, run_reading};
use crate::server::state::ServerState;

type TablePath = Path<(String, String, String)>;

fn no_table(namespace: &str, table: &str) -> IcebergError {
    IcebergError::missing(
        "NoSuchTableException",
        format!("table {namespace}.{table} does not exist"),
    )
}

fn no_namespace(namespace: &str) -> IcebergError {
    IcebergError::missing(
        "NoSuchNamespaceException",
        format!("namespace {namespace} does not exist"),
    )
}

/// The checked namespace and table names of a request path.
/// The ledger row of `entry`, under a fresh entry id.
pub(super) fn ledger_row(bucket: &str, entry: &RetirementEntry) -> Answer<(String, Key, Key)> {
    let key = entry.key(bucket, Ulid::generate().to_bytes());
    let value = entry.to_bytes().map_err(internal)?;
    Ok((
        TABLE_RETIREMENT_KEYSPACE.to_string(),
        key.into(),
        value.into(),
    ))
}

/// The manifest lists of `before` that `after` no longer names, the snapshots a commit expired.
pub(super) fn removed_lists(before: &str, after: &str) -> Vec<String> {
    let lists = |json: &str| -> std::collections::BTreeSet<String> {
        let document: Value = serde_json::from_str(json).unwrap_or_default();
        let snapshots = document["snapshots"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let lists = snapshots
            .iter()
            .filter_map(|snapshot| snapshot["manifest-list"].as_str());
        lists.map(str::to_string).collect()
    };
    lists(before).difference(&lists(after)).cloned().collect()
}

pub(super) fn names<'p>(namespace: &'p String, table: &'p str) -> Answer<(&'p str, &'p str)> {
    let namespace = namespace_name(std::slice::from_ref(namespace))?;
    match valid_name(table) {
        true => Ok((namespace, table)),
        false => Err(IcebergError::bad(
            "table names are lowercase letters, digits and underscores",
        )),
    }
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

/// Guards on every file `next` reaches that `before` does not: each lies in the table at `root`
/// and has a live head, which the pointer move then requires as read here.
pub(super) async fn file_guards(
    (warehouse, token): (&Warehouse<'_>, &TokenGrant),
    root: &str,
    (before, next): (&str, &str),
) -> Answer<Vec<(String, Key, Option<Key>)>> {
    let known = reachable(warehouse, token, root, before).await?;
    let mut guards = Vec::new();
    for key in reachable(warehouse, token, root, next).await? {
        if known.contains(&key) {
            continue;
        }
        // The row is read first: a delete after it moves the row and fails the pointer move.
        let row = HeadRowOperation::new(&warehouse.bucket, &key).map_err(internal)?;
        let row = drive(row, warehouse.state.get_ctx().as_ref()).await;
        let row = row.map_err(internal)?;
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: warehouse.bucket.clone(),
            key: key.clone(),
            version_id: None,
        });
        match drive(head, warehouse.state.get_ctx().as_ref()).await {
            Ok(_) if row.is_some() => {}
            Ok(_)
            | Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => {
                let message = format!("the commit names {key}, which is not stored");
                return Err(IcebergError::bad(message));
            }
            Err(error) => return Err(internal(error)),
        }
        let head_key = BlobHeadKey::new(&warehouse.bucket, &key).to_bytes();
        guards.push((
            BLOB_HEAD_KEYSPACE.to_string(),
            head_key.map_err(internal)?.into(),
            row,
        ));
    }
    Ok(guards)
}

/// Every file of the table the metadata at `location` reaches over all its snapshots, each
/// refused unless it is a key below `root` of this bucket.
async fn reachable(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    root: &str,
    location: &str,
) -> Answer<std::collections::BTreeSet<String>> {
    let task = QueryTask::TableFiles {
        input: IcebergInput {
            bucket: warehouse.bucket.clone(),
            metadata_location: location.to_string(),
            snapshot_id: None,
        },
        all_snapshots: true,
    };
    let scope = (&warehouse.info, warehouse.registration.incarnation);
    let reading = (warehouse.state, warehouse.auth, token);
    let output = run_reading(reading, scope, (&warehouse.bucket, root), task).await;
    let unreadable = |error: ServerError| {
        IcebergError::bad(format!(
            "the commit names files that cannot be read: {error}"
        ))
    };
    let QueryOutput::Files { files } = output.map_err(unreadable)? else {
        return Err(internal("the worker answered another task"));
    };
    let mut keys = std::collections::BTreeSet::new();
    for file in files {
        let key = warehouse.key_of(&file).filter(|key| key.starts_with(root));
        let key = key.ok_or_else(|| IcebergError::bad(format!("{file} lies outside the table")))?;
        keys.insert(key.to_string());
    }
    Ok(keys)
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

fn unix_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.map_or(0, |since| since.as_millis() as u64)
}

pub(super) async fn list(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace)): Path<(String, String)>,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let namespace = namespace_name(std::slice::from_ref(&namespace))?;
    warehouse
        .allow(&format!("{TABLES_PREFIX}{namespace}"), Permission::READ)
        .await?;
    if warehouse
        .read(&namespace_key(namespace), None)
        .await?
        .is_none()
    {
        return Err(no_namespace(namespace));
    }
    let mut identifiers = Vec::new();
    for table in warehouse
        .children(&format!("{TABLES_PREFIX}{namespace}/"))
        .await?
    {
        if valid_name(&table) && pointer(&warehouse, namespace, &table).await?.is_some() {
            identifiers.push(json!({ "namespace": [namespace], "name": table }));
        }
    }
    Ok(Json(json!({ "identifiers": identifiers })))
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
    let current = marker(&warehouse, namespace).await?;
    if warehouse
        .read(&namespace_key(namespace), None)
        .await?
        .is_none()
    {
        return Err(no_namespace(namespace));
    }
    let exists = || {
        IcebergError::conflict(
            "AlreadyExistsException",
            format!("{namespace}.{table} exists"),
        )
    };
    if pointer(&warehouse, namespace, table).await?.is_some() {
        return Err(exists());
    }
    let table_uuid = uuid::Uuid::new_v4().to_string();
    let root = table_root(namespace, table, &table_uuid);
    let task = QueryTask::CreateTable {
        request: request.to_string(),
        location: warehouse.location(root.trim_end_matches('/')),
        table_uuid: table_uuid.clone(),
    };
    let built_output = run_catalog(&state, (&auth, &token), task).await?;
    let (key, json) = built(&warehouse, built_output, &root)?;
    let stored = warehouse.store(&key, json.clone().into_bytes(), |operation| {
        operation.create_only()
    });
    stored.await?;
    let pointer = TablePointer {
        table_uuid,
        format_version: 2,
        sequence_number: 0,
        metadata_location: warehouse.location(&key),
        updated_at_ms: unix_ms(),
    };
    let (guards, receipts) = marker_fence(&prefix, namespace, current);
    let bytes = pointer.to_json().map_err(internal)?;
    let key = pointer_key(namespace, table);
    let stored = warehouse.store(&key, bytes, |operation| {
        operation.create_only().with_fence(guards, receipts)
    });
    if let Err(error) = stored.await {
        if error.status != StatusCode::CONFLICT {
            return Err(error);
        }
        // The name was taken, the namespace dropped, or another create moved the marker first.
        if warehouse
            .read(&namespace_key(namespace), None)
            .await?
            .is_none()
        {
            return Err(no_namespace(namespace));
        }
        return match self::pointer(&warehouse, namespace, table).await? {
            Some(_) => Err(exists()),
            None => Err(IcebergError::conflict(
                "CommitFailedException",
                "another change in the namespace came first; retry the create",
            )),
        };
    }
    loaded(&pointer.metadata_location, &json)
}

pub(super) async fn load(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path((prefix, namespace, table)): TablePath,
) -> Answer<Json<Value>> {
    let warehouse = Warehouse::open(&state, &auth, &prefix).await?;
    let (namespace, table) = names(&namespace, &table)?;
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
    let (namespace, table) = names(&namespace, &table)?;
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
    let next = TablePointer {
        sequence_number: current.sequence_number + 1,
        metadata_location: warehouse.location(&key),
        updated_at_ms: unix_ms(),
        ..current.clone()
    };
    // The replaced metadata is retired with the pointer move, its grace running from now.
    let entry = RetirementEntry {
        kind: RetiredKind::ReplacedMetadata,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: current.table_uuid.clone(),
        metadata_location: current.metadata_location.clone(),
        removed_manifest_lists: removed_lists(&before, &json),
        purge_requested: false,
        retired_at_ms: next.updated_at_ms,
    };
    let retired = ledger_row(&warehouse.bucket, &entry)?;
    let before = current.metadata_location.as_str();
    let next_location = next.metadata_location.as_str();
    let guards = file_guards((warehouse, token), &root, (before, next_location)).await?;
    let bytes = next.to_json().map_err(internal)?;
    let key = pointer_key(namespace, table);
    let stored = warehouse.store(&key, bytes, |operation| {
        let operation = operation.with_expected_head(Some(head));
        operation
            .with_fence(guards, Vec::new())
            .with_rows(vec![retired])
    });
    stored.await.map_err(|error| match error.status {
        StatusCode::CONFLICT => IcebergError::conflict(
            "CommitFailedException",
            "the table changed during the commit; retry on fresh metadata",
        ),
        _ => error,
    })?;
    Ok((next.metadata_location, json))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DropParams {
    #[serde(default)]
    purge_requested: bool,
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
    let root = table_root(namespace, table, &current.table_uuid);
    // The whole incarnation is retired with the drop; a requested purge waits the same grace.
    let entry = RetirementEntry {
        kind: RetiredKind::DroppedTable,
        namespace: namespace.to_string(),
        table: table.to_string(),
        table_uuid: current.table_uuid.clone(),
        metadata_location: current.metadata_location.clone(),
        removed_manifest_lists: Vec::new(),
        purge_requested: params.purge_requested,
        retired_at_ms: unix_ms(),
    };
    let retired = ledger_row(&prefix, &entry)?;
    let delete = DeleteObjectOperation::new(DeleteObjectInput {
        bucket: prefix.clone(),
        key: pointer_key(namespace, table),
        version_id: None,
        group_id: warehouse.info.group_id,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
        deleted_by: auth.user_id,
    })
    .with_head(head)
    .with_table(warehouse.write())
    .with_restrictions(auth.path_restrictions.clone())
    .with_rows(vec![retired]);
    match drive(delete, state.get_ctx().as_ref()).await {
        Ok(_) => {
            tracing::debug!(purge = params.purge_requested, %root, "A table was dropped");
            Ok(StatusCode::NO_CONTENT)
        }
        Err(error) if is_raced(&error) => Err(IcebergError::conflict(
            "CommitFailedException",
            "the table changed while it was dropped",
        )),
        Err(error) => Err(internal(error)),
    }
}
