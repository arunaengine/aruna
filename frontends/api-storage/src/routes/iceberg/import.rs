//! Imports one uploaded tabular file into a table: a worker converts it to Parquet, the namespace
//! and table are created when asked, and the data file is appended by a fenced pointer move.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::query::{
    ColumnOverride, CommitFile, FileCompression, FileFormat, IcebergInput, InferredColumn,
    QueryOutput, QueryTask, WorkClass,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::table_bucket::{
    TABLES_PREFIX, TablePointer, namespace_key, table_root, valid_name,
};
use aruna_ops_data::s3::bucket::catalog::CatalogError;
use aruna_ops_data::s3::bucket::commit::CommitTableError;
use serde_json::{Value, json};

use super::namespaces::create_marker;
use super::tables::{
    TableRead, catalog_error, commit_error, create_at, drop_at, metadata, move_pointer,
    no_namespace, pointer, table_path,
};
use super::{IcebergError, Warehouse, internal};
use crate::error::ServerError;
use crate::routes::storage::query::{readable_bucket, run_reading, run_unread};
use crate::server::state::ServerState;

/// Pointer moves that lose to another writer are built again on its metadata this often.
const COMMIT_TRIES: usize = 5;
const PARQUET_MEDIA: &str = "application/vnd.apache.parquet";
const AVRO_MEDIA: &str = "application/avro";

/// Whether an import creates its table, appends to it, or either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ImportMode {
    Create,
    Append,
    Either,
}

/// One uploaded file as the worker reads it.
pub(crate) struct Upload {
    pub data: Vec<u8>,
    pub format: FileFormat,
    pub compression: FileCompression,
    pub sheet: Option<String>,
    pub has_header: bool,
}

/// What an import may create and how its rows are laid out.
pub(crate) struct ImportPlan {
    pub mode: ImportMode,
    pub create_namespace: bool,
    pub columns: Vec<ColumnOverride>,
    pub sort_by: Vec<String>,
    pub lookup: Vec<String>,
}

/// What an import changed.
pub(crate) struct Imported {
    pub created_namespace: bool,
    pub created_table: bool,
    /// The appended snapshot; none when the file held no data row.
    pub snapshot_id: Option<i64>,
    pub row_count: u64,
    pub bytes: u64,
    pub columns: Vec<InferredColumn>,
    pub metadata_location: String,
}

/// Admits an upload to `bucket`: a table bucket that is not vault locked, with WRITE on the
/// table `named`, or on every table when it is `None`.
pub(crate) async fn import_allowed(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
    named: Option<(&str, &str)>,
) -> Result<(), ServerError> {
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    readable_bucket(state, bucket).await?;
    let path = match named {
        Some((namespace, table)) => {
            if !(valid_name(namespace) && valid_name(table)) {
                return Err(IcebergError::bad("the table name is not valid").into());
            }
            table_path(namespace, table)
        }
        None => TABLES_PREFIX.to_string(),
    };
    Ok(warehouse.allow(&path, Permission::WRITE).await?)
}

/// Converts `upload` in a worker and appends it to `namespace.table`, creating the namespace and
/// the table as `plan` allows.
pub(crate) async fn import(
    (state, auth, token): (&ServerState, &AuthContext, &TokenGrant),
    (bucket, namespace, table): (&str, &str, &str),
    plan: ImportPlan,
    upload: Upload,
) -> Result<Imported, ServerError> {
    import_allowed(state, auth, bucket, Some((namespace, table))).await?;
    let warehouse = Warehouse::open(state, auth, bucket).await?;
    let has_namespace = (warehouse.read(&namespace_key(namespace), None).await?).is_some();
    if !has_namespace {
        if plan.mode == ImportMode::Append || !plan.create_namespace {
            return Err(no_namespace(namespace).into());
        }
        let path = format!("{TABLES_PREFIX}{namespace}");
        warehouse.allow(&path, Permission::WRITE).await?;
    }
    let current = pointer(&warehouse, namespace, table).await?;
    let target = match (&current, plan.mode) {
        (Some(_), ImportMode::Create) => {
            let message = format!("{namespace}.{table} exists");
            return Err(IcebergError::conflict("AlreadyExistsException", message).into());
        }
        (None, ImportMode::Append) => {
            let message = format!("table {namespace}.{table} does not exist");
            return Err(IcebergError::missing("NoSuchTableException", message).into());
        }
        (Some((_, pointer)), _) => {
            let metadata = metadata(&warehouse, pointer).await?;
            appendable(&metadata)?;
            Some(current_schema(&metadata)?)
        }
        (None, _) => None,
    };
    let task = QueryTask::ConvertTabular {
        data: upload.data,
        format: upload.format,
        compression: upload.compression,
        sheet: upload.sheet,
        has_header: upload.has_header,
        target_schema_json: target,
        column_overrides: plan.columns,
        sort_by: plan.sort_by,
        lookup: plan.lookup,
    };
    let converted = run_unread(state, (auth, token), WorkClass::Maintenance, task).await?;
    let QueryOutput::ConvertedParquet {
        schema_json,
        parquet_bytes,
        row_count,
        columns,
    } = converted
    else {
        return Err(internal("the worker answered another task").into());
    };
    if current.is_some() && row_count == 0 {
        let message = "the file holds no data rows; nothing was appended";
        return Err(IcebergError::bad(message).into());
    }
    let created_namespace = !has_namespace && namespace_made(&warehouse, namespace).await?;
    let (table_pointer, created_table) = match current {
        Some((_, pointer)) => (pointer, false),
        None => {
            let schema: Value = serde_json::from_str(&schema_json).map_err(internal)?;
            let request = json!({ "name": table, "schema": schema });
            let (created, _) = create_at(&warehouse, token, (namespace, table), &request).await?;
            (created, true)
        }
    };
    let mut imported = Imported {
        created_namespace,
        created_table,
        snapshot_id: None,
        row_count,
        bytes: 0,
        columns,
        metadata_location: table_pointer.metadata_location.clone(),
    };
    // A header-only file creates the table without a snapshot.
    if row_count == 0 {
        return Ok(imported);
    }
    let root = table_root(namespace, table, &table_pointer.table_uuid);
    let key = format!("{root}data/00000-{}.parquet", uuid::Uuid::new_v4());
    imported.bytes = parquet_bytes.len() as u64;
    let file = CommitFile {
        location: warehouse.location(&key),
        bytes: imported.bytes,
    };
    let names = (namespace, table, table_pointer.table_uuid.as_str());
    let appended = async {
        let stored = warehouse.store_file(&key, parquet_bytes, PARQUET_MEDIA);
        stored.await?;
        append(&warehouse, token, names, file).await
    };
    let (snapshot_id, location) = match appended.await {
        Ok(appended) => appended,
        Err(error) => {
            if created_table {
                undo_create(&warehouse, (namespace, table), &table_pointer).await;
            }
            return Err(error.into());
        }
    };
    imported.snapshot_id = Some(snapshot_id);
    imported.metadata_location = location;
    Ok(imported)
}

/// The current schema of table metadata JSON, as JSON.
fn current_schema(metadata: &str) -> Result<String, IcebergError> {
    let metadata: Value = serde_json::from_str(metadata).map_err(internal)?;
    let current = &metadata["current-schema-id"];
    let schemas = metadata["schemas"].as_array();
    let schema = schemas.and_then(|all| all.iter().find(|schema| &schema["schema-id"] == current));
    let schema = schema.ok_or_else(|| internal("the table metadata names no current schema"))?;
    Ok(schema.to_string())
}

/// Refuses an append the commit could not take, before a data file is stored: imports append
/// only to unpartitioned format version 2 tables. The commit checks the same again.
fn appendable(metadata: &str) -> Result<(), IcebergError> {
    let metadata: Value = serde_json::from_str(metadata).map_err(internal)?;
    if metadata["format-version"] != 2 {
        let message = "imports append only to format version 2 tables";
        return Err(IcebergError::bad(message));
    }
    let default = &metadata["default-spec-id"];
    let specs = metadata["partition-specs"].as_array();
    let spec = specs.and_then(|all| all.iter().find(|spec| &spec["spec-id"] == default));
    let fields = spec.and_then(|spec| spec["fields"].as_array());
    // Void transforms partition nothing, as the commit's own check counts them.
    let unpartitioned = fields.is_some_and(|fields| {
        let void = |field: &Value| field["transform"] == "void";
        fields.iter().all(void)
    });
    match unpartitioned {
        true => Ok(()),
        false => Err(IcebergError::bad(
            "imports append only to unpartitioned tables",
        )),
    }
}

/// Creates the namespace marker; one created meanwhile by another request is used as it is.
async fn namespace_made(warehouse: &Warehouse<'_>, namespace: &str) -> Result<bool, IcebergError> {
    match create_marker(warehouse, namespace, Default::default()).await? {
        Ok(()) => Ok(true),
        Err(CatalogError::Raced | CatalogError::Exists(_))
            if (warehouse.read(&namespace_key(namespace), None).await?).is_some() =>
        {
            Ok(false)
        }
        Err(CatalogError::Raced) => Err(IcebergError::conflict(
            "CommitFailedException",
            format!("namespace {namespace} changed meanwhile; retry"),
        )),
        Err(error) => Err(catalog_error(error)),
    }
}

/// Appends the stored data `file` in a new snapshot: the worker builds it on the current
/// metadata, its files are stored create-only, and a lost pointer race builds it again.
async fn append(
    warehouse: &Warehouse<'_>,
    token: &TokenGrant,
    (namespace, table, table_uuid): (&str, &str, &str),
    file: CommitFile,
) -> Result<(i64, String), IcebergError> {
    let root = table_root(namespace, table, table_uuid);
    let inside = |location: &str| {
        let key = warehouse.key_of(location);
        let key = key.filter(|key| key.starts_with(&format!("{root}metadata/")));
        key.map(str::to_string)
            .ok_or_else(|| internal("the worker named a file outside the table"))
    };
    for _ in 0..COMMIT_TRIES {
        let Some((head, current)) = pointer(warehouse, namespace, table).await? else {
            let message = format!("table {namespace}.{table} was dropped during the import");
            return Err(IcebergError::conflict("CommitFailedException", message));
        };
        if current.table_uuid != table_uuid {
            let message = format!("table {namespace}.{table} was replaced during the import");
            return Err(IcebergError::conflict("CommitFailedException", message));
        }
        let before = metadata(warehouse, &current).await?;
        let task = QueryTask::FinishCommit {
            input: IcebergInput {
                bucket: warehouse.bucket.clone(),
                metadata_location: current.metadata_location.clone(),
                snapshot_id: None,
            },
            files: vec![file.clone()],
            base_snapshot_id: None,
            replaced: Vec::new(),
        };
        let scope = (&warehouse.info, warehouse.registration.incarnation);
        let caller = (warehouse.state, warehouse.auth, token);
        let built = run_reading(
            caller,
            scope,
            (warehouse.bucket.as_str(), root.as_str()),
            task,
        )
        .await?;
        let QueryOutput::Committed {
            location,
            json,
            snapshot_id,
            manifests,
        } = built
        else {
            return Err(internal("the worker answered another task"));
        };
        for manifest in manifests {
            let key = inside(&manifest.location)?;
            warehouse
                .store_file(&key, manifest.bytes, AVRO_MEDIA)
                .await?;
        }
        let key = inside(&location)?;
        let stored = warehouse.store(&key, json.clone().into_bytes(), |operation| {
            operation.create_only()
        });
        stored.await?;
        let read = TableRead {
            head,
            current,
            before,
        };
        match move_pointer(warehouse, token, (namespace, table), read, (&key, json)).await? {
            Ok((location, _)) => return Ok((snapshot_id, location)),
            Err(CommitTableError::Conflict) => continue,
            Err(error) => return Err(commit_error(error)),
        }
    }
    Err(IcebergError::conflict(
        "CommitFailedException",
        "the table kept changing during the import; retry",
    ))
}

/// Drops the table `created` by an import that could not append, so the same import works again.
/// A pointer that moved names rows, of this import or another writer, and stays.
async fn undo_create(
    warehouse: &Warehouse<'_>,
    (namespace, table): (&str, &str),
    created: &TablePointer,
) {
    let current = pointer(warehouse, namespace, table).await;
    if let Ok(Some((head, current))) = current
        && current == *created
    {
        // The import answers why it failed, also when its empty table cannot be dropped.
        let _ = drop_at(warehouse, (namespace, table), (head, &current)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_current_schema() {
        let metadata = json!({
            "current-schema-id": 1,
            "schemas": [
                { "schema-id": 0, "type": "struct", "fields": [] },
                { "schema-id": 1, "type": "struct", "fields": [
                    { "id": 1, "name": "id", "required": true, "type": "long" }
                ] }
            ]
        });
        let schema: Value =
            serde_json::from_str(&current_schema(&metadata.to_string()).unwrap()).unwrap();
        assert_eq!(schema["schema-id"], 1);
        assert!(current_schema(r#"{"current-schema-id": 3, "schemas": []}"#).is_err());
    }

    fn layout(version: u8, fields: Value) -> String {
        json!({
            "format-version": version,
            "default-spec-id": 1,
            "partition-specs": [
                { "spec-id": 0, "fields": [] },
                { "spec-id": 1, "fields": fields }
            ]
        })
        .to_string()
    }

    // Only the default spec counts, and a void transform partitions nothing.
    #[test]
    fn unpartitioned_appends() {
        assert!(appendable(&layout(2, json!([]))).is_ok());
        let void = json!([{ "source-id": 1, "field-id": 1000, "name": "id", "transform": "void" }]);
        assert!(appendable(&layout(2, void)).is_ok());
    }

    #[test]
    fn partitioned_append_refused() {
        let identity = json!([
            { "source-id": 1, "field-id": 1000, "name": "id", "transform": "identity" }
        ]);
        let refused = appendable(&layout(2, identity)).expect_err("a partitioned table");
        assert_eq!(refused.status, http::StatusCode::BAD_REQUEST);
    }

    #[test]
    fn version_one_refused() {
        let refused = appendable(&layout(1, json!([]))).expect_err("a format version 1 table");
        assert_eq!(refused.status, http::StatusCode::BAD_REQUEST);
    }
}
