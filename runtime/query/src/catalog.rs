//! Builds and advances Iceberg table metadata for the table bucket catalog, keeping every path in
//! the table, and opens a table at its metadata file for SQL with no catalog in the worker.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use aruna_core::query::{IcebergInput, QueryError, QueryOutput};
use datafusion::catalog::TableProvider;
use iceberg::io::FileIOBuilder;
use iceberg::spec::{
    FormatVersion, Schema, SortOrder, TableMetadata, TableMetadataBuilder, TableProperties,
    UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{MetadataLocation, TableCreation, TableRequirement, TableUpdate};
use iceberg::{Runtime, TableIdent};
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::ObjectStore;
use serde::Deserialize;
use uuid::Uuid;

/// The parts of an Iceberg REST create request the catalog takes; location and staging are the
/// server's and refused before a worker runs.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct CreateRequest {
    name: String,
    schema: Schema,
    partition_spec: Option<UnboundPartitionSpec>,
    write_order: Option<SortOrder>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

/// The requirements and updates of an Iceberg REST commit request.
#[derive(Debug, Deserialize)]
struct CommitRequest {
    #[serde(default)]
    requirements: Vec<TableRequirement>,
    #[serde(default)]
    updates: Vec<TableUpdate>,
}

fn invalid(error: impl std::fmt::Display) -> QueryError {
    QueryError::Refused(error.to_string())
}

/// Stored metadata the catalog cannot read or write.
fn broken(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}

/// Whether `error` came from an object store request that may succeed later: any store error
/// but a missing object or a confirmed denial.
pub(crate) fn store_outage(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(store) = error.downcast_ref::<object_store::Error>() {
            return !matches!(
                store,
                object_store::Error::NotFound { .. }
                    | object_store::Error::PermissionDenied { .. }
                    | object_store::Error::Unauthenticated { .. }
            );
        }
        current = error.source();
    }
    false
}

/// A failed read of stored table files: a store outage may clear, a missing or unreadable
/// file never does.
pub(crate) fn read_error(error: iceberg::Error) -> QueryError {
    match store_outage(&error) {
        true => QueryError::Unavailable(error.to_string()),
        false => QueryError::Failed(error.to_string()),
    }
}

/// The first metadata of a table at `location` with `table_uuid`, as `00000-<uuid>.metadata.json`.
pub(crate) fn create_table(
    request: &str,
    location: &str,
    table_uuid: &str,
) -> Result<QueryOutput, QueryError> {
    let mut request: CreateRequest = serde_json::from_str(request).map_err(invalid)?;
    // Clients name the version they want in this property; it is never stored as one.
    let version = (request.properties).remove(TableProperties::PROPERTY_FORMAT_VERSION);
    if version.is_some_and(|version| version != "2") {
        return Err(invalid("tables are created in format version 2 only"));
    }
    let uuid = Uuid::parse_str(table_uuid).map_err(invalid)?;
    let creation = TableCreation::builder()
        .name(request.name)
        .location(location.to_string())
        .schema(request.schema)
        .partition_spec_opt(request.partition_spec)
        .sort_order_opt(request.write_order)
        .properties(request.properties)
        .format_version(FormatVersion::V2)
        .build();
    let builder = TableMetadataBuilder::from_table_creation(creation).map_err(invalid)?;
    let metadata = builder.assign_uuid(uuid).build().map_err(invalid)?.metadata;
    let file = format!("{location}/metadata/00000-{}.metadata.json", Uuid::new_v4());
    encoded(&metadata, file, location)
}

/// Checks `commit` against `current`, read from `current_location`, and applies its updates as
/// the next metadata file. A failed requirement is a conflict the client retries on fresh state.
pub(crate) fn commit_table(
    current: &str,
    current_location: &str,
    commit: &str,
) -> Result<QueryOutput, QueryError> {
    let metadata: TableMetadata = serde_json::from_str(current).map_err(broken)?;
    let commit: CommitRequest = serde_json::from_str(commit).map_err(invalid)?;
    for requirement in &commit.requirements {
        requirement
            .check(Some(&metadata))
            .map_err(|error| QueryError::Conflict(error.to_string()))?;
    }
    let location = metadata.location().to_string();
    let mut builder = metadata.into_builder(Some(current_location.to_string()));
    for update in commit.updates {
        if matches!(
            update,
            TableUpdate::SetLocation { .. } | TableUpdate::AssignUuid { .. }
        ) {
            return Err(invalid("the catalog owns the table's location and UUID"));
        }
        builder = update.apply(builder).map_err(invalid)?;
    }
    let metadata = builder.build().map_err(invalid)?.metadata;
    let next = MetadataLocation::from_str(current_location).map_err(broken)?;
    encoded(&metadata, next.with_next_version().to_string(), &location)
}

/// The metadata as JSON at `file`, once every file it names is inside `location`.
pub(crate) fn encoded(
    metadata: &TableMetadata,
    file: String,
    location: &str,
) -> Result<QueryOutput, QueryError> {
    let inside = |path: &str| {
        path.strip_prefix(location)
            .is_some_and(|rest| rest.starts_with('/') && !rest.contains("/../"))
    };
    let mut paths = vec![file.as_str()];
    paths.extend(
        metadata
            .snapshots()
            .map(|snapshot| snapshot.manifest_list()),
    );
    paths.extend(
        metadata
            .statistics_iter()
            .map(|file| file.statistics_path.as_str()),
    );
    let partitions = metadata.partition_statistics_iter();
    paths.extend(partitions.map(|file| file.statistics_path.as_str()));
    if metadata.location() != location || !paths.iter().all(|path| inside(path)) {
        return Err(invalid("a file of the commit is outside the table"));
    }
    let json = serde_json::to_string(metadata).map_err(broken)?;
    Ok(QueryOutput::Metadata {
        location: file,
        json,
    })
}

/// A read-only provider of `input` that reads every file through `store`, the bucket's client.
pub async fn provider(
    store: Arc<dyn ObjectStore>,
    input: &IcebergInput,
) -> Result<Arc<dyn TableProvider>, QueryError> {
    let table = open_table(store, input).await?;
    let provider = match input.snapshot_id {
        Some(snapshot) => {
            IcebergStaticTableProvider::try_new_from_table_snapshot(table, snapshot).await
        }
        None => IcebergStaticTableProvider::try_new_from_table(table).await,
    };
    Ok(Arc::new(provider.map_err(invalid)?))
}

/// Every file `input` reaches: its metadata file and, for its snapshot or all of them, the
/// manifest lists, manifests, statistics and the live data and delete files.
pub async fn table_files(
    store: Arc<dyn ObjectStore>,
    input: &IcebergInput,
    all_snapshots: bool,
) -> Result<QueryOutput, QueryError> {
    let table = open_table(store, input).await?;
    let metadata = table.metadata();
    let chosen = match input.snapshot_id {
        Some(id) => metadata.snapshot_by_id(id).cloned(),
        None => metadata.current_snapshot().cloned(),
    };
    let snapshots: Vec<_> = match all_snapshots {
        true => metadata.snapshots().cloned().collect(),
        false => chosen.into_iter().collect(),
    };
    let mut files = std::collections::BTreeSet::from([input.metadata_location.clone()]);
    let mut seen = std::collections::HashSet::new();
    for snapshot in &snapshots {
        files.insert(snapshot.manifest_list().to_string());
        let list = table
            .manifest_list_reader(snapshot)
            .load()
            .await
            .map_err(read_error)?;
        for manifest in list.entries() {
            // An append keeps the manifests before it, so later snapshots list the same ones.
            if !seen.insert(manifest.manifest_path.clone()) {
                continue;
            }
            files.insert(manifest.manifest_path.clone());
            let read = table
                .manifest_reader()
                .read(manifest)
                .await
                .map_err(read_error)?;
            let live = read.entries().iter().filter(|entry| entry.is_alive());
            files.extend(live.map(|entry| entry.file_path().to_string()));
        }
        let statistics = metadata.statistics_for_snapshot(snapshot.snapshot_id());
        files.extend(statistics.map(|file| file.statistics_path.clone()));
        let partitions = metadata.partition_statistics_for_snapshot(snapshot.snapshot_id());
        files.extend(partitions.map(|file| file.statistics_path.clone()));
    }
    Ok(QueryOutput::Files {
        files: files.into_iter().collect(),
    })
}

pub(crate) fn check_job_target(metadata: &TableMetadata) -> Result<(), QueryError> {
    if metadata.format_version() != FormatVersion::V2 {
        return Err(invalid("table jobs commit to format version 2 tables"));
    }
    if !metadata.default_partition_spec().is_unpartitioned() {
        return Err(invalid("table jobs commit to unpartitioned tables"));
    }
    Ok(())
}

/// The table at `input`'s metadata file, reading every file through `store`.
pub(crate) async fn open_table(
    store: Arc<dyn ObjectStore>,
    input: &IcebergInput,
) -> Result<Table, QueryError> {
    let storage = crate::storage::BucketStorage::new(input.bucket.clone(), store);
    let factory = crate::storage::BucketStorageFactory::new(storage);
    let file_io = FileIOBuilder::new(Arc::new(factory)).build();
    let file = file_io
        .new_input(&input.metadata_location)
        .map_err(invalid)?;
    let bytes = file.read().await.map_err(read_error)?;
    let metadata: TableMetadata = serde_json::from_slice(&bytes).map_err(broken)?;
    Table::builder()
        .metadata(metadata)
        .metadata_location(input.metadata_location.clone())
        .identifier(TableIdent::from_strs(["sql", "table"]).map_err(broken)?)
        .file_io(file_io)
        .readonly(true)
        .runtime(Runtime::current())
        .build()
        .map_err(broken)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCATION: &str = "s3://tables/_tables/ns/events/0198a5b2-7c1e-7000-8000-000000000001";

    fn created() -> (String, String) {
        let request = r#"{"name":"events","schema":{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"id","required":true,"type":"long"}]}}"#;
        let uuid = "0198a5b2-7c1e-7000-8000-000000000001";
        match create_table(request, LOCATION, uuid).unwrap() {
            QueryOutput::Metadata { location, json } => (location, json),
            other => panic!("expected metadata, got {other:?}"),
        }
    }

    #[test]
    fn creates_inside_table() {
        let (location, json) = created();
        assert!(location.starts_with(&format!("{LOCATION}/metadata/00000-")));
        let metadata: TableMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(
            metadata.uuid().to_string(),
            "0198a5b2-7c1e-7000-8000-000000000001"
        );
        assert_eq!(metadata.location(), LOCATION);
    }

    #[test]
    fn takes_format_version() {
        let create = |version: &str| {
            let request = serde_json::json!({
                "name": "events",
                "schema": { "type": "struct", "schema-id": 0, "fields": [
                    { "id": 1, "name": "id", "required": true, "type": "long" }
                ]},
                "properties": { "format-version": version, "owner": "lab" }
            });
            let uuid = "0198a5b2-7c1e-7000-8000-000000000001";
            create_table(&request.to_string(), LOCATION, uuid)
        };
        let QueryOutput::Metadata { json, .. } = create("2").unwrap() else {
            panic!("expected table metadata");
        };
        let metadata: TableMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(metadata.format_version(), FormatVersion::V2);
        let stored = HashMap::from([("owner".to_string(), "lab".to_string())]);
        assert_eq!(metadata.properties(), &stored);
        assert!(matches!(
            create("3"),
            Err(QueryError::Refused(reason)) if reason.contains("format version 2")
        ));
    }

    #[tokio::test]
    async fn refuses_partitioned_jobs() {
        use aruna_core::query::{InputTable, JobPlan};
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let request = r#"{"name":"events","schema":{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"id","required":true,"type":"long"}]},
            "partition-spec":{"spec-id":0,"fields":[
            {"source-id":1,"field-id":1000,"name":"id","transform":"identity"}]}}"#;
        let uuid = "0198a5b2-7c1e-7000-8000-000000000001";
        let QueryOutput::Metadata { location, json } =
            create_table(request, LOCATION, uuid).unwrap()
        else {
            panic!("expected table metadata");
        };
        let store = Arc::new(InMemory::new());
        let key = location.strip_prefix("s3://tables/").unwrap();
        store
            .put(&Path::from(key), bytes::Bytes::from(json).into())
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = store;
        let stores = move |_: &str| Ok(store.clone());
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let target = IcebergInput {
            bucket: "tables".to_string(),
            metadata_location: location,
            snapshot_id: None,
        };
        let ingest = JobPlan::Ingest {
            source: InputTable {
                alias: "input".to_string(),
                files: Vec::new(),
                iceberg: None,
            },
            target: target.clone(),
            sort_by: Vec::new(),
            lookup: Vec::new(),
            target_bytes: 1,
        };
        let compact = JobPlan::Compact {
            table: target,
            target_bytes: 1,
        };
        for plan in [ingest, compact] {
            assert!(matches!(
                crate::plan::plan_job(&stores, node, &plan).await,
                Err(QueryError::Refused(reason)) if reason.contains("unpartitioned")
            ));
        }
    }

    #[test]
    fn commits_check_requirements() {
        let (location, json) = created();
        let properties = r#"{"requirements":[{"type":"assert-current-schema-id","current-schema-id":0}],
            "updates":[{"action":"set-properties","updates":{"owner":"lab"}}]}"#;
        let QueryOutput::Metadata {
            location: next,
            json: applied,
        } = commit_table(&json, &location, properties).unwrap()
        else {
            panic!("expected metadata");
        };
        assert!(next.starts_with(&format!("{LOCATION}/metadata/00001-")));
        let metadata: TableMetadata = serde_json::from_str(&applied).unwrap();
        assert_eq!(
            metadata.properties().get("owner").map(String::as_str),
            Some("lab")
        );
        assert_eq!(metadata.metadata_log().len(), 1);

        let stale =
            r#"{"requirements":[{"type":"assert-current-schema-id","current-schema-id":7}]}"#;
        assert!(matches!(
            commit_table(&json, &location, stale),
            Err(QueryError::Conflict(_))
        ));
    }

    #[test]
    fn outages_stay_retryable() {
        // A store outage may clear; a missing file or one that does not parse never does.
        let outage = object_store::Error::Generic {
            store: "bucket",
            source: "connection reset".into(),
        };
        let read = crate::storage::store_error(outage);
        assert!(matches!(read_error(read), QueryError::Unavailable(_)));
        let missing = object_store::Error::NotFound {
            path: "metadata/1.json".into(),
            source: "gone".into(),
        };
        let read = crate::storage::store_error(missing);
        assert!(matches!(read_error(read), QueryError::Failed(_)));
        let denied = object_store::Error::PermissionDenied {
            path: "metadata/1.json".into(),
            source: "a policy denies it".into(),
        };
        let read = crate::storage::store_error(denied);
        assert!(matches!(read_error(read), QueryError::Failed(_)));
        let parse = iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "not avro");
        assert!(matches!(read_error(parse), QueryError::Failed(_)));
    }

    #[test]
    fn outside_paths_refused() {
        let (location, json) = created();
        let moved = r#"{"updates":[{"action":"set-location","location":"s3://other/x"}]}"#;
        assert!(matches!(
            commit_table(&json, &location, moved),
            Err(QueryError::Refused(_))
        ));
        let snapshot = r#"{"updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":1,
            "sequence-number":1,"timestamp-ms":1,"manifest-list":"s3://other/list.avro",
            "summary":{"operation":"append"},"schema-id":0}}]}"#;
        assert!(matches!(
            commit_table(&json, &location, snapshot),
            Err(QueryError::Refused(_))
        ));
    }
}
