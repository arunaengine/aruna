//! Builds Iceberg 0.11 tables over the object_store adapter for the capability tests: a catalog
//! that applies commits as requirements and updates, hand-built snapshots and delete files.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// Every test crate compiles this module and uses only part of it.
#![allow(dead_code)]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use aruna_query::storage::{BucketStorage, BucketStorageFactory};
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, ManifestFile,
    ManifestListWriter, ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema,
    Snapshot, SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
    UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{
    Catalog, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result, Runtime,
    TableCommit, TableCreation, TableIdent, TableRequirement, TableUpdate,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;

pub const BUCKET: &str = "tables";
pub const LOCATION: &str = "s3://tables/_tables/ns/events/0198a5b2-7c1e-7000-8000-000000000001";
pub const FIELD_ID: &str = "PARQUET:field_id";

pub fn file_io(store: &Arc<InMemory>) -> FileIO {
    let store: Arc<dyn ObjectStore> = store.clone();
    let storage = BucketStorage::new(BUCKET, store);
    FileIOBuilder::new(Arc::new(BucketStorageFactory::new(storage))).build()
}

pub fn schema() -> Schema {
    let fields = vec![
        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

pub fn ident() -> TableIdent {
    TableIdent::from_strs(["ns", "events"]).unwrap()
}

pub fn table_at(
    file_io: &FileIO,
    metadata: iceberg::spec::TableMetadata,
    location: String,
) -> Table {
    let table = Table::builder()
        .metadata(metadata)
        .metadata_location(location);
    let table = table.identifier(ident()).file_io(file_io.clone());
    table.runtime(Runtime::current()).build().unwrap()
}

/// Writes the first metadata file create-only and loads the table from it.
pub async fn new_table(file_io: &FileIO) -> Table {
    let spec = UnboundPartitionSpec::builder().build();
    let metadata = TableMetadataBuilder::new(
        schema(),
        spec,
        SortOrder::unsorted_order(),
        LOCATION.to_string(),
        FormatVersion::V2,
        HashMap::new(),
    );
    let metadata = metadata.unwrap().build().unwrap().metadata;
    let location = format!(
        "{LOCATION}/metadata/00000-{}.metadata.json",
        uuid::Uuid::new_v4()
    );
    let bytes = serde_json::to_vec(&metadata).unwrap();
    file_io
        .new_output(&location)
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    table_at(file_io, metadata, location)
}

/// Applies a commit the way the table bucket catalog does: every requirement is checked against
/// the current metadata, the updates build the next metadata file, written create-only.
pub async fn apply_commit(
    table: &Table,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
) -> Result<Table> {
    for requirement in requirements {
        requirement.check(Some(table.metadata()))?;
    }
    let current = table.metadata_location_result()?;
    let mut builder = (table.metadata().clone()).into_builder(Some(current.to_string()));
    for update in updates {
        builder = update.apply(builder)?;
    }
    let metadata = builder.build()?.metadata;
    let next = MetadataLocation::from_str(current)?
        .with_next_version()
        .to_string();
    let bytes = serde_json::to_vec(&metadata)?;
    table
        .file_io()
        .new_output(&next)?
        .write(bytes.into())
        .await?;
    Ok(table_at(table.file_io(), metadata, next))
}

/// Takes transaction commits as a table bucket's REST catalog receives them: as JSON
/// requirements and updates, applied by [`apply_commit`].
#[derive(Debug)]
pub struct CommitCatalog {
    pub table: Mutex<Table>,
    pub received: Mutex<Vec<serde_json::Value>>,
}

impl CommitCatalog {
    fn new(table: Table) -> Self {
        Self {
            table: Mutex::new(table),
            received: Mutex::new(Vec::new()),
        }
    }

    pub fn table(&self) -> Table {
        self.table.lock().unwrap().clone()
    }
}

pub fn unsupported<T>() -> Result<T> {
    Err(Error::new(
        ErrorKind::FeatureUnsupported,
        "Not part of this check",
    ))
}

#[async_trait]
impl Catalog for CommitCatalog {
    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        unsupported()
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        unsupported()
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        unsupported()
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        unsupported()
    }
    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        unsupported()
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        unsupported()
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        unsupported()
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        unsupported()
    }
    async fn load_table(&self, _: &TableIdent) -> Result<Table> {
        Ok(self.table())
    }
    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        unsupported()
    }
    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        unsupported()
    }
    async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
        unsupported()
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        unsupported()
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        unsupported()
    }

    async fn update_table(&self, mut commit: TableCommit) -> Result<Table> {
        let wire = serde_json::json!({
            "requirements": commit.take_requirements(),
            "updates": commit.take_updates(),
        });
        let requirements: Vec<TableRequirement> =
            serde_json::from_value(wire["requirements"].clone())?;
        let updates = serde_json::from_value(wire["updates"].clone())?;
        self.received.lock().unwrap().push(wire);
        let next = apply_commit(&self.table(), &requirements, updates).await?;
        *self.table.lock().unwrap() = next.clone();
        Ok(next)
    }
}

pub fn arrow_field(name: &str, data_type: DataType, field_id: i32) -> Field {
    let metadata = HashMap::from([(FIELD_ID.to_string(), field_id.to_string())]);
    Field::new(name, data_type, false).with_metadata(metadata)
}

/// Writes one Parquet file create-only and describes it as a table file of `content`.
pub async fn write_file(
    file_io: &FileIO,
    name: &str,
    columns: Vec<(Field, ArrayRef)>,
    content: DataContentType,
) -> DataFile {
    write_with(file_io, (name, None), columns, content).await
}

/// Writes a data or delete file with the given Parquet writer properties.
pub async fn write_with(
    file_io: &FileIO,
    (name, properties): (&str, Option<parquet::file::properties::WriterProperties>),
    columns: Vec<(Field, ArrayRef)>,
    content: DataContentType,
) -> DataFile {
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).unwrap();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), properties).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let path = format!("{LOCATION}/data/{name}.parquet");
    let size = buffer.len() as u64;
    let output = file_io.new_output(&path).unwrap();
    output.write(Bytes::from(buffer)).await.unwrap();
    let mut builder = DataFileBuilder::default();
    builder
        .content(content)
        .file_path(path)
        .file_format(DataFileFormat::Parquet);
    builder
        .record_count(batch.num_rows() as u64)
        .file_size_in_bytes(size);
    if content == DataContentType::EqualityDeletes {
        builder.equality_ids(Some(vec![1]));
    }
    builder.build().unwrap()
}

pub async fn data_file(file_io: &FileIO, name: &str, ids: Vec<i64>) -> DataFile {
    let names: StringArray = ids.iter().map(|id| Some(format!("row {id}"))).collect();
    let columns = vec![
        (
            arrow_field("id", DataType::Int64, 1),
            Arc::new(Int64Array::from(ids)) as ArrayRef,
        ),
        (
            arrow_field("name", DataType::Utf8, 2),
            Arc::new(names) as ArrayRef,
        ),
    ];
    write_file(file_io, name, columns, DataContentType::Data).await
}

/// The manifest of one snapshot: `added` files, plus `removed` files of earlier snapshots.
pub async fn manifest(
    table: &Table,
    snapshot_id: i64,
    deletes: bool,
    added: Vec<DataFile>,
    removed: Vec<(DataFile, i64)>,
) -> ManifestFile {
    let metadata = table.metadata();
    let path = format!("{LOCATION}/metadata/{}-m0.avro", uuid::Uuid::new_v4());
    let output = table.file_io().new_output(path).unwrap();
    let schema = metadata.current_schema().clone();
    let spec = metadata.default_partition_spec().as_ref().clone();
    let builder = ManifestWriterBuilder::new(output, Some(snapshot_id), schema, spec);
    let mut writer = match deletes {
        true => builder.build_v2_deletes(),
        false => builder.build_v2_data(),
    };
    let sequence = metadata.next_sequence_number();
    for file in added {
        writer.add_file(file, sequence).unwrap();
    }
    for (file, file_sequence) in removed {
        writer
            .add_delete_file(file, file_sequence, Some(file_sequence))
            .unwrap();
    }
    writer.write_manifest_file().await.unwrap()
}

/// Commits a snapshot built by hand, the way a node finishes a compaction or ingest job: the
/// manifests, the manifest list, then a requirement on the parent and the snapshot updates.
pub async fn commit_snapshot(
    table: &Table,
    snapshot_id: i64,
    operation: Operation,
    manifests: Vec<ManifestFile>,
) -> Result<Table> {
    let metadata = table.metadata();
    let parent = metadata.current_snapshot_id();
    let sequence = metadata.next_sequence_number();
    let path = format!(
        "{LOCATION}/metadata/snap-{snapshot_id}-{}.avro",
        uuid::Uuid::new_v4()
    );
    let writer = table.file_io().new_output(&path)?.writer().await?;
    let mut list = ManifestListWriter::v2(writer, snapshot_id, parent, sequence);
    list.add_manifests(manifests.into_iter())?;
    list.close().await?;
    let summary = Summary {
        operation,
        additional_properties: HashMap::new(),
    };
    let snapshot = Snapshot::builder().with_snapshot_id(snapshot_id);
    let snapshot = snapshot
        .with_parent_snapshot_id(parent)
        .with_sequence_number(sequence);
    let timestamp_ms = metadata.last_updated_ms() + 1;
    let snapshot = snapshot
        .with_timestamp_ms(timestamp_ms)
        .with_manifest_list(path);
    let snapshot = snapshot.with_summary(summary).with_schema_id(0).build();
    let reference =
        SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None));
    let main = "main".to_string();
    let requirements = [TableRequirement::RefSnapshotIdMatch {
        r#ref: main.clone(),
        snapshot_id: parent,
    }];
    let updates = vec![
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name: main,
            reference,
        },
    ];
    apply_commit(table, &requirements, updates).await
}

/// The file access of a table whose files live in `store`.
pub fn store_io(store: Arc<dyn ObjectStore>) -> FileIO {
    let storage = BucketStorage::new(BUCKET, store);
    FileIOBuilder::new(Arc::new(BucketStorageFactory::new(storage))).build()
}

/// A table of one appended data file of `ids` named after them, written with `properties`.
pub async fn lookup_table(
    file_io: &FileIO,
    ids: Vec<i64>,
    properties: Option<parquet::file::properties::WriterProperties>,
) -> Table {
    let catalog = CommitCatalog::new(new_table(file_io).await);
    let names: StringArray = ids.iter().map(|id| Some(format!("row {id}"))).collect();
    let columns = vec![
        (
            arrow_field("id", DataType::Int64, 1),
            Arc::new(Int64Array::from(ids)) as ArrayRef,
        ),
        (
            arrow_field("name", DataType::Utf8, 2),
            Arc::new(names) as ArrayRef,
        ),
    ];
    let file = write_with(
        file_io,
        ("lookup", properties),
        columns,
        DataContentType::Data,
    );
    let file = file.await;
    let tx = Transaction::new(&catalog.table());
    let tx = (tx.fast_append().add_data_files([file])).apply(tx);
    tx.unwrap().commit(&catalog).await.unwrap();
    catalog.table()
}

/// A table with two appended data files, one position delete and one equality delete:
/// rows 1 to 6, without row 2 (by position) and row 5 (by value).
pub async fn deleted_table(store: &Arc<InMemory>) -> (CommitCatalog, Vec<DataFile>) {
    let file_io = file_io(store);
    let catalog = CommitCatalog::new(new_table(&file_io).await);
    let first = data_file(&file_io, "first", vec![1, 2, 3]).await;
    let second = data_file(&file_io, "second", vec![4, 5, 6]).await;
    let tx = Transaction::new(&catalog.table());
    let tx = (tx
        .fast_append()
        .add_data_files([first.clone(), second.clone()]))
    .apply(tx);
    tx.unwrap().commit(&catalog).await.unwrap();

    let position = vec![
        (
            arrow_field("file_path", DataType::Utf8, 2147483546),
            Arc::new(StringArray::from(vec![first.file_path()])) as ArrayRef,
        ),
        (
            arrow_field("pos", DataType::Int64, 2147483545),
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
        ),
    ];
    let position = write_file(
        &file_io,
        "position",
        position,
        DataContentType::PositionDeletes,
    );
    let equality = vec![(
        arrow_field("id", DataType::Int64, 1),
        Arc::new(Int64Array::from(vec![5])) as ArrayRef,
    )];
    let equality = write_file(
        &file_io,
        "equality",
        equality,
        DataContentType::EqualityDeletes,
    );
    let deletes = vec![position.await, equality.await];
    let table = catalog.table();
    // A row delta keeps the parent's manifests and adds one for its delete files.
    let parent = table.metadata().current_snapshot().unwrap();
    let parent = table.manifest_list_reader(parent).load().await.unwrap();
    let mut manifests = parent.entries().to_vec();
    manifests.push(manifest(&table, 2002, true, deletes.clone(), Vec::new()).await);
    let table = commit_snapshot(&table, 2002, Operation::Overwrite, manifests).await;
    *catalog.table.lock().unwrap() = table.unwrap();
    let files = vec![first, second];
    (catalog, files.into_iter().chain(deletes).collect())
}

pub async fn ids(batches: impl futures::Stream<Item = Result<RecordBatch>>) -> Vec<i64> {
    let batches: Vec<RecordBatch> = batches.try_collect().await.unwrap();
    let mut ids: Vec<i64> = (batches.iter())
        .flat_map(|batch| {
            let column = batch.column_by_name("id").unwrap();
            let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
            column.values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

pub async fn scan_ids(table: &Table) -> Vec<i64> {
    ids(table.scan().build().unwrap().to_arrow().await.unwrap()).await
}
