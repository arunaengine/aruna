//! Checks Iceberg 0.11 scans with position and equality deletes, the same rows through
//! DataFusion, and planned scan tasks carried as bytes to a reader with its own client.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataContentType, Literal, NameMapping, PartitionSpec, Struct, StructType, Type,
};
use iceberg::{Error, ErrorKind, Runtime};
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::memory::InMemory;
use support::{deleted_table, file_io, ids, scan_ids};

/// A scan task on the wire: the fields Iceberg 0.11 does not serialize are carried in their own
/// JSON forms, the partition values as a literal of the spec's partition type.
#[derive(serde::Serialize, serde::Deserialize)]
struct WireTask {
    task: FileScanTask,
    partition: Option<serde_json::Value>,
    partition_spec: Option<PartitionSpec>,
    name_mapping: Option<NameMapping>,
    unified_partition_type: Option<StructType>,
}

fn partition_type(task: &FileScanTask, spec: &PartitionSpec) -> Type {
    Type::Struct(spec.partition_type(task.schema()).unwrap())
}

/// `task` with its four unserialized fields replaced.
fn with_fields(
    task: &FileScanTask,
    partition: Option<Struct>,
    spec: Option<Arc<PartitionSpec>>,
    mapping: Option<Arc<NameMapping>>,
    unified: Option<Arc<StructType>>,
) -> FileScanTask {
    let builder = FileScanTask::builder().with_file_size_in_bytes(task.file_size_in_bytes());
    let builder = builder.with_start(task.start()).with_length(task.length());
    let builder = builder.with_record_count(task.record_count());
    let builder = builder.with_first_row_id(task.first_row_id());
    let builder = builder.with_data_sequence_number(task.data_sequence_number());
    let builder = builder.with_data_file_path(task.data_file_path().to_string());
    let builder = builder.with_data_file_format(task.data_file_format());
    let builder = builder.with_schema(task.schema_ref());
    let builder = builder.with_project_field_ids(task.project_field_ids().to_vec());
    let builder = builder.with_predicate(task.predicate().cloned());
    let builder = builder.with_deletes(task.deletes().to_vec());
    let builder = builder.with_partition(partition).with_partition_spec(spec);
    let builder = builder
        .with_name_mapping(mapping)
        .with_unified_partition_type(unified);
    let builder = builder.with_case_sensitive(task.case_sensitive());
    let builder = builder.with_key_metadata(task.key_metadata().map(Box::from));
    builder.build().unwrap()
}

impl WireTask {
    fn from_task(task: &FileScanTask) -> Self {
        let spec = task.partition_spec();
        let partition = task.partition().zip(spec).map(|(values, spec)| {
            let literal = Literal::Struct(values.clone());
            literal.try_into_json(&partition_type(task, spec)).unwrap()
        });
        Self {
            task: with_fields(task, None, None, None, None),
            partition,
            partition_spec: spec.map(|spec| spec.as_ref().clone()),
            name_mapping: task.name_mapping().map(|mapping| mapping.as_ref().clone()),
            unified_partition_type: task.unified_partition_type().map(|ty| ty.as_ref().clone()),
        }
    }

    fn into_task(self) -> FileScanTask {
        let spec = self.partition_spec.map(Arc::new);
        let partition = self.partition.zip(spec.as_ref()).map(|(json, spec)| {
            let literal = Literal::try_from_json(json, &partition_type(&self.task, spec));
            match literal.unwrap() {
                Some(Literal::Struct(values)) => values,
                other => panic!("expected partition values, got {other:?}"),
            }
        });
        let mapping = self.name_mapping.map(Arc::new);
        let unified = self.unified_partition_type.map(Arc::new);
        with_fields(&self.task, partition, spec, mapping, unified)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scans_apply_deletes() {
    let store = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&store).await;
    let table = catalog.table();

    let scan = table.scan().build().unwrap();
    let tasks: Vec<FileScanTask> = scan
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let kinds: Vec<DataContentType> = (tasks.iter())
        .flat_map(|task| task.deletes().iter().map(|delete| delete.file_type))
        .collect();
    assert!(kinds.contains(&DataContentType::PositionDeletes));
    assert!(kinds.contains(&DataContentType::EqualityDeletes));
    assert_eq!(scan_ids(&table).await, [1, 3, 4, 6]);

    // Planned tasks cross a process boundary as bytes; the reader there binds its own client.
    // Iceberg 0.11 refuses to serialize four task fields, so they travel beside the task.
    assert!(serde_json::to_vec(&tasks).is_err());
    let wire: Vec<WireTask> = tasks.iter().map(WireTask::from_task).collect();
    let planned = serde_json::to_vec(&wire).unwrap();
    let remote = store.clone();
    let executed = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let wire: Vec<WireTask> = serde_json::from_slice(&planned).unwrap();
            let tasks: Vec<FileScanTask> = wire.into_iter().map(WireTask::into_task).collect();
            let reader = ArrowReaderBuilder::new(file_io(&remote), Runtime::current()).build();
            let tasks = Box::pin(stream::iter(tasks.into_iter().map(Ok)));
            ids(reader.read(tasks).unwrap().stream()).await
        })
    });
    assert_eq!(executed.join().unwrap(), [1, 3, 4, 6]);

    let context = SessionContext::new();
    let provider = IcebergStaticTableProvider::try_new_from_table(table)
        .await
        .unwrap();
    context
        .register_table("events", Arc::new(provider))
        .unwrap();
    let frame = context
        .sql("SELECT id FROM events WHERE id > 1")
        .await
        .unwrap();
    let batches = frame.execute_stream().await.unwrap();
    let batches = batches
        .map(|batch| batch.map_err(|error| Error::new(ErrorKind::Unexpected, error.to_string())));
    assert_eq!(ids(batches).await, [3, 4, 6]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_reads_snapshots() {
    // SQL over a table opened at its metadata file applies its deletes, and an earlier snapshot
    // still reads the rows it had.
    let store = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&store).await;
    let table = catalog.table();
    let current = table.metadata().current_snapshot().unwrap();
    let appended = current.parent_snapshot_id();
    assert!(appended.is_some());
    let rows = |snapshot_id| {
        let input = aruna_core::query::IcebergInput {
            bucket: support::BUCKET.to_string(),
            metadata_location: table.metadata_location().unwrap().to_string(),
            snapshot_id,
        };
        let store: Arc<dyn object_store::ObjectStore> = store.clone();
        async move {
            let provider = aruna_query::catalog::provider(store, &input).await.unwrap();
            let context = SessionContext::new();
            context.register_table("events", provider).unwrap();
            let frame = context.sql("SELECT id FROM events").await.unwrap();
            ids(stream::iter(
                frame.collect().await.unwrap().into_iter().map(Ok),
            ))
            .await
        }
    };
    assert_eq!(rows(None).await, vec![1, 3, 4, 6]);
    assert_eq!(rows(appended).await, vec![1, 2, 3, 4, 5, 6]);
}
