//! Tests query jobs over staged inputs: aliases bound to their own inputs, Iceberg snapshots and
//! compaction read through staged copies, ingestion into sorted Bloom-filtered Parquet.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use aruna_core::query::{FileCompression, FileFormat, IcebergInput, QueryError, QueryOutput};
use aruna_query::job::{
    COMMIT_SPEC, CommitSpec, JOB_PROTOCOL, JobSource, JobSpec, JobTable, JobTask, StagedInput,
    run_job,
};
use aruna_query::wire::WireTask;
use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::scan::FileScanTask;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use support::deleted_table;

fn parquet(ids: Vec<i64>) -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
    );
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch.unwrap()).unwrap();
    writer.close().unwrap();
    Bytes::from(buffer)
}

fn input(index: usize, node: u8, version: &str) -> StagedInput {
    StagedInput {
        index,
        source_node_id: iroh::SecretKey::from_bytes(&[node; 32]).public(),
        bucket: "data".to_string(),
        key: "runs/ids.parquet".to_string(),
        version_id: Some(version.to_string()),
    }
}

async fn ids(store: &dyn ObjectStore, path: &str) -> Vec<i64> {
    let bytes = store
        .get(&Path::from(path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    let mut ids = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let column = batch.column_by_name("id").unwrap();
        ids.extend(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter(),
        );
    }
    ids
}

fn files(indexes: Vec<usize>) -> JobSource {
    JobSource::Files {
        indexes,
        format: FileFormat::Parquet,
        compression: FileCompression::None,
    }
}

#[tokio::test]
async fn aliases_read_own() {
    // Two aliases of one bucket and key, captured from different nodes and versions, each read
    // their own staged input, never one shared by the key.
    let inputs = Arc::new(InMemory::new());
    inputs
        .put(&Path::from("query/f0"), parquet(vec![1, 2]).into())
        .await
        .unwrap();
    inputs
        .put(&Path::from("query/f1"), parquet(vec![7, 8, 9]).into())
        .await
        .unwrap();
    let tables = vec![
        JobTable {
            alias: "here".to_string(),
            source: files(vec![0]),
        },
        JobTable {
            alias: "there".to_string(),
            source: files(vec![1]),
        },
    ];
    let sql = "SELECT id FROM here UNION ALL SELECT id * 10 AS id FROM there ORDER BY id";
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1"), input(1, 2, "v2")],
        task: JobTask::Sql {
            sql: sql.to_string(),
            tables,
        },
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    assert_eq!(written[0].records, 5);
    assert_eq!(
        ids(output.as_ref(), &written[0].path).await,
        [1, 2, 70, 80, 90]
    );
}

#[tokio::test]
async fn stale_plans_fail() {
    // An input purged while the job waited fails it, never with part of the rows; a spec of
    // another protocol is refused.
    let tables = vec![JobTable {
        alias: "gone".to_string(),
        source: files(vec![0]),
    }];
    let task = JobTask::Sql {
        sql: "SELECT * FROM gone".to_string(),
        tables,
    };
    let mut spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1")],
        task,
    };
    let empty = Arc::new(InMemory::new());
    let failed = run_job(&spec, empty.clone(), empty.clone()).await;
    assert!(
        matches!(&failed, Err(QueryError::Failed(reason)) if reason.contains("stale query plan"))
    );
    spec.protocol = JOB_PROTOCOL + 1;
    let refused = run_job(&spec, empty.clone(), empty).await;
    assert!(matches!(refused, Err(QueryError::Refused(_))));
}

/// Stages every location in `locations` from `source`, returning the input list and the map.
async fn stage(
    source: &InMemory,
    inputs: &InMemory,
    locations: impl IntoIterator<Item = String>,
) -> (Vec<StagedInput>, HashMap<String, usize>) {
    let mut map: HashMap<String, usize> = HashMap::new();
    let mut staged = Vec::new();
    for location in locations {
        if map.contains_key(&location) {
            continue;
        }
        let key = location.strip_prefix("s3://tables/").unwrap().to_string();
        let bytes = source
            .get(&Path::from(key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let index = map.len();
        inputs
            .put(&Path::from(format!("query/f{index}")), bytes.into())
            .await
            .unwrap();
        let mut entry = input(index, 1, "v1");
        entry.key = key;
        staged.push(entry);
        map.insert(location, index);
    }
    (staged, map)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_jobs_staged() {
    // A snapshot with position and equality deletes reads through its staged files, and its
    // planned scan compacts into one file with the deletes applied.
    let source = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&source).await;
    let table = catalog.table();
    let metadata_location = table.metadata_location().unwrap().to_string();
    let reach = IcebergInput {
        bucket: "tables".to_string(),
        metadata_location: metadata_location.clone(),
        snapshot_id: None,
    };
    let store: Arc<dyn ObjectStore> = source.clone();
    let reached = aruna_query::catalog::table_files(store, &reach, false)
        .await
        .unwrap();
    let QueryOutput::Files { files: reached } = reached else {
        panic!("expected the reached files");
    };
    let inputs = Arc::new(InMemory::new());
    let (staged, map) = stage(&source, &inputs, reached).await;
    let source_table = JobSource::Iceberg {
        metadata_location,
        snapshot_id: None,
        files: map,
    };
    let tables = vec![JobTable {
        alias: "events".to_string(),
        source: source_table,
    }];
    let sql = "SELECT id FROM events ORDER BY id".to_string();
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: staged,
        task: JobTask::Sql { sql, tables },
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    assert_eq!(ids(output.as_ref(), &written[0].path).await, [1, 3, 4, 6]);

    let planned = table.scan().build().unwrap().plan_files().await.unwrap();
    let tasks: Vec<FileScanTask> = planned.try_collect().await.unwrap();
    let wire: Vec<WireTask> = tasks
        .iter()
        .map(|task| WireTask::from_task(task).unwrap())
        .collect();
    let inputs = Arc::new(InMemory::new());
    let (staged, map) = stage(&source, &inputs, wire.iter().flat_map(WireTask::locations)).await;
    let task = JobTask::Compact {
        tasks: wire,
        files: map,
        target_bytes: 256 << 20,
    };
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: staged,
        task,
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    assert_eq!(written.len(), 1);
    let mut compacted = ids(output.as_ref(), &written[0].path).await;
    compacted.sort_unstable();
    assert_eq!(compacted, [1, 3, 4, 6]);
    let commit = output
        .get(&Path::from(COMMIT_SPEC))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let commit: CommitSpec = serde_json::from_slice(&commit).unwrap();
    assert_eq!(commit.files, written);
}

#[tokio::test]
async fn ingest_sorts_lookups() {
    // Ingested rows are sorted by the key and carry Bloom filters on the lookup column, split
    // into files near the target size.
    let inputs = Arc::new(InMemory::new());
    let shuffled: Vec<i64> = (0..20_000).map(|n| (n * 7_919) % 20_000).collect();
    inputs
        .put(&Path::from("query/f0"), parquet(shuffled).into())
        .await
        .unwrap();
    let source = JobTable {
        alias: "incoming".to_string(),
        source: files(vec![0]),
    };
    let task = JobTask::Ingest {
        source,
        sort_by: vec!["id".to_string(), "id".to_string()],
        lookup: vec!["id".to_string()],
        target_bytes: 256 << 20,
        schema: None,
    };
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1")],
        task,
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    let sorted = ids(output.as_ref(), &written[0].path).await;
    assert_eq!(sorted, (0..20_000).collect::<Vec<i64>>());
    let bytes = output
        .get(&Path::from(written[0].path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await;
    let metadata = ParquetRecordBatchReaderBuilder::try_new(bytes.unwrap()).unwrap();
    let column = metadata.metadata().row_group(0).column(0);
    assert!(column.bloom_filter_offset().is_some());
    let commit = output
        .get(&Path::from(COMMIT_SPEC))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let commit: CommitSpec = serde_json::from_slice(&commit).unwrap();
    assert_eq!(commit.lookup, ["id"]);
    assert_eq!(commit.sort_by, ["id"]);
}

#[tokio::test]
async fn ingest_without_sort() {
    let inputs = Arc::new(InMemory::new());
    inputs
        .put(&Path::from("query/f0"), parquet(vec![3, 1, 2]).into())
        .await
        .unwrap();
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1")],
        task: JobTask::Ingest {
            source: JobTable {
                alias: "incoming".to_string(),
                source: files(vec![0]),
            },
            sort_by: Vec::new(),
            lookup: Vec::new(),
            target_bytes: 256 << 20,
            schema: None,
        },
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    assert_eq!(ids(output.as_ref(), &written[0].path).await, [3, 1, 2]);
}

#[tokio::test]
async fn ingest_keeps_text() {
    // Digits ingested into a text column keep their zeros; a number column still gets numbers.
    // The first column has no name, for which an upload would say `col_1`.
    let inputs = Arc::new(InMemory::new());
    inputs
        .put(&Path::from("query/f0"), ",col_1,id\n0,00123,07\n".into())
        .await
        .unwrap();
    let schema = serde_json::json!({ "type": "struct", "schema-id": 0, "fields": [
        { "id": 1, "name": "id", "required": false, "type": "long" },
        { "id": 2, "name": "col_1", "required": false, "type": "string" }
    ]});
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1")],
        task: JobTask::Ingest {
            source: JobTable {
                alias: "incoming".to_string(),
                source: JobSource::Files {
                    indexes: vec![0],
                    format: FileFormat::Csv,
                    compression: FileCompression::None,
                },
            },
            sort_by: Vec::new(),
            lookup: Vec::new(),
            target_bytes: 256 << 20,
            schema: Some(schema.to_string()),
        },
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    let path = written[0].path.as_str();
    assert_eq!(ids(output.as_ref(), path).await, [7]);
    let bytes = output.get(&Path::from(path)).await.unwrap().bytes().await;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.unwrap()).unwrap();
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let barcode = batch.column_by_name("col_1").unwrap();
    let barcode = barcode.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(barcode.value(0), "00123");
}

#[tokio::test]
async fn empty_sql_writes() {
    // A query without a match leaves one readable file with its columns, never no file.
    let inputs = Arc::new(InMemory::new());
    inputs
        .put(&Path::from("query/f0"), parquet(vec![1, 2]).into())
        .await
        .unwrap();
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: vec![input(0, 1, "v1")],
        task: JobTask::Sql {
            sql: "SELECT id FROM t WHERE false".to_string(),
            tables: vec![JobTable {
                alias: "t".to_string(),
                source: files(vec![0]),
            }],
        },
    };
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, inputs, output.clone()).await.unwrap();
    assert_eq!(written.len(), 1);
    assert_eq!(written[0].records, 0);
    let bytes = output
        .get(&Path::from(written[0].path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    assert_eq!(reader.schema().fields().len(), 1);
    assert_eq!(reader.schema().field(0).name(), "id");
}
