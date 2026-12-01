//! Checks the finish commit of table jobs: appended job files become a snapshot, a compaction
//! replaces its inputs, and a base that moved holds only without new deletes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::DataType;
use aruna_core::query::{
    CommitFile, FileFormat, IcebergInput, InputFile, InputTable, JobPlan, QueryError, QueryOutput,
};
use aruna_query::finish::finish_commit;
use aruna_query::job::{JobSpec, run_job};
use aruna_query::plan::plan_job;
use iceberg::io::FileIO;
use iceberg::spec::{DataContentType, DataFile, Operation, TableMetadata};
use iceberg::table::Table;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use support::{
    BUCKET, LOCATION, arrow_field, commit_snapshot, data_file, deleted_table, file_io, manifest,
    new_table, scan_ids, table_at, write_file,
};

fn input(table: &Table) -> IcebergInput {
    IcebergInput {
        bucket: BUCKET.to_string(),
        metadata_location: table.metadata_location().unwrap().to_string(),
        snapshot_id: None,
    }
}

/// The finish commit of `files` into `table`, replacing `replaced` from `base` when given.
async fn commit(
    store: &Arc<InMemory>,
    table: &Table,
    files: &[&DataFile],
    (base, replaced): (Option<i64>, &[String]),
) -> Result<QueryOutput, QueryError> {
    let shared: Arc<dyn ObjectStore> = store.clone();
    finish_commit(shared, &input(table), &sized(files), (base, replaced)).await
}

fn sized(files: &[&DataFile]) -> Vec<CommitFile> {
    let sized = files.iter().map(|file| CommitFile {
        location: file.file_path().to_string(),
        bytes: file.file_size_in_bytes(),
    });
    sized.collect()
}

/// Stores what the commit built, as the node does create-only, and opens the next table.
async fn stored(io: &FileIO, output: Result<QueryOutput, QueryError>) -> Table {
    let Ok(QueryOutput::Committed {
        location,
        json,
        manifests,
        ..
    }) = output
    else {
        panic!("expected a commit, got {output:?}");
    };
    for manifest in manifests {
        let file = io.new_output(&manifest.location).unwrap();
        file.write(manifest.bytes.into()).await.unwrap();
    }
    let metadata: TableMetadata = serde_json::from_str(&json).unwrap();
    io.new_output(&location)
        .unwrap()
        .write(json.into_bytes().into())
        .await
        .unwrap();
    table_at(io, metadata, location)
}

fn operation(table: &Table) -> Operation {
    let snapshot = table.metadata().current_snapshot().unwrap();
    snapshot.summary().operation.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_job_files() {
    // Two job files in the table become one append snapshot with footer metrics.
    let store = Arc::new(InMemory::new());
    let io = file_io(&store);
    let table = new_table(&io).await;
    let first = data_file(&io, "part-0", vec![3, 1]).await;
    let second = data_file(&io, "part-1", vec![7]).await;
    let output = commit(&store, &table, &[&first, &second], (None, &[])).await;
    let table = stored(&io, output).await;
    assert_eq!(scan_ids(&table).await, vec![1, 3, 7]);
    assert_eq!(operation(&table), Operation::Append);
    assert_eq!(table.metadata().metadata_log().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_replaces_inputs() {
    // A compacted file replaces both data files; the old deletes no longer apply to it.
    let store = Arc::new(InMemory::new());
    let io = file_io(&store);
    let (catalog, files) = deleted_table(&store).await;
    let table = catalog.table();
    let base = table.metadata().current_snapshot_id();
    let compacted = data_file(&io, "compacted", vec![1, 3, 4, 6]).await;
    let replaced = [
        files[0].file_path().to_string(),
        files[1].file_path().to_string(),
    ];
    let output = commit(&store, &table, &[&compacted], (base, &replaced)).await;
    let table = stored(&io, output).await;
    assert_eq!(scan_ids(&table).await, vec![1, 3, 4, 6]);
    assert_eq!(operation(&table), Operation::Replace);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moved_base_checked() {
    // An append after the base keeps the compaction; a delete file added after it refuses it.
    let store = Arc::new(InMemory::new());
    let io = file_io(&store);
    let table = new_table(&io).await;
    let first = data_file(&io, "first", vec![1, 2]).await;
    let output = commit(&store, &table, &[&first], (None, &[])).await;
    let table = stored(&io, output).await;
    let base = table.metadata().current_snapshot_id();
    let replaced = [first.file_path().to_string()];
    let later = data_file(&io, "later", vec![9]).await;
    let output = commit(&store, &table, &[&later], (None, &[])).await;
    let appended = stored(&io, output).await;
    let compacted = data_file(&io, "compacted", vec![1, 2]).await;
    let output = commit(&store, &appended, &[&compacted], (base, &replaced)).await;
    let kept = stored(&io, output).await;
    assert_eq!(scan_ids(&kept).await, vec![1, 2, 9]);

    let equality = vec![(
        arrow_field("id", DataType::Int64, 1),
        Arc::new(Int64Array::from(vec![2])) as ArrayRef,
    )];
    let delete = write_file(&io, "delete", equality, DataContentType::EqualityDeletes).await;
    let parent = appended.metadata().current_snapshot().unwrap();
    let parent = appended.manifest_list_reader(parent).load().await.unwrap();
    let mut manifests = parent.entries().to_vec();
    manifests.push(manifest(&appended, 3003, true, vec![delete], Vec::new()).await);
    let deleted = commit_snapshot(&appended, 3003, Operation::Overwrite, manifests).await;
    let deleted = deleted.unwrap();
    let refused = commit(&store, &deleted, &[&compacted], (base, &replaced)).await;
    assert!(
        matches!(refused, Err(QueryError::Conflict(_))),
        "{refused:?}"
    );
}

/// Plans `plan`, stages its inputs, runs the job and finishes its files into the table.
async fn round_trip(stores: [(&str, Arc<InMemory>); 2], table: &Table, plan: JobPlan) -> Table {
    let find = |bucket: &str| {
        stores
            .iter()
            .find(|(name, _)| *name == bucket)
            .unwrap()
            .1
            .clone()
    };
    let open = |bucket: &str| -> Result<Arc<dyn ObjectStore>, QueryError> { Ok(find(bucket)) };
    let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let planned = plan_job(&open, node, &plan).await.unwrap();
    let QueryOutput::Planned {
        spec,
        inputs,
        base_snapshot_id,
        replaced,
    } = planned
    else {
        panic!("expected a plan");
    };
    let staged = Arc::new(InMemory::new());
    for input in inputs {
        let bytes = find(&input.bucket)
            .get(&Path::from(input.key))
            .await
            .unwrap();
        let path = Path::from(format!("query/f{}", input.index));
        staged
            .put(&path, bytes.bytes().await.unwrap().into())
            .await
            .unwrap();
    }
    let spec: JobSpec = serde_json::from_str(&spec).unwrap();
    let output = Arc::new(InMemory::new());
    let written = run_job(&spec, staged, output.clone()).await.unwrap();
    let table_store = find(BUCKET);
    let mut files = Vec::new();
    for file in written {
        let bytes = output.get(&Path::from(file.path.as_str())).await.unwrap();
        // Each run's files take their own names, as attempt-scoped names do on a node.
        let location = format!("{LOCATION}/data/{}-{}", uuid::Uuid::new_v4(), file.path);
        let key = location.strip_prefix(&format!("s3://{BUCKET}/")).unwrap();
        table_store
            .put(&Path::from(key), bytes.bytes().await.unwrap().into())
            .await
            .unwrap();
        files.push(CommitFile {
            location,
            bytes: file.bytes,
        });
    }
    let shared: Arc<dyn ObjectStore> = table_store.clone();
    let base = (base_snapshot_id, replaced.as_slice());
    let output = finish_commit(shared, &input(table), &files, base).await;
    stored(&file_io(&table_store), output).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planned_jobs_finish() {
    // A compaction planned from the scan keeps the visible rows; an ingest of a file without
    // field ids is written in the table's schema and appended.
    let store = Arc::new(InMemory::new());
    let raw = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&store).await;
    let table = catalog.table();
    let plan = JobPlan::Compact {
        table: input(&table),
        target_bytes: 1 << 20,
    };
    let stores = [(BUCKET, store.clone()), ("raw", raw.clone())];
    let compacted = round_trip(stores.clone(), &table, plan).await;
    assert_eq!(scan_ids(&compacted).await, vec![1, 3, 4, 6]);
    assert_eq!(operation(&compacted), Operation::Replace);

    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("name", DataType::Utf8, true),
        arrow_schema::Field::new("id", DataType::Int32, false),
    ]));
    let names: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["x", "y"]));
    let ids: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![9, 8]));
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![names, ids]).unwrap();
    let mut buffer = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    raw.put(&Path::from("in/rows.parquet"), buffer.into())
        .await
        .unwrap();
    let source = InputTable {
        alias: "incoming".to_string(),
        files: vec![InputFile {
            bucket: "raw".to_string(),
            key: "in/rows.parquet".to_string(),
            version_id: None,
            format: FileFormat::Parquet,
            compression: aruna_core::query::FileCompression::None,
        }],
        iceberg: None,
    };
    let plan = JobPlan::Ingest {
        source,
        target: input(&compacted),
        sort_by: vec!["id".to_string()],
        lookup: vec!["id".to_string()],
        target_bytes: 1 << 20,
    };
    let ingested = round_trip(stores, &compacted, plan).await;
    assert_eq!(scan_ids(&ingested).await, vec![1, 3, 4, 6, 8, 9]);
    assert_eq!(operation(&ingested), Operation::Append);
}

/// A workbook whose second sheet holds `id` and `name` rows; its first sheet is empty.
fn workbook(rows: &[(i64, &str)]) -> Vec<u8> {
    let mut workbook = rust_xlsxwriter::Workbook::new();
    workbook.add_worksheet();
    let sheet = workbook.add_worksheet();
    sheet.write_string(0, 0, "id").unwrap();
    sheet.write_string(0, 1, "name").unwrap();
    for (offset, (id, name)) in rows.iter().enumerate() {
        let row = offset as u32 + 1;
        sheet.write_number(row, 0, *id as f64).unwrap();
        sheet.write_string(row, 1, *name).unwrap();
    }
    workbook.save_to_buffer().unwrap()
}

fn arrow_file(id: i64, name: &str) -> Vec<u8> {
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", DataType::Int64, false),
        arrow_schema::Field::new("name", DataType::Utf8, true),
    ]));
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![id]));
    let names: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![name]));
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![ids, names]).unwrap();
    let mut buffer = Vec::new();
    let mut writer =
        datafusion::arrow::ipc::writer::FileWriter::try_new(&mut buffer, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    buffer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingests_every_format() {
    // Text, compressed text, Arrow IPC and XLSX sources are planned with their format and
    // compression, cast into the table's schema and appended.
    let store = Arc::new(InMemory::new());
    let raw = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&store).await;
    let mut table = catalog.table().clone();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut gzip, b"id,name\n12,c\n").unwrap();
    let sources: [(&str, Vec<u8>, i64); 6] = [
        ("in/a.csv", b"id,name\n10,a\n".to_vec(), 10),
        ("in/b.tsv", b"name\tid\nb\t11\n".to_vec(), 11),
        ("in/c.csv.gz", gzip.finish().unwrap(), 12),
        (
            "in/d.jsonl",
            b"{\"id\": 13, \"name\": \"d\"}\n".to_vec(),
            13,
        ),
        ("in/e.arrow", arrow_file(14, "e"), 14),
        ("in/f.xlsx", workbook(&[(15, "f")]), 15),
    ];
    let mut expected = scan_ids(&table).await;
    for (key, bytes, id) in sources {
        raw.put(&Path::from(key), bytes.into()).await.unwrap();
        let (format, compression) = FileFormat::of_key(key).unwrap();
        let source = InputTable {
            alias: "incoming".to_string(),
            files: vec![InputFile {
                bucket: "raw".to_string(),
                key: key.to_string(),
                version_id: None,
                format,
                compression,
            }],
            iceberg: None,
        };
        let plan = JobPlan::Ingest {
            source,
            target: input(&table),
            sort_by: vec!["id".to_string()],
            lookup: Vec::new(),
            target_bytes: 1 << 20,
        };
        let stores = [(BUCKET, store.clone()), ("raw", raw.clone())];
        table = round_trip(stores, &table, plan).await;
        expected.push(id);
        let mut found = scan_ids(&table).await;
        found.sort_unstable();
        assert_eq!(found, expected, "{key}");
    }
}
