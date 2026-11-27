//! Checks the finish commit of table jobs: appended job files become a snapshot, a compaction
//! replaces its inputs, and a base that moved holds only without new deletes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::DataType;
use aruna_core::query::{IcebergInput, QueryError, QueryOutput};
use aruna_query::finish::finish_commit;
use iceberg::io::FileIO;
use iceberg::spec::{DataContentType, DataFile, Operation, TableMetadata};
use iceberg::table::Table;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use support::{
    BUCKET, arrow_field, commit_snapshot, data_file, deleted_table, file_io, manifest, new_table,
    scan_ids, table_at, write_file,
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

fn sized(files: &[&DataFile]) -> Vec<(String, u64)> {
    let sized = files
        .iter()
        .map(|f| (f.file_path().to_string(), f.file_size_in_bytes()));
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
