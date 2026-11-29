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
use std::collections::HashMap;

use aruna_query::mapped::{MappedStorage, MappedStorageFactory};
use aruna_query::wire::WireTask;
use iceberg::io::{FileIOBuilder, Storage};
use iceberg::spec::DataContentType;
use iceberg::{Error, ErrorKind, Runtime};
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use support::{deleted_table, file_io, ids, scan_ids};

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
    let wire: Vec<WireTask> = tasks
        .iter()
        .map(|task| WireTask::from_task(task).unwrap())
        .collect();
    let planned = serde_json::to_vec(&wire).unwrap();
    let remote = store.clone();
    let executed = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let wire: Vec<WireTask> = serde_json::from_slice(&planned).unwrap();
            let tasks = wire.into_iter().map(|task| task.into_task().unwrap());
            let tasks: Vec<FileScanTask> = tasks.collect();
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

/// Copies every location the tasks read to its own opaque path in `staged`, as a job stages its
/// inputs, and returns the map from each original location to its staged path.
async fn stage(
    source: &InMemory,
    staged: &dyn ObjectStore,
    tasks: &[WireTask],
) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for location in tasks.iter().flat_map(WireTask::locations) {
        if map.contains_key(&location) {
            continue;
        }
        let key = location
            .strip_prefix(&format!("s3://{}/", support::BUCKET))
            .unwrap();
        let bytes = source
            .get(&Path::from(key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let path = format!("query/f{}", map.len());
        staged
            .put(&Path::from(path.as_str()), bytes.into())
            .await
            .unwrap();
        map.insert(location, path);
    }
    map
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_scans_match() {
    // A planned scan with position and equality deletes reads the same rows from inputs staged
    // in an object store and on a file system, its tasks still naming the original locations.
    let source = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&source).await;
    let tasks: Vec<FileScanTask> = (catalog.table().scan().build().unwrap().plan_files())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let wire: Vec<WireTask> = tasks
        .iter()
        .map(|task| WireTask::from_task(task).unwrap())
        .collect();
    let folder = tempfile::tempdir().unwrap();
    let local: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(folder.path()).unwrap());
    let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for staged in [memory, local] {
        let map = stage(&source, staged.as_ref(), &wire).await;
        let storage = MappedStorage::new(map, staged);
        let io = FileIOBuilder::new(Arc::new(MappedStorageFactory::new(storage))).build();
        let tasks: Vec<FileScanTask> = wire
            .iter()
            .map(|task| task.clone().into_task().unwrap())
            .collect();
        let reader = ArrowReaderBuilder::new(io, Runtime::current()).build();
        let tasks = Box::pin(stream::iter(tasks.into_iter().map(Ok)));
        assert_eq!(
            ids(reader.read(tasks).unwrap().stream()).await,
            [1, 3, 4, 6]
        );
    }
}

#[tokio::test]
async fn nested_keys_staged() {
    // Keys `a` and `a/b` cannot both be files of one folder; staged under opaque names on a file
    // system they never collide, and an unmapped location is refused.
    let folder = tempfile::tempdir().unwrap();
    let local: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(folder.path()).unwrap());
    let originals = ["s3://tables/x/a", "s3://tables/x/a/b"];
    let mut map = HashMap::new();
    for (index, original) in originals.iter().enumerate() {
        let path = format!("query/f{index}");
        local
            .put(
                &Path::from(path.as_str()),
                original.as_bytes().to_vec().into(),
            )
            .await
            .unwrap();
        map.insert(original.to_string(), path);
    }
    let storage = MappedStorage::new(map, local);
    for original in originals {
        assert_eq!(storage.read(original).await.unwrap(), original.as_bytes());
    }
    assert!(storage.read("s3://tables/x/c").await.is_err());
    assert!(storage.write("s3://tables/x/a", "z".into()).await.is_err());
}
