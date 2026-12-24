//! Counts what tables read: an exact-key lookup on a sorted table with a Bloom filter reads less
//! than on an unindexed one, and listing a table's files reads each manifest once.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aruna_core::query::{IcebergInput, QueryOutput};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use iceberg::spec::Operation;
use iceberg_datafusion::IcebergStaticTableProvider;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use support::{commit_snapshot, data_file, lookup_table, manifest, new_table, store_io};

/// Counts the read requests and bytes served from the store it wraps.
#[derive(Debug, Default)]
struct Counted {
    inner: InMemory,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Counted")
    }
}

impl Counted {
    fn reset(&self) {
        self.reads.store(0, Ordering::SeqCst);
        self.bytes.store(0, Ordering::SeqCst);
    }

    fn read(&self) -> (u64, u64) {
        (
            self.reads.load(Ordering::SeqCst),
            self.bytes.load(Ordering::SeqCst),
        )
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let result = self.inner.get_opts(path, options).await?;
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.bytes
            .fetch_add(result.range.end - result.range.start, Ordering::SeqCst);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The rows of one exact-key lookup and the reads it took.
async fn lookup(ids: Vec<i64>, lookup: bool) -> (Vec<String>, (u64, u64)) {
    let counted = Arc::new(Counted::default());
    let io = store_io(counted.clone());
    let properties = lookup.then(|| aruna_query::job::lookup_properties(&["id".to_string()]));
    let table = lookup_table(&io, ids, properties).await;
    let provider = IcebergStaticTableProvider::try_new_from_table(table)
        .await
        .unwrap();
    let context = SessionContext::new();
    context.register_table("t", Arc::new(provider)).unwrap();
    counted.reset();
    let frame = context
        .sql("SELECT name FROM t WHERE id = 123457")
        .await
        .unwrap();
    let batches = frame.collect().await.unwrap();
    let rows = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap();
    let rows = rows.to_string().lines().map(str::to_string).collect();
    (rows, counted.read())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lookups_read_less() {
    let count = 400_000_i64;
    let sorted: Vec<i64> = (0..count).collect();
    // The same keys in a fixed scattered order, so no row group holds a narrow key range.
    let scattered: Vec<i64> = (0..count).map(|n| (n * 7_919) % count).collect();
    let (indexed, indexed_reads) = lookup(sorted, true).await;
    let (plain, plain_reads) = lookup(scattered, false).await;
    assert_eq!(indexed, plain);
    assert!(
        indexed.iter().any(|line| line.contains("row 123457")),
        "{indexed:?}"
    );
    println!("indexed reads {indexed_reads:?}, plain reads {plain_reads:?}");
    assert!(
        indexed_reads.1 * 2 < plain_reads.1,
        "indexed {indexed_reads:?} against plain {plain_reads:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifests_read_once() {
    // Every append keeps the manifests before it, so each snapshot lists all of them again.
    let appends = 20;
    let counted = Arc::new(Counted::default());
    let io = store_io(counted.clone());
    let mut table = new_table(&io).await;
    for id in 1..=appends {
        let mut manifests = match table.metadata().current_snapshot() {
            Some(parent) => {
                let list = table.manifest_list_reader(parent).load().await;
                list.unwrap().entries().to_vec()
            }
            None => Vec::new(),
        };
        let file = data_file(&io, &format!("part-{id}"), vec![id]).await;
        manifests.push(manifest(&table, id, false, vec![file], Vec::new()).await);
        let next = commit_snapshot(&table, id, Operation::Append, manifests).await;
        table = next.unwrap();
    }
    let input = IcebergInput {
        bucket: support::BUCKET.to_string(),
        metadata_location: table.metadata_location().unwrap().to_string(),
        snapshot_id: None,
    };
    counted.reset();
    let listed = aruna_query::catalog::table_files(counted.clone(), &input, true).await;
    let Ok(QueryOutput::Files { files }) = listed else {
        panic!("expected the table's files, got {listed:?}");
    };
    // The metadata file, then a manifest list, a manifest and a data file per append.
    assert_eq!(files.len() as i64, 1 + 3 * appends);
    assert_eq!(counted.read().0 as i64, 1 + 2 * appends);
}
