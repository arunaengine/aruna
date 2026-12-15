//! Checks Iceberg 0.11 commits as table buckets apply them: transaction commits as requirements
//! and updates, a compaction snapshot built by hand, and snapshot expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod support;

use std::sync::Arc;

use futures::TryStreamExt;
use iceberg::TableRequirement;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, Operation};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use object_store::memory::InMemory;
use support::{apply_commit, commit_snapshot, data_file, deleted_table, manifest, scan_ids};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_commits_apply() {
    // A client transaction reaches the catalog as JSON requirements and updates, which the
    // catalog checks and applies itself; a stale requirement is refused.
    let store = Arc::new(InMemory::new());
    let (catalog, _) = deleted_table(&store).await;
    let received = catalog.received.lock().unwrap().clone();
    let [append] = received.as_slice() else {
        panic!("expected one transaction commit, got {received:?}")
    };
    let names = |key: &str, tag: &str| -> Vec<String> {
        let entries = append[key].as_array().unwrap().iter();
        entries
            .map(|entry| entry[tag].as_str().unwrap().to_string())
            .collect()
    };
    let requirements = names("requirements", "type");
    assert!(
        requirements
            .iter()
            .any(|item| item == "assert-ref-snapshot-id")
    );
    assert_eq!(
        names("updates", "action"),
        ["add-snapshot", "set-snapshot-ref"]
    );

    let table = catalog.table();
    let stale = [TableRequirement::RefSnapshotIdMatch {
        r#ref: "main".to_string(),
        snapshot_id: None,
    }];
    let refused = apply_commit(&table, &stale, Vec::new()).await;
    assert!(refused.is_err());
    let log = table.metadata().metadata_log();
    assert_eq!(
        log.len(),
        2,
        "every commit names the metadata file it replaced"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_then_expiry() {
    // A compaction replaces the data and delete files with one rewritten file; expiring the
    // older snapshots then keeps only the compacted one, and the rows stay the same.
    let store = Arc::new(InMemory::new());
    let (catalog, files) = deleted_table(&store).await;
    let table = catalog.table();
    let deleted_at = table
        .metadata()
        .current_snapshot()
        .unwrap()
        .sequence_number();
    let compacted = data_file(table.file_io(), "compacted", vec![1, 3, 4, 6]).await;
    let (data, deletes) = files.split_at(2);
    let removed = |files: &[DataFile], sequence: i64| -> Vec<(DataFile, i64)> {
        files.iter().map(|file| (file.clone(), sequence)).collect()
    };
    let data = manifest(&table, 3003, false, vec![compacted], removed(data, 1)).await;
    let deletes = manifest(&table, 3003, true, Vec::new(), removed(deletes, deleted_at));
    let manifests = vec![data, deletes.await];

    let table = commit_snapshot(&table, 3003, Operation::Replace, manifests).await;
    let table = table.unwrap();
    // Another rewrite planned on the old base fails its requirement, as the pointer CAS would.
    let racing = TableRequirement::RefSnapshotIdMatch {
        r#ref: "main".to_string(),
        snapshot_id: Some(2002),
    };
    assert!(racing.check(Some(table.metadata())).is_err());
    let scan = table.scan().build().unwrap();
    let tasks: Vec<FileScanTask> = scan
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert!(tasks[0].deletes().is_empty());
    assert_eq!(scan_ids(&table).await, [1, 3, 4, 6]);

    *catalog.table.lock().unwrap() = table.clone();
    let older: Vec<i64> = (table.metadata().snapshots())
        .map(|snapshot| snapshot.snapshot_id())
        .filter(|id| *id != 3003)
        .collect();
    assert_eq!(older.len(), 2);
    let tx = Transaction::new(&table);
    let tx = tx
        .expire_snapshots()
        .expire_snapshot_ids(older.clone())
        .apply(tx);
    let table = tx.unwrap().commit(&catalog).await.unwrap();
    let kept: Vec<i64> = table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    assert_eq!(kept, [3003]);
    assert_eq!(scan_ids(&table).await, [1, 3, 4, 6]);
    let expired = table.scan().snapshot_id(older[0]).build();
    assert!(expired.is_err());
}
