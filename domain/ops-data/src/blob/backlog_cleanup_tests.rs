//! Tests cleanup backlog passes: receipts, renamed releases, poison rows and stale uploads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BlobCleanupOutcome, CLEANUP_PAGE_SIZE, CleanupNode, CleanupWorkOperation,
    ProcessCleanupOperation, ReconcileTargetOperation, RowOutcome,
};
use crate::blob::migration::shared::MigrationError;
use crate::blob::release::{DELETING, DropClaimsOperation, LeaveFileOperation};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, CLAIM_INDEX_KEYSPACE, DELETE_CLAIM_KEYSPACE,
    RENAMED_ROW_KEYSPACE, UPLOAD_KEYSPACE,
};
use aruna_core::rows::{SettleRowsOperation, SettledRow};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey, WriteOwner,
};
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::multipart::{
    BackendUpload, MultipartUpload, MultipartUploadStatus,
};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive, drive_retry, node_routing};
use aruna_runner::testing::{assert_serial, write_entries};
use aruna_storage::scan::iter_prefix_page;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

fn node(context: &DriverContext) -> CleanupNode {
    CleanupNode {
        routing: node_routing(context),
        has_blob: context.blob_handle.is_some(),
    }
}

async fn process_cleanup_batch(
    context: &DriverContext,
) -> Result<BlobCleanupOutcome, MigrationError> {
    drive(ProcessCleanupOperation::new(node(context)), context).await
}

async fn run_cleanup_work(context: &DriverContext, work: BlobCleanupWork) -> RowOutcome {
    let run = CleanupWorkOperation::new(work, node(context));
    drive(run, context).await.unwrap_or(RowOutcome::Failed)
}

#[test]
fn empty_queue_clears() {
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    let node = CleanupNode {
        routing: Default::default(),
        has_blob: false,
    };
    let mut drain = ProcessCleanupOperation::new(node);
    assert!(matches!(drain.first(), Ok(Next::Call(IoCall::Read(_)))));
    let turn = drain.next(IoResult::Values(vec![None]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert!(matches!(
        drain.next(page),
        Ok(Next::Call(IoCall::Delete(_)))
    ));
    let done = drain.next(IoResult::Done);
    assert_eq!(done, Ok(Next::Done(BlobCleanupOutcome::default())));
}

fn setup_context() -> (TempDir, StorageHandle, DriverContext) {
    let dir = tempdir().unwrap();
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    (dir, storage, context)
}

fn delete_work() -> Vec<u8> {
    let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes([3u8; 32]);
    BlobCleanupWork::DeleteBlob {
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "root".to_string(),
            storage_bucket: "bucket".to_string(),
            backend_path: "bucket/object".to_string(),
            ulid: Ulid::generate(),
            format: StoredFormat::default(),
            created_by: UserId::local(Ulid::generate(), realm_id),
            created_at: SystemTime::now(),
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: HashMap::new(),
        },
    }
    .to_bytes()
    .unwrap()
}

fn group_delete_work() -> Vec<u8> {
    let mut work = BlobCleanupWork::from_bytes(&delete_work()).unwrap();
    if let BlobCleanupWork::DeleteBlob { location } = &mut work {
        location.backend = BackendRef::Group(Ulid::generate());
    }
    work.to_bytes().unwrap()
}

async fn write_rows(storage: &StorageHandle, rows: Vec<Vec<u8>>) {
    let writes = rows
        .into_iter()
        .map(|value| {
            (
                BLOB_CLEANUP_KEYSPACE,
                Ulid::generate().to_bytes().to_vec().into(),
                value.into(),
            )
        })
        .collect();
    let event = storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
}

async fn remaining_rows(storage: &StorageHandle) -> usize {
    let (values, _) = iter_prefix_page(storage, BLOB_CLEANUP_KEYSPACE, None, None, 4096, None)
        .await
        .unwrap();
    values.len()
}

#[tokio::test]
async fn sweep_drops_receipts() {
    use super::SweepUploadsOperation;
    use aruna_core::keyspaces::{RECEIPT_EXPIRY_KEYSPACE, UPLOAD_RECEIPT_KEYSPACE};
    use aruna_core::structs::storage::multipart::{
        MultipartChecksumType, UploadReceipt, UploadReceiptKey, receipt_expiry_key,
    };
    let (_dir, storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        unreachable!()
    };
    let receipt = |expires_at_ms| UploadReceipt {
        parts_digest: [1u8; 32],
        version_id: Ulid::from_parts(2, 2),
        location: location.clone(),
        checksum_type: MultipartChecksumType::FullObject,
        response_hashes: Default::default(),
        part_count: 1,
        expires_at_ms,
    };
    // Each receipt is indexed by its due time, as the finalize writes it.
    let writes = [
        (Ulid::from_parts(1, 1), 1_000),
        (Ulid::from_parts(1, 2), 3_000),
    ]
    .into_iter()
    .flat_map(|(upload_id, expires_at_ms)| {
        let key = UploadReceiptKey::new(upload_id, "bucket", "object");
        let key = key.to_bytes().unwrap();
        let due = receipt_expiry_key(expires_at_ms, &key);
        [
            (
                UPLOAD_RECEIPT_KEYSPACE,
                key.into(),
                receipt(expires_at_ms).to_bytes().unwrap().into(),
            ),
            (RECEIPT_EXPIRY_KEYSPACE, due.into(), Vec::new().into()),
        ]
    })
    .collect();
    let event = storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
    let receipts = || async {
        let page = iter_prefix_page(&storage, UPLOAD_RECEIPT_KEYSPACE, None, None, 16, None);
        page.await.unwrap().0.len()
    };

    // Only the receipt past its time goes; the other still replays its upload.
    let outcome = drive(SweepUploadsOperation::new(2_000), &context)
        .await
        .unwrap();
    assert_eq!((outcome.aborted, outcome.receipts), (0, 1));
    assert_eq!(receipts().await, 1);
    let outcome = drive(SweepUploadsOperation::new(3_000), &context)
        .await
        .unwrap();
    assert_eq!(outcome.receipts, 1);
    assert_eq!(receipts().await, 0);
}

#[tokio::test]
async fn releases_renamed_once() {
    use aruna_core::keyspaces::IMPORTED_OBJECT_KEYSPACE;
    use aruna_core::structs::storage::backend_import::{ImportedObject, object_key};
    let (_dir, storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { mut location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        unreachable!()
    };
    (location.storage_bucket, location.backend_path) = (String::new(), "raw/a".to_string());
    let (import_id, version_id) = (Ulid::from_parts(1, 1), Ulid::from_parts(2, 2));
    let work = |version_id| BlobCleanupWork::ReleaseRenamed {
        location: location.clone(),
        import_id,
        version_id,
        version: "v1".to_string(),
    };
    let row = ImportedObject::written(version_id, "in/a".to_string(), 0, None);
    let event = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: IMPORTED_OBJECT_KEYSPACE,
            key: object_key(import_id, "raw/a"),
            value: row.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    // The file of this version waits for a blob handle; its row stays until the delete.
    write_rows(&storage, vec![work(version_id).to_bytes().unwrap()]).await;
    let outcome = process_cleanup_batch(&context).await.unwrap();
    assert_eq!(outcome.failed, 1);
    assert_eq!(remaining_rows(&storage).await, 1);

    // A path that another version took keeps its file, and the release ends.
    let (_dir, storage, context) = setup_context();
    let event = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: IMPORTED_OBJECT_KEYSPACE,
            key: object_key(import_id, "raw/a"),
            value: row.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    let other = work(Ulid::from_parts(3, 3)).to_bytes().unwrap();
    write_rows(&storage, vec![other]).await;
    let outcome = process_cleanup_batch(&context).await.unwrap();
    assert_eq!(outcome.failed, 0);
    assert_eq!(remaining_rows(&storage).await, 0);
}

#[tokio::test]
async fn drops_poison_rows() {
    // An undecodable row must be deleted, and the rows after it still run.
    let (_dir, storage, context) = setup_context();
    write_rows(
        &storage,
        vec![b"not-postcard-at-all".to_vec(), delete_work()],
    )
    .await;

    let outcome = process_cleanup_batch(&context).await.unwrap();

    assert_eq!(outcome.dropped, 1);
    // The delete row fails because this context has no blob handle.
    assert_eq!(outcome.failed, 1);
    assert_eq!(remaining_rows(&storage).await, 1);
}

#[tokio::test]
async fn drops_removed_backend() {
    // A tenant backend whose record is gone can never resolve credentials,
    // so its delete must be dropped instead of retried forever.
    let (_dir, storage, context) = setup_context();
    write_rows(&storage, vec![group_delete_work()]).await;

    let outcome = process_cleanup_batch(&context).await.unwrap();

    assert_eq!(outcome.dropped, 1);
    assert_eq!(outcome.failed, 0);
    assert_eq!(remaining_rows(&storage).await, 0);
}

fn reconcile_work(location: &BackendLocation, announce: bool) -> Vec<u8> {
    BlobCleanupWork::ReconcileWrite {
        location: location.clone(),
        owner: WriteOwner::Blob {
            blake3: [7u8; 32],
            realm_id: location.created_by.realm_id,
            ttl_ms: RoCrateLimits::default().holder_ttl_ms,
            announce,
        },
    }
    .to_bytes()
    .unwrap()
}

#[tokio::test]
async fn owned_write_waits() {
    for announce in [true, false] {
        owned_write(announce).await;
    }
}

/// A committed copy stays queued until its DHT holder is registered; a copy of a distributed
/// bucket is never announced and settles at once.
async fn owned_write(announce: bool) {
    let (_dir, storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        panic!("expected a delete row")
    };
    let event = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: BlobLocationKey::new([7u8; 32], EncodingClass::Raw, location.backend.clone())
                .to_bytes()
                .into(),
            value: location.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
    write_rows(&storage, vec![reconcile_work(&location, announce)]).await;

    let outcome = process_cleanup_batch(&context).await.unwrap();

    let waiting = usize::from(announce);
    assert_eq!(outcome.processed, 1 - waiting);
    assert_eq!(outcome.failed, waiting);
    assert_eq!(remaining_rows(&storage).await, waiting);
}

#[tokio::test]
async fn upload_keeps_target() {
    // An upload keeps its in-place target, also while aborting: a failed abort reopens it.
    for status in [MultipartUploadStatus::Open, MultipartUploadStatus::Aborting] {
        let (_dir, storage, context) = setup_context();
        let BlobCleanupWork::DeleteBlob { mut location } =
            BlobCleanupWork::from_bytes(&delete_work()).unwrap()
        else {
            panic!("expected a delete row")
        };
        // Opened long ago, so no create can still be running.
        location.ulid = Ulid::from_parts(1, 3);
        let upload_id = Ulid::generate();
        let record = MultipartUpload {
            upload_id,
            backend: location.backend.clone(),
            storage_class: None,
            bucket: "bucket".to_string(),
            key: "object".to_string(),
            group_id: Ulid::generate(),
            created_by: location.created_by,
            created_at: SystemTime::now(),
            status,
            checksum_hint: None,
            metadata: HashMap::new(),
            placement_policies: Vec::new(),
            subject_generation: 0,
            completing_since_ms: None,
            backend_upload: Some(BackendUpload {
                location: location.clone(),
                upload_id: "provider".to_string(),
                record_id: upload_id,
            }),
            encryption: None,
        };
        let event = storage
            .send_storage_effect(StorageEffect::Write {
                key_space: UPLOAD_KEYSPACE,
                key: upload_id.to_bytes().to_vec().into(),
                value: record.to_bytes().unwrap().into(),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            event,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
        let row = BlobCleanupWork::ReconcileWrite {
            location,
            owner: WriteOwner::Upload { upload_id },
        };
        write_rows(&storage, vec![row.to_bytes().unwrap()]).await;

        let outcome = process_cleanup_batch(&context).await.unwrap();

        // A kept row is the target's reservation and stays.
        assert_eq!(outcome.processed, 0);
        assert_eq!(outcome.kept, 1);
        assert_eq!(outcome.failed, 0);
        assert_eq!(remaining_rows(&storage).await, 1);
    }
}

#[tokio::test]
async fn bounds_each_pass() {
    // A long queue is worked in bounded passes that continue where the last one stopped.
    let (_dir, storage, context) = setup_context();
    let writes = (0..super::PASS_ROWS + 10)
        .map(|index| {
            let key = (index as u32).to_be_bytes().to_vec().into();
            (BLOB_CLEANUP_KEYSPACE, key, vec![0xff].into())
        })
        .collect();
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage.send_storage_effect(write).await;
    let first = process_cleanup_batch(&context).await.unwrap();
    assert!(first.more);
    assert!(first.dropped >= super::PASS_ROWS);
    let second = process_cleanup_batch(&context).await.unwrap();
    assert!(!second.more);
    assert_eq!(first.dropped + second.dropped, super::PASS_ROWS + 10);
}

#[tokio::test]
async fn waits_before_settling() {
    // A recorded copy upload is left alone during its grace, so a copy that still runs
    // keeps it; one past the grace is aborted through the blob storage.
    let (_dir, _storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        panic!("expected a delete row")
    };
    let settle = |since_ms| BlobCleanupWork::SettleUpload {
        attempt: Ulid::from_parts(4, 4),
        location: location.clone(),
        upload_id: "upload".to_string(),
        since_ms,
    };
    let now = aruna_core::time::unix_timestamp_millis();
    let fresh = run_cleanup_work(&context, settle(now)).await;
    assert!(matches!(fresh, RowOutcome::Kept));
    // This context has no blob storage, so the abort cannot run and the row stays.
    let stale = run_cleanup_work(&context, settle(0)).await;
    assert!(matches!(stale, RowOutcome::Failed));
}

#[tokio::test]
async fn drops_prefix_rows() {
    // A removed rule's rows go page by page; rows of other prefixes stay.
    use aruna_core::keyspaces::RENAMED_ROW_KEYSPACE;
    let (_dir, storage, context) = setup_context();
    for key in [
        b"rule-a/1".to_vec(),
        b"rule-a/2".to_vec(),
        b"rule-b/1".to_vec(),
    ] {
        let write = StorageEffect::Write {
            key_space: RENAMED_ROW_KEYSPACE,
            key: key.into(),
            value: Vec::new().into(),
            txn_id: None,
        };
        storage.send_storage_effect(write).await;
    }
    let work = || BlobCleanupWork::DropRows {
        key_space: RENAMED_ROW_KEYSPACE.to_string(),
        prefix: b"rule-a/".to_vec(),
    };
    assert!(matches!(
        run_cleanup_work(&context, work()).await,
        RowOutcome::Kept
    ));
    assert!(matches!(
        run_cleanup_work(&context, work()).await,
        RowOutcome::Done
    ));
    let (left, _) = iter_prefix_page(&storage, RENAMED_ROW_KEYSPACE, None, None, 10, None)
        .await
        .unwrap();
    assert_eq!(left.len(), 1);
}

#[test]
fn checks_stored_space() {
    // A stored row names its key space as text: the renamed rows resolve, others fail.
    use aruna_core::calls::{IoCall, Next};
    use aruna_core::keyspaces::RENAMED_ROW_KEYSPACE;
    use aruna_core::operation::Operation;
    let node = || CleanupNode {
        routing: Default::default(),
        has_blob: false,
    };
    let drop = |key_space: &str| BlobCleanupWork::DropRows {
        key_space: key_space.to_string(),
        prefix: b"rule-a/".to_vec(),
    };
    let mut known = CleanupWorkOperation::new(drop(RENAMED_ROW_KEYSPACE), node());
    assert!(matches!(known.first(), Ok(Next::Call(IoCall::Child(_)))));
    let mut unknown = CleanupWorkOperation::new(drop("unknown"), node());
    assert!(matches!(unknown.first(), Err(MigrationError::Failed(_))));
}

#[tokio::test]
async fn replaced_target_kept() {
    // A completion removed the upload and replaced its target row after this row was
    // scanned: the committed object is left to the new row.
    let (_dir, storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { mut location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        panic!("expected a delete row")
    };
    location.ulid = Ulid::from_parts(1, 3);
    let event = storage
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_CLEANUP_KEYSPACE,
            key: location.ulid.to_bytes().to_vec().into(),
            value: reconcile_work(&location, true).into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let target = ReconcileTargetOperation::new(Ulid::generate(), None, location);
    let outcome = drive(target, &context).await.unwrap();

    // Without the recheck the discard runs and fails here for want of a blob handle.
    assert!(matches!(outcome, RowOutcome::Kept));
}

#[tokio::test]
async fn unowned_write_deletes() {
    // Without a location row the commit never landed, so the bytes must
    // go; no blob handle here, so the delete fails and the row waits.
    let (_dir, storage, context) = setup_context();
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        panic!("expected a delete row")
    };
    write_rows(&storage, vec![reconcile_work(&location, true)]).await;

    let outcome = process_cleanup_batch(&context).await.unwrap();

    assert_eq!(outcome.processed, 0);
    assert_eq!(outcome.failed, 1);
    assert_eq!(remaining_rows(&storage).await, 1);
}

#[tokio::test]
async fn pending_write_owned() {
    // The pending location row is the commit of an archive without a hash.
    use aruna_core::keyspaces::COPY_OWNER_KEYSPACE;
    use aruna_core::keyspaces::PENDING_LOCATION_KEYSPACE;
    use aruna_core::structs::storage::blob::ArchiveKey;
    use aruna_core::structs::storage::blob::{CopyOwner, VersionKey};
    use ulid::Ulid;
    for (owned, promoted) in [(true, false), (false, false), (true, true)] {
        let (_dir, storage, context) = setup_context();
        let BlobCleanupWork::DeleteBlob { location } =
            BlobCleanupWork::from_bytes(&delete_work()).unwrap()
        else {
            panic!("expected a delete row")
        };
        // A promoted archive lost its pending row, but a version still owns it.
        if promoted {
            let version = VersionKey::new("bucket", "key", Ulid::from_bytes([6; 16]));
            let owner = CopyOwner::new(ArchiveKey::of(&location), version);
            let event = storage
                .send_storage_effect(StorageEffect::Write {
                    key_space: COPY_OWNER_KEYSPACE,
                    key: owner.key().unwrap().into(),
                    value: Vec::new().into(),
                    txn_id: None,
                })
                .await;
            assert!(matches!(
                event,
                Event::Storage(StorageEvent::WriteResult { .. })
            ));
        } else if owned {
            let event = storage
                .send_storage_effect(StorageEffect::Write {
                    key_space: PENDING_LOCATION_KEYSPACE,
                    key: ArchiveKey::of(&location).to_bytes().into(),
                    value: location.to_bytes().unwrap().into(),
                    txn_id: None,
                })
                .await;
            assert!(matches!(
                event,
                Event::Storage(StorageEvent::WriteResult { .. })
            ));
        }
        let row = BlobCleanupWork::ReconcileWrite {
            location,
            owner: WriteOwner::Pending,
        };
        write_rows(&storage, vec![row.to_bytes().unwrap()]).await;

        let outcome = process_cleanup_batch(&context).await.unwrap();

        // An unowned archive must be deleted, which needs the blob handle this context lacks.
        assert_eq!(outcome.processed, usize::from(owned));
        assert_eq!(outcome.failed, usize::from(!owned));
        assert_eq!(remaining_rows(&storage).await, usize::from(!owned));
    }
}

#[tokio::test]
async fn pages_past_failures() {
    // Rows behind a full page of poison must still be reached in one drain.
    let (_dir, storage, context) = setup_context();
    let rows = std::iter::repeat_n(b"broken".to_vec(), CLEANUP_PAGE_SIZE + 5).collect();
    write_rows(&storage, rows).await;

    let outcome = process_cleanup_batch(&context).await.unwrap();

    assert_eq!(outcome.dropped, CLEANUP_PAGE_SIZE + 5);
    assert_eq!(remaining_rows(&storage).await, 0);
}

#[test]
fn due_receipts_dropped() {
    // Due receipts and malformed index rows go; the first row not yet due ends the pass.
    use super::{SweepUploadsOperation, UploadSweepOutcome};
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::keyspaces::{
        RECEIPT_EXPIRY_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_RECEIPT_KEYSPACE,
    };
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::multipart::receipt_expiry_key;
    use aruna_core::types::{Key, Value};
    let mut sweep = SweepUploadsOperation::new(100);
    let Ok(Next::Call(IoCall::Page { space, .. })) = sweep.first() else {
        panic!("an upload page")
    };
    assert_eq!(space, UPLOAD_KEYSPACE);
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    let Ok(Next::Call(IoCall::Page { space, .. })) = sweep.next(empty) else {
        panic!("a receipt page")
    };
    assert_eq!(space, RECEIPT_EXPIRY_KEYSPACE);
    let due = receipt_expiry_key(50, b"r1");
    let rows = [due.clone(), vec![1], receipt_expiry_key(150, b"r2")];
    let rows = rows.map(|key| (Key::from(key), Value::from(Vec::new())));
    let expected = vec![
        (UPLOAD_RECEIPT_KEYSPACE, Key::from(b"r1".to_vec())),
        (RECEIPT_EXPIRY_KEYSPACE, Key::from(due)),
        (RECEIPT_EXPIRY_KEYSPACE, Key::from(vec![1])),
    ];
    let page = IoResult::Page {
        rows: rows.to_vec(),
        next: Some(Key::from(vec![9])),
    };
    let deleted = sweep.next(page);
    assert!(matches!(&deleted, Ok(Next::Call(IoCall::Delete(rows))) if *rows == expected));
    let outcome = UploadSweepOutcome {
        receipts: 1,
        ..Default::default()
    };
    assert!(matches!(sweep.next(IoResult::Done), Ok(Next::Done(done)) if done == outcome));
}

// An old upload that still gets parts stays open; the idle time counts from its newest part.
#[tokio::test]
async fn sweep_spares_active() {
    use super::SweepUploadsOperation;
    use aruna_core::keyspaces::UPLOAD_PART_KEYSPACE;
    use aruna_core::structs::storage::multipart::{MultipartPart, MultipartPartKey};
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        unreachable!()
    };
    let upload_id = Ulid::from_parts(1, 1);
    let upload = MultipartUpload {
        upload_id,
        backend: location.backend.clone(),
        storage_class: None,
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        group_id: Ulid::from_parts(0, 2),
        created_by: location.created_by,
        created_at: SystemTime::UNIX_EPOCH,
        status: MultipartUploadStatus::Open,
        checksum_hint: None,
        metadata: HashMap::new(),
        placement_policies: Vec::new(),
        subject_generation: 0,
        completing_since_ms: None,
        backend_upload: None,
        encryption: None,
    };
    let part = MultipartPart {
        part_number: 1,
        location: location.clone(),
        created_at: SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(5 * DAY_MS),
        backend_etag: None,
        piece: None,
    };
    let part_key = MultipartPartKey::new(upload_id, 1).to_bytes().unwrap();
    let writes = vec![
        (
            UPLOAD_KEYSPACE,
            upload_id.to_bytes().to_vec().into(),
            upload.to_bytes().unwrap().into(),
        ),
        (
            UPLOAD_PART_KEYSPACE,
            part_key.into(),
            part.to_bytes().unwrap().into(),
        ),
    ];
    let batch = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage.send_storage_effect(batch).await;
    for (day, reclaimed) in [(8, 0), (13, 1)] {
        let sweep = SweepUploadsOperation::new(day * DAY_MS);
        let outcome = drive(sweep, &context).await.unwrap();
        assert_eq!((outcome.aborted, outcome.failed), (reclaimed, 0));
        let open = iter_prefix_page(&storage, UPLOAD_KEYSPACE, None, None, 16, None);
        assert_eq!(open.await.unwrap().0.len(), 1 - reclaimed);
    }
}

#[test]
fn sweep_reaches_later() {
    // A full page of uploads whose abort keeps failing does not end the pass before the next page.
    use super::SweepUploadsOperation;
    use crate::s3::multipart::abort::AbortUploadError;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::types::{Key, Value};
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&delete_work()).unwrap()
    else {
        unreachable!()
    };
    // An `Aborting` record is stale at any time.
    let row = |seed: usize| {
        let upload_id = Ulid::from_parts(seed as u64, 1);
        let record = MultipartUpload {
            upload_id,
            backend: location.backend.clone(),
            storage_class: None,
            bucket: "bucket".to_string(),
            key: format!("object-{seed}"),
            group_id: Ulid::from_parts(0, 2),
            created_by: location.created_by,
            created_at: SystemTime::UNIX_EPOCH,
            status: MultipartUploadStatus::Aborting,
            checksum_hint: None,
            metadata: HashMap::new(),
            placement_policies: Vec::new(),
            subject_generation: 0,
            completing_since_ms: None,
            backend_upload: None,
            encryption: None,
        };
        let key = Key::from(upload_id.to_bytes().to_vec());
        (key, Value::from(record.to_bytes().unwrap()))
    };
    let failed = || {
        let error: Result<(), _> = Err(AbortUploadError::AbortUploadFailed);
        IoResult::Child(ChildOutcome::new(error))
    };
    let uploads: Vec<_> = (0..=CLEANUP_PAGE_SIZE).map(row).collect();
    let (page, later) = uploads.split_at(CLEANUP_PAGE_SIZE);
    let cursor = page.last().map(|(key, _)| key.clone());
    let mut sweep = SweepUploadsOperation::new(100);
    sweep.first().unwrap();
    let mut turn = sweep.next(IoResult::Page {
        rows: page.to_vec(),
        next: cursor.clone(),
    });
    for _ in 0..CLEANUP_PAGE_SIZE {
        assert!(
            matches!(turn, Ok(Next::Call(IoCall::Child(_)))),
            "every stale upload is tried"
        );
        // One reopened since this scan is judged by its newest part, so each abort asks for it.
        assert!(format!("{turn:?}").contains("idle_ms: Some"));
        turn = sweep.next(failed());
    }
    let Ok(Next::Call(IoCall::Page { space, after, .. })) = turn else {
        panic!("the next upload page")
    };
    assert_eq!((space, after), (UPLOAD_KEYSPACE, cursor));
    let turn = sweep.next(IoResult::Page {
        rows: later.to_vec(),
        next: None,
    });
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let aborting = sweep.aborting.as_ref().map(|(upload_id, _)| *upload_id);
    assert_eq!(
        aborting,
        Some(Ulid::from_parts(CLEANUP_PAGE_SIZE as u64, 1))
    );
    assert_eq!(sweep.outcome.failed, CLEANUP_PAGE_SIZE);
}

// Work queued again under the key of a row whose work ends is not deleted with it.
#[tokio::test]
async fn requeued_work_stays() {
    let work = |rule: &[u8]| {
        BlobCleanupWork::DropRows {
            key_space: RENAMED_ROW_KEYSPACE.to_string(),
            prefix: rule.to_vec(),
        }
        .to_bytes()
        .unwrap()
    };
    let queued = |rule: &[u8]| {
        let key = b"rule".to_vec().into();
        (BLOB_CLEANUP_KEYSPACE, key, work(rule).into())
    };
    let moved = |key: &[u8]| (RENAMED_ROW_KEYSPACE, key.to_vec().into(), vec![1].into());
    let rows = [queued(b"a/"), moved(b"b/1")];
    let clean = async |context: DriverContext| {
        process_cleanup_batch(&context).await.unwrap();
    };
    let requeue = async |context: DriverContext| {
        write_entries(&context.storage_handle, vec![queued(b"b/")]).await;
    };
    assert_serial(&rows, clean, requeue).await;
}

// A delete that is sent while the claims of its rule are dropped keeps its mark.
#[tokio::test]
async fn sent_delete_stays() {
    let import_id = Ulid::from_bytes([7; 16]);
    let claim: Key = b"claim".to_vec().into();
    let index = [&import_id.to_bytes()[..], b"claim"].concat().into();
    let marked = |mark: &[u8]| (DELETE_CLAIM_KEYSPACE, claim.clone(), mark.to_vec().into());
    let rows = [
        marked(b"held"),
        (CLAIM_INDEX_KEYSPACE, index, vec![].into()),
    ];
    let drop = async |context: DriverContext| {
        let drop = || DropClaimsOperation::new(import_id);
        drive_retry(drop, &context, b"claims").await.unwrap();
    };
    let send = async |context: DriverContext| {
        write_entries(&context.storage_handle, vec![marked(DELETING)]).await;
    };
    assert_serial(&rows, drop, send).await;
}

#[tokio::test]
async fn drops_outboard_rows() {
    use aruna_core::keyspaces::BLOB_OUTBOARD_KEYSPACE;
    use aruna_core::structs::storage::outboard::{
        OUTBOARD_CHUNK_LOG, OUTBOARD_MIN_SIZE, outboard_key, outboard_prefix,
    };
    let (_dir, storage, context) = setup_context();
    let prefix = outboard_prefix([7u8; 32], OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG);
    let other_prefix = outboard_prefix([8u8; 32], OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG);
    let writes = vec![
        (
            BLOB_OUTBOARD_KEYSPACE,
            outboard_key(&prefix, 0),
            vec![1; 40].into(),
        ),
        (
            BLOB_OUTBOARD_KEYSPACE,
            outboard_key(&prefix, 1),
            vec![2; 40].into(),
        ),
        (
            BLOB_OUTBOARD_KEYSPACE,
            outboard_key(&other_prefix, 0),
            vec![3; 40].into(),
        ),
    ];
    let batch = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage.send_storage_effect(batch).await;
    let work = BlobCleanupWork::DropRows {
        key_space: BLOB_OUTBOARD_KEYSPACE.to_string(),
        prefix: prefix.clone(),
    };
    write_rows(&storage, vec![work.to_bytes().unwrap()]).await;

    let first = process_cleanup_batch(&context).await.unwrap();
    assert_eq!((first.kept, first.failed), (1, 0));
    let second = process_cleanup_batch(&context).await.unwrap();
    assert_eq!((second.processed, second.failed), (1, 0));
    assert_eq!(remaining_rows(&storage).await, 0);
    let (target, _) = iter_prefix_page(
        &storage,
        BLOB_OUTBOARD_KEYSPACE,
        Some(prefix.into()),
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert!(target.is_empty());
    let (kept, _) = iter_prefix_page(
        &storage,
        BLOB_OUTBOARD_KEYSPACE,
        Some(other_prefix.into()),
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert_eq!(kept.len(), 1);
}

// A file of a linked folder goes only once every server confirmed the place. One of a storage
// that is switched off for another connection stays at the provider for good.
#[test]
fn deletion_awaits_servers() {
    use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
    use aruna_core::structs::storage::place::PlaceState;
    let node = CleanupNode {
        routing: Default::default(),
        has_blob: true,
    };
    let BlobCleanupWork::DeleteBlob { location } =
        BlobCleanupWork::from_bytes(&group_delete_work()).unwrap()
    else {
        panic!("a delete");
    };
    let BackendRef::Group(backend_id) = location.backend else {
        panic!("a tenant's storage");
    };
    let work = BlobCleanupWork::ReleaseRenamed {
        location,
        import_id: Ulid::from_parts(1, 1),
        version_id: Ulid::from_parts(2, 2),
        version: "one".to_string(),
    };
    let after = |state: PlaceState, disabled: bool| {
        let mut record = GroupStorage {
            backend_id,
            group_id: Ulid::from_parts(3, 3),
            name: "tenant".to_string(),
            kind: GroupBackendKind::S3,
            public_config: HashMap::from([("bucket".to_string(), "lab".to_string())]),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            disabled,
            cleanup: Default::default(),
        };
        record.set_place("", &state);
        let mut drain = ProcessCleanupOperation::new(node.clone());
        drain.first().unwrap();
        drain.next(IoResult::Values(vec![None])).unwrap();
        let rows = vec![(vec![1u8].into(), work.to_bytes().unwrap().into())];
        drain.next(IoResult::Page { rows, next: None }).unwrap();
        let record = Ok::<_, IoError>(Some(record));
        let turn = drain.next(IoResult::Child(ChildOutcome::new(record)));
        (drain, turn)
    };
    let run = |has_blob| {
        let node = CleanupNode {
            has_blob,
            ..node.clone()
        };
        let run = CleanupWorkOperation::new(work.clone(), node);
        Ok(Next::Call(IoCall::child(run)))
    };
    let confirmed = PlaceState {
        waiting: Some(Default::default()),
        ..PlaceState::default()
    };
    assert_eq!(after(confirmed, false).1, run(true));
    assert_eq!(after(PlaceState::default(), false).1, run(false));
    // One that only tried the place is asked again first; a known one shows the files as well.
    let peer = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let taken = |met| PlaceState {
        waiting: Some(Default::default()),
        taken: [(peer, met)].into(),
        ..PlaceState::default()
    };
    assert_eq!(after(taken(false), false).1, run(false));
    let computer = PlaceState {
        device: true,
        ..PlaceState::default()
    };
    for (state, disabled) in [(taken(true), false), (taken(true), true), (computer, false)] {
        let (mut drain, left) = after(state, disabled);
        let leave = LeaveFileOperation::new(&work).unwrap();
        assert_eq!(left, Ok(Next::Call(IoCall::child(leave))));
        let freed = Ok::<_, MigrationError>(true);
        let dropped = drain.next(IoResult::Child(ChildOutcome::new(freed)));
        let row = SettledRow {
            space: BLOB_CLEANUP_KEYSPACE,
            key: vec![1u8].into(),
            seen: work.to_bytes().unwrap().into(),
            write: None,
        };
        let delete = SettleRowsOperation::new(vec![row]).into_call();
        assert_eq!(dropped, Ok(Next::Call(delete)));
    }
    // The row waits for the next pass and is no failure, unless the provider itself failed.
    let confirmed = PlaceState {
        waiting: Some(Default::default()),
        ..PlaceState::default()
    };
    for (state, failed) in [(PlaceState::default(), 0), (confirmed, 1)] {
        let (mut drain, _) = after(state, false);
        let row = Ok::<_, MigrationError>(RowOutcome::Failed);
        drain.next(IoResult::Child(ChildOutcome::new(row))).unwrap();
        let outcome = BlobCleanupOutcome {
            failed,
            kept: 1 - failed,
            ..BlobCleanupOutcome::default()
        };
        assert_eq!(drain.next(IoResult::Done), Ok(Next::Done(outcome)));
    }
}
