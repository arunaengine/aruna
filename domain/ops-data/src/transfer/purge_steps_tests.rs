//! Tests the calls and results of the range purge and set clear steps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::distribution::test_record::{binding, realm, record};
use aruna_core::calls::ChildOutcome;
use aruna_core::errors::StorageError;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_runner::testing::{RowChanges, child_changes};

fn target() -> PurgeTarget {
    let (snapshot, _) = record(true);
    PurgeTarget {
        realm_id: realm(),
        node_id: iroh::SecretKey::from_bytes(&[1; 32]).public(),
        bucket: "spire".to_string(),
        group_id: Ulid::from_bytes([2; 16]),
        binding: binding(&snapshot, 1, 5),
        range_id: Ulid::from_bytes([3; 16]),
        lower: String::new(),
        upper: None,
    }
}

fn location(size: u64) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "hidden".to_string(),
        backend_path: "_on_use/kept".to_string(),
        ulid: Ulid::nil(),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: size,
        hashes: Default::default(),
    }
}

fn no_row() -> IoResult {
    IoResult::Values(vec![None])
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn ok_step() -> IoResult {
    child::<(), PurgeError>(Ok(()))
}

fn bucket(distribution: Option<DistributionBinding>) -> IoResult {
    let info = BucketInfo {
        group_id: Ulid::from_bytes([2; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution,
    };
    child::<BucketInfo, GetBucketError>(Ok(info))
}

fn empty_range() -> IoResult {
    IoResult::Page {
        rows: Vec::new(),
        next: None,
    }
}

fn is_child<T>(next: Result<Next<T>, PurgeError>) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

// A prefix is deleted page by page until a page comes back empty.
#[test]
fn clears_prefix_pages() {
    let mut clear = ClearPrefixOperation::new("rows", vec![1]);
    assert!(matches!(clear.first(), Ok(Next::Call(IoCall::Page { .. }))));
    let rows = vec![(Key::from(vec![1, 2]), Value::from(vec![9]))];
    let page = IoResult::Page { rows, next: None };
    let delete = vec![("rows", Key::from(vec![1, 2]))];
    assert_eq!(clear.next(page), Ok(Next::Call(IoCall::Delete(delete))));
    assert!(matches!(
        clear.next(IoResult::Done),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    assert_eq!(clear.next(empty_range()), Ok(Next::Done(())));
}

// An absent attachment needs nothing; a cache entry that is gone leaves the totals alone.
#[test]
fn absent_copies_stop() {
    let mut drop = DropAttachmentOperation::new(Ulid::nil(), Ulid::nil());
    drop.first().unwrap();
    assert_eq!(drop.next(no_row()), Ok(Next::Done(())));
    let mut cached = DropCachedOperation::new([1; 32]);
    assert_eq!(cached.transaction(), TransactionMode::Write);
    cached.first().unwrap();
    let absent = IoResult::Values(vec![None, None]);
    assert_eq!(cached.next(absent), Ok(Next::Done(())));
}

// An attachment stored again since it was read stays, and the newer one is dropped instead.
#[test]
fn newer_attachment_read() {
    let mut drop = DropAttachmentOperation::new(Ulid::nil(), Ulid::nil());
    drop.first().unwrap();
    let stored = |size| {
        let attachment = Attachment {
            blake3: [1; 32],
            location: location(size),
        };
        Value::from(attachment.to_bytes().unwrap())
    };
    let Ok(Next::Call(delete)) = drop.next(IoResult::Values(vec![Some(stored(1))])) else {
        panic!("expected the delete");
    };
    let changes = child_changes(delete, |_| Some(stored(2)));
    assert_eq!(changes, RowChanges::default());
    let again = drop.next(child(Ok::<_, IoError>(false)));
    assert!(matches!(again, Ok(Next::Call(IoCall::Read(_)))));
}

// Without an account the page's rows go and no counter moves.
#[test]
fn debit_without_account() {
    let rows = vec![("rows", Key::from(vec![1]))];
    let mut debit = DebitRowsOperation::new(&target(), rows.clone(), vec![vec![1]]);
    assert_eq!(debit.transaction(), TransactionMode::Write);
    assert!(matches!(debit.first(), Ok(Next::Call(IoCall::Read(_)))));
    let read = IoResult::Values(vec![None, None]);
    assert_eq!(debit.next(read), Ok(Next::Call(IoCall::Delete(rows))));
    assert_eq!(debit.next(IoResult::Done), Ok(Next::Done(())));
}

// A spent budget stops before any page; the cursor stays for the next pass.
#[test]
fn spent_budget_waits() {
    let mut purge = PurgeRangeOperation::new(target(), 0);
    purge.first().unwrap();
    assert_eq!(purge.next(no_row()), Ok(Next::Done((Purged::More, 0))));
}

// A bucket that is no longer the bound member ends the purge at once.
#[test]
fn unbound_bucket_ends() {
    let mut purge = PurgeRangeOperation::new(target(), 2);
    purge.first().unwrap();
    assert!(is_child(purge.next(no_row())));
    let Ok(Next::Call(IoCall::Write(_))) = purge.next(bucket(None)) else {
        panic!("expected the finished cursor");
    };
    assert_eq!(
        purge.next(IoResult::Done),
        Ok(Next::Done((Purged::Done, 1)))
    );
}

// Empty uploads move on to the inventory; an empty inventory clears the range and marks it.
#[test]
fn empty_range_clears() {
    let bound = target().binding;
    let mut purge = PurgeRangeOperation::new(target(), 4);
    purge.first().unwrap();
    purge.next(no_row()).unwrap();
    let page = purge.next(bucket(Some(bound.clone())));
    assert!(matches!(page, Ok(Next::Call(IoCall::Effect(_)))));
    assert!(matches!(
        purge.next(empty_range()),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert!(purge.cursor.uploads_done);
    assert!(is_child(purge.next(IoResult::Done)));
    assert!(matches!(
        purge.next(bucket(Some(bound))),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert!(is_child(purge.next(empty_range())));
    assert!(is_child(purge.next(ok_step())));
    let marked = child::<(), MarkDirtyError>(Ok(()));
    assert!(matches!(
        purge.next(marked),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert_eq!(
        purge.next(IoResult::Done),
        Ok(Next::Done((Purged::Done, 2)))
    );
}

// The version a key's head names is purged after the key's older versions in the page.
#[test]
fn current_version_last() {
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::distribution::inventory::version_position;
    let set_id = target().binding.set_id;
    let (newer, older) = (Ulid::from_bytes([5; 16]), Ulid::from_bytes([4; 16]));
    let entry = VersionEntry::default();
    let head = HeadEntry {
        version_id: newer,
        epoch: OriginalEpoch(1),
        generation: 2,
        version: entry,
    };
    let version = |generation, version_id| {
        let row = version_position(set_id, "k", OriginalEpoch(1), generation, version_id);
        (row, Value::from(entry.to_bytes().unwrap()))
    };
    let head_row = Value::from(head.to_bytes().unwrap());
    let rows = vec![
        (head_position(set_id, "k"), head_row),
        version(2, newer),
        version(1, older),
    ];
    let mut purge = PurgeKeysOperation::new(target(), rows);
    let first = delete_version(&target(), "k".to_string(), older, true);
    assert_eq!(purge.first(), Ok(Next::Call(first)));
    let missing = Err(DeleteObjectError::NoSuchVersion);
    let gone = child::<DeleteObjectResult, DeleteObjectError>(missing);
    let next = purge.next(gone);
    assert!(is_child(next), "the older version's attachment goes next");
    let last = delete_version(&target(), "k".to_string(), newer, true);
    assert_eq!(purge.next(ok_step()), Ok(Next::Call(last)));
}

// A failed bucket read fails the purge; a missing bucket does not.
#[test]
fn bucket_failure_fails() {
    let mut purge = PurgeRangeOperation::new(target(), 1);
    purge.first().unwrap();
    purge.next(no_row()).unwrap();
    let failed = child::<BucketInfo, GetBucketError>(Err(GetBucketError::StorageError(
        StorageError::Timeout,
    )));
    assert!(purge.next(failed).is_err());
}

fn clear_set(clearing: Option<DistributionBinding>) -> ClearSetOperation {
    let rows = (target().binding.set_id, "spire".to_string(), clearing);
    ClearSetOperation::new(rows, false, 8)
}

// A bucket bound by another member owns the rows: only the clear's cursor goes.
#[test]
fn replacement_ends_clear() {
    let mut clear = clear_set(None);
    let hold = HoldScope::DistributionSet(target().binding.set_id);
    assert_eq!(
        clear.hold_scope(),
        Some(hold),
        "no admission binds it meanwhile"
    );
    clear.first().unwrap();
    assert!(is_child(clear.next(no_row())));
    let cursor = clear.cursor_row();
    assert_eq!(
        clear.next(bucket(Some(target().binding))),
        Ok(Next::Call(IoCall::Delete(vec![cursor])))
    );
    assert_eq!(
        clear.next(IoResult::Done),
        Ok(Next::Done((Purged::Done, 7)))
    );
}

// The clearing member's own binding does not stop the clear, and an empty page moves to the
// next keyspace.
#[test]
fn clear_walks_keyspaces() {
    let mut clear = clear_set(Some(target().binding));
    clear.first().unwrap();
    clear.next(no_row()).unwrap();
    let page = clear.next(bucket(Some(target().binding)));
    assert!(matches!(page, Ok(Next::Call(IoCall::Page { .. }))));
    assert_eq!(
        clear.next(empty_range()),
        Ok(Next::Call(IoCall::Delete(Vec::new())))
    );
    assert_eq!(clear.cursor.step, 1);
}

// A finished clear drops the fence row too unless it is kept.
#[test]
fn clear_drops_fence() {
    let mut clear = clear_set(None);
    clear.cursor.step = u8::try_from(CLEARED.len() + 1).unwrap();
    assert!(matches!(clear.turn(), Ok(Next::Call(IoCall::Read(_)))));
    let Ok(Next::Call(IoCall::Delete(deletes))) = clear.next(no_row()) else {
        panic!("expected the last deletes");
    };
    assert_eq!(deletes.len(), 2);
    assert_eq!(
        clear.next(IoResult::Done),
        Ok(Next::Done((Purged::Done, 8)))
    );
}

// Looking at the uploads reads one page; a range without any has nothing to abort.
#[test]
fn looks_for_uploads() {
    let mut look = RangeUploadsOperation::new(target(), true);
    assert!(matches!(look.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let found = look.next(empty_range());
    assert!(is_child(found));
    assert_eq!(look.next(ok_step()), Ok(Next::Done(false)));
}

// A transfer without kept imports has nothing to remove.
#[test]
fn absent_resume_stops() {
    let mut drop = DropResumeOperation::new(Ulid::nil());
    drop.first().unwrap();
    assert_eq!(drop.next(no_row()), Ok(Next::Done(())));
}
