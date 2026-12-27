//! Runs the sync relationship operations against real storage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::CreateRelationshipOperation;
use super::delete::DeleteRelationshipOperation;
use super::get::GetRelationshipOperation;
use super::list::ListRelationshipsOperation;
use super::remove::RemoveOutgoingOperation;
use super::store::StoreRelationshipOperation;
use super::*;
use crate::replication::mirror_repair::record::MirrorRecordOperation;
use crate::replication::mirror_repair::status::StoreStatusOperation;
use aruna_core::calls::{ChildOutcome, IoResult, Next};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::mirror_repair::SyncMirrorIntent;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::sync_relationship::{
    SyncMode, SyncState, SyncStatusSnapshot, sync_state_key,
};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use aruna_runner::testing::run_between;
use aruna_storage::storage::memory::MemoryStorage;
use byteview::ByteView;
use std::time::SystemTime;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

fn test_context() -> (TempDir, DriverContext) {
    let tempdir = tempdir().unwrap();
    let storage_handle = MemoryStorage::open();
    let context = DriverContext {
        storage_handle,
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
    (tempdir, context)
}

fn test_node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

pub(super) fn relationship(id: u8, source: &str, target: &str) -> SyncRelationship {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let mut id_bytes = [0u8; 16];
    id_bytes[15] = id;
    SyncRelationship {
        id: Ulid::from_bytes(id_bytes),
        source: ArunaArn::s3_object_prefix(realm_id, test_node(2), source, "selected/").unwrap(),
        target: ArunaArn::s3_object_prefix(realm_id, test_node(3), target, "replica/").unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: UserId::local(Ulid::from_bytes([4u8; 16]), realm_id),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    }
}

#[tokio::test]
async fn outgoing_crud() {
    let (_tempdir, context) = test_context();
    let first = relationship(1, "source-a", "target-a");
    let second = relationship(2, "source-b", "target-a");

    assert_eq!(
        drive(
            StoreRelationshipOperation::new(first.clone(), SyncRelationshipDirection::Outgoing,),
            &context,
        )
        .await
        .unwrap(),
        first
    );
    drive(
        StoreRelationshipOperation::new(second.clone(), SyncRelationshipDirection::Outgoing),
        &context,
    )
    .await
    .unwrap();

    let listed = drive(
        ListRelationshipsOperation::new(
            SyncRelationshipDirection::Outgoing,
            Some("source-a".to_string()),
        ),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(listed, vec![first.clone()]);

    let fetched = drive(
        GetRelationshipOperation::new(first.id, SyncRelationshipDirection::Outgoing),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(fetched, first);

    drive(
        DeleteRelationshipOperation::new(first.clone(), SyncRelationshipDirection::Outgoing),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(
        drive(
            GetRelationshipOperation::new(first.id, SyncRelationshipDirection::Outgoing,),
            &context,
        )
        .await,
        Err(SyncRelationshipError::NotFound)
    );

    let remaining = drive(
        ListRelationshipsOperation::new(SyncRelationshipDirection::Outgoing, None),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(remaining, vec![second]);
}

#[tokio::test]
async fn incoming_crud() {
    let (_tempdir, context) = test_context();
    let relationships = (1..=129)
        .map(|id| relationship(id, "source", "target"))
        .collect::<Vec<_>>();

    for relationship in &relationships {
        drive(
            StoreRelationshipOperation::new(
                relationship.clone(),
                SyncRelationshipDirection::Incoming,
            ),
            &context,
        )
        .await
        .unwrap();
    }

    let listed = drive(
        ListRelationshipsOperation::new(
            SyncRelationshipDirection::Incoming,
            Some("target".to_string()),
        ),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(listed, relationships);

    let last = relationships.last().unwrap();
    let fetched = drive(
        GetRelationshipOperation::new(last.id, SyncRelationshipDirection::Incoming),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(&fetched, last);

    drive(
        DeleteRelationshipOperation::new(last.clone(), SyncRelationshipDirection::Incoming),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(
        drive(
            GetRelationshipOperation::new(last.id, SyncRelationshipDirection::Incoming,),
            &context,
        )
        .await,
        Err(SyncRelationshipError::NotFound)
    );
}

#[tokio::test]
async fn create_is_atomic() {
    // Every duplicate race must commit one row and reject the losing transaction.
    let (_tempdir, context) = test_context();

    for attempt in 0..16u8 {
        let source = format!("source-{attempt}");
        let target = format!("target-{attempt}");
        let first = relationship(attempt * 2 + 1, &source, &target);
        let second = relationship(attempt * 2 + 2, &source, &target);
        for relationship in [&first, &second] {
            let stage =
                MirrorRecordOperation::stage(relationship.clone(), SyncMirrorIntent::Reconcile);
            drive(stage, &context).await.unwrap();
        }

        let (first_seed, second_seed) = (first.id.to_bytes(), second.id.to_bytes());
        let conflicts = context.storage_handle.snapshot_metrics().conflicts_total;
        let (first_result, second_result) = tokio::join!(
            drive_retry(
                || CreateRelationshipOperation::new(first.clone()),
                &context,
                &first_seed
            ),
            drive_retry(
                || CreateRelationshipOperation::new(second.clone()),
                &context,
                &second_seed
            ),
        );
        assert!(matches!(
            (&first_result, &second_result),
            (Ok(_), Err(SyncRelationshipError::Duplicate))
                | (Err(SyncRelationshipError::Duplicate), Ok(_))
        ));
        let metrics = context.storage_handle.snapshot_metrics();
        assert!(metrics.conflicts_total > conflicts, "both creates overlap");

        let stored = drive(
            ListRelationshipsOperation::new(SyncRelationshipDirection::Outgoing, Some(source)),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(stored.len(), 1);
    }
}

// Removing an outgoing relationship clears its reference fingerprints over more than one page
// and keeps those of another relationship.
#[tokio::test]
async fn removal_clears_fingerprints() {
    let (_tempdir, context) = test_context();
    let first = relationship(1, "source-a", "target-a");
    let second = relationship(2, "source-a", "target-b");
    let outgoing = SyncRelationshipDirection::Outgoing;
    let store = StoreRelationshipOperation::new(first.clone(), outgoing);
    drive(store, &context).await.unwrap();
    let key = |id: Ulid, version: u8| {
        let version_id = Ulid::from_bytes([version; 16]);
        ByteView::from(sync_state_key(id, "s", "k", version_id).unwrap())
    };
    let mut keys: Vec<Key> = (0..=RELATIONSHIP_PAGE_SIZE as u8)
        .map(|version| key(first.id, version))
        .collect();
    keys.push(key(second.id, 0));
    let value = ByteView::from(vec![1u8; 32]);
    let writes = (keys.iter())
        .map(|key| (SYNC_REFERENCE_KEYSPACE, key.clone(), value.clone()))
        .collect();
    let storage = &context.storage_handle;
    let written = storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        written,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));

    let remove = RemoveOutgoingOperation::new(first.clone());
    drive(remove, &context).await.unwrap();

    let reads = (keys.iter())
        .map(|key| (SYNC_REFERENCE_KEYSPACE, key.clone()))
        .collect();
    let read = storage
        .send_storage_effect(StorageEffect::BatchRead {
            reads,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::BatchReadResult { values }) = read else {
        panic!("unexpected read event: {read:?}");
    };
    let kept: Vec<bool> = values.iter().map(|(_, value)| value.is_some()).collect();
    assert_eq!(kept.iter().filter(|kept| **kept).count(), 1);
    assert_eq!(
        kept.last(),
        Some(&true),
        "the other relationship keeps its row"
    );
    let get = GetRelationshipOperation::new(first.id, outgoing);
    assert_eq!(
        drive(get, &context).await,
        Err(SyncRelationshipError::NotFound)
    );
}

// Whatever changes a serving relationship before its record goes, the stub keeps the change.
#[tokio::test]
async fn detaching_keeps_changes() {
    let outgoing = SyncRelationshipDirection::Outgoing;
    let read = SyncRelationship {
        reference_serving: true,
        ..relationship(1, "source-a", "target-a")
    };
    let mut changed = read.clone();
    changed.status.last_error = Some("the target was full".to_string());
    for at in 0.. {
        let (_tempdir, context) = test_context();
        let store = StoreRelationshipOperation::new(read.clone(), outgoing);
        drive(store, &context).await.unwrap();
        let noted = std::cell::Cell::new(false);
        let change = async {
            let status = StoreStatusOperation::new(changed.clone());
            noted.set(drive(status, &context).await.unwrap());
        };
        let remove = drive(RemoveOutgoingOperation::new(read.clone()), &context);
        let Some(removed) = run_between(&context.storage_handle, at, remove, change).await else {
            assert!(at > 1, "the removal reads and writes");
            return;
        };
        removed.unwrap();
        let get = GetRelationshipOperation::new(read.id, outgoing);
        let stub = drive(get, &context).await.unwrap();
        assert_eq!(stub.state, SyncState::Detached);
        let kept = if noted.get() { &changed } else { &read };
        assert_eq!(stub.status, kept.status, "changed at call {at}");
    }
}

// A relationship that began to serve references after it was read is detached, and one whose
// record is gone gets no stub.
#[tokio::test]
async fn removal_follows_record() {
    let outgoing = SyncRelationshipDirection::Outgoing;
    let read = relationship(1, "source-a", "target-a");
    let serving = SyncRelationship {
        reference_serving: true,
        ..read.clone()
    };
    let (_tempdir, context) = test_context();
    let store = StoreRelationshipOperation::new(serving.clone(), outgoing);
    drive(store, &context).await.unwrap();
    let remove = RemoveOutgoingOperation::new(read.clone());
    drive(remove, &context).await.unwrap();
    let get = GetRelationshipOperation::new(read.id, outgoing);
    let stub = drive(get, &context).await.unwrap();
    assert_eq!(stub.state, SyncState::Detached);

    let (_tempdir, empty) = test_context();
    let remove = RemoveOutgoingOperation::new(serving);
    drive(remove, &empty).await.unwrap();
    let get = GetRelationshipOperation::new(read.id, outgoing);
    assert_eq!(
        drive(get, &empty).await,
        Err(SyncRelationshipError::NotFound)
    );
}

/// The page call the operations should make, built here independently of `pages`.
pub(super) fn page_call(
    direction: SyncRelationshipDirection,
    bucket: Option<&str>,
    after: Option<Key>,
) -> IoCall {
    IoCall::Page {
        space: direction.keyspace(),
        prefix: ByteView::from(bucket.map(sync_relationship_prefix).unwrap_or_default()),
        after,
        limit: RELATIONSHIP_PAGE_SIZE,
    }
}

fn page(rows: Vec<&SyncRelationship>, next: Option<Key>) -> IoResult {
    let rows = rows
        .into_iter()
        .map(|relationship| {
            let key = storage_key(SyncRelationshipDirection::Incoming, relationship).unwrap();
            (key, ByteView::from(relationship.to_bytes().unwrap()))
        })
        .collect();
    IoResult::Page { rows, next }
}

#[test]
fn writes_and_deletes() {
    let record = relationship(1, "source-a", "target-a");
    let incoming = SyncRelationshipDirection::Incoming;
    let mut store = StoreRelationshipOperation::new(record.clone(), incoming);
    assert_eq!(
        store.first(),
        Ok(Next::Call(write_call(incoming, &record).unwrap()))
    );
    assert_eq!(store.next(IoResult::Done), Ok(Next::Done(record.clone())));
    let mut delete = DeleteRelationshipOperation::new(record.clone(), incoming);
    assert_eq!(
        delete.first(),
        Ok(Next::Call(delete_call(incoming, &record).unwrap()))
    );
    assert_eq!(delete.next(IoResult::Done), Ok(Next::Done(())));
    // An outgoing record goes only after the child that clears its fingerprints.
    let outgoing = SyncRelationshipDirection::Outgoing;
    let mut delete = DeleteRelationshipOperation::new(record.clone(), outgoing);
    assert!(matches!(delete.first(), Ok(Next::Call(IoCall::Child(_)))));
    let cleared = ChildOutcome::new(Ok::<(), SyncRelationshipError>(()));
    assert_eq!(
        delete.next(IoResult::Child(cleared)),
        Ok(Next::Call(delete_call(outgoing, &record).unwrap()))
    );
    assert_eq!(delete.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn reads_pages() {
    let (first, second) = (relationship(1, "s", "t"), relationship(2, "s", "t"));
    let incoming = SyncRelationshipDirection::Incoming;
    let after = Some(storage_key(incoming, &first).unwrap());
    let mut list = ListRelationshipsOperation::new(incoming, Some("t".to_string()));
    assert_eq!(
        list.first(),
        Ok(Next::Call(page_call(incoming, Some("t"), None)))
    );
    assert_eq!(
        list.next(page(vec![&first], after.clone())),
        Ok(Next::Call(page_call(incoming, Some("t"), after.clone())))
    );
    assert_eq!(
        list.next(page(vec![&second], None)),
        Ok(Next::Done(vec![first.clone(), second.clone()]))
    );
    let mut get = GetRelationshipOperation::new(second.id, incoming);
    assert_eq!(get.first(), Ok(Next::Call(page_call(incoming, None, None))));
    assert_eq!(
        get.next(page(vec![&first], after.clone())),
        Ok(Next::Call(page_call(incoming, None, after)))
    );
    assert_eq!(get.next(page(vec![&second], None)), Ok(Next::Done(second)));
    let mut missing = GetRelationshipOperation::new(Ulid::nil(), incoming);
    assert_eq!(
        missing.next(page(vec![&first], None)),
        Err(SyncRelationshipError::NotFound)
    );
}

#[test]
fn refuses_bad_results() {
    let record = relationship(1, "source-a", "target-a");
    let incoming = SyncRelationshipDirection::Incoming;
    let unexpected = |result: Result<_, SyncRelationshipError>| {
        matches!(
            result,
            Err(SyncRelationshipError::Io(IoError::Unexpected { .. }))
        )
    };
    let mut store = StoreRelationshipOperation::new(record.clone(), incoming);
    assert!(unexpected(
        store.next(IoResult::Values(Vec::new())).map(drop)
    ));
    let mut list = ListRelationshipsOperation::new(incoming, None);
    assert!(unexpected(list.next(IoResult::Done).map(drop)));
    let mut get = GetRelationshipOperation::new(record.id, incoming);
    assert!(unexpected(get.next(IoResult::Done).map(drop)));
    // A row stored under another relationship's key is refused, not returned.
    let moved = IoResult::Page {
        rows: vec![(
            storage_key(incoming, &relationship(2, "s", "t")).unwrap(),
            ByteView::from(record.to_bytes().unwrap()),
        )],
        next: None,
    };
    assert!(matches!(
        list.next(moved),
        Err(SyncRelationshipError::Conversion(_))
    ));
    let storage = SyncRelationshipError::from(IoError::Storage(StorageError::Timeout));
    assert_eq!(
        storage,
        SyncRelationshipError::Storage(StorageError::Timeout)
    );
}
