//! Tests document outbox records: malformed rows, key order, indexes and round trips.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::sync::outbox::record::{
    OUTBOX_DRAIN_SIZE, admin_outbox_prefix, outbox_key, outbox_prefix, revocation_index_entry,
};
use crate::sync::outbox::record::{new_identified_record, write_outbox_effect};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::document::{DocumentChange, DocumentChangeKind, DocumentSyncRevision};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use aruna_runner::driver::drive;
use aruna_runner::effect_adapters::queue_lag::probe_outbox_lag;
use aruna_runner::testing::test_context;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

/// The outbox record stored at `key`.
async fn read_outbox_record(
    storage: &StorageHandle,
    key: &[u8],
) -> Result<Option<DocumentOutboxRecord>, ApplyError> {
    let plan = ReadOutboxPlan { key: key.to_vec() };
    drive(PlanOperation::new(plan), &test_context(storage.clone())).await
}

/// One page of all outbox records.
async fn outbox_page(
    storage: &StorageHandle,
    start_after: Option<Vec<u8>>,
    limit: usize,
) -> Result<OutboxReadBatch, ApplyError> {
    let plan = OutboxPagePlan {
        prefix: Vec::new(),
        start_after,
        limit,
    };
    drive(PlanOperation::new(plan), &test_context(storage.clone())).await
}

async fn delete_outbox_records(
    storage: &StorageHandle,
    keys: Vec<Vec<u8>>,
) -> Result<(), ApplyError> {
    let plan = DeleteOutboxPlan { keys };
    drive(PlanOperation::new(plan), &test_context(storage.clone())).await
}

fn node(seed: u8) -> NodeId {
    let mut bytes = [0u8; 32];
    bytes[0] = seed;
    iroh::SecretKey::from_bytes(&bytes).public()
}

fn target() -> DocumentTarget {
    DocumentTarget::RealmConfig {
        realm_id: RealmId::from_bytes([7u8; 32]),
    }
}

fn user_admin_event(user_id: UserId, origin_seq: u64) -> DocumentOutboxEvent {
    DocumentOutboxEvent::admin(AdminDocumentEvent {
        event_id: Ulid::from_parts(1, u128::from(origin_seq)),
        target: AdminDocumentTarget::User { user_id },
        origin_node_id: node(1),
        origin_seq,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: Actor {
            node_id: node(1),
            user_id,
            realm_id: user_id.realm_id,
        },
        op: AdminDocumentOperation::UserNameSet {
            name: format!("user-{origin_seq}"),
        },
    })
}

fn revocation_event(origin_seq: u64) -> DocumentOutboxEvent {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let user_id = UserId::local(Ulid::from_parts(7, 1), realm_id);
    DocumentOutboxEvent::admin(AdminDocumentEvent {
        event_id: Ulid::from_parts(2, u128::from(origin_seq)),
        target: AdminDocumentTarget::RealmConfig { realm_id },
        origin_node_id: node(1),
        origin_seq,
        observed: AdminDocumentClock::default(),
        known_clocks: None,
        actor: Actor {
            node_id: node(1),
            user_id,
            realm_id,
        },
        op: AdminDocumentOperation::ConfigTokenRevoked {
            token_hash: aruna_core::auth::bearer_token_hash(&format!("token-{origin_seq}")),
            expires_at: 100,
            token_owner: user_id,
        },
    })
}

fn placement(shard: u32) -> aruna_core::structs::placement::record::PlacementRef {
    aruna_core::structs::placement::record::PlacementRef {
        strategy_id: Ulid::from_parts(42, 1),
        shard,
    }
}

fn change() -> DocumentChange {
    DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::from_parts(8, 1),
            actor: node(1),
            updated_at_ms: 9,
        },
        kind: DocumentChangeKind::Upsert,
        placement: placement(5),
    }
}

fn delete_change() -> DocumentChange {
    DocumentChange {
        kind: DocumentChangeKind::Delete,
        ..change()
    }
}

async fn write_raw_record(storage: &StorageHandle, key: Vec<u8>, value: Vec<u8>) {
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: SYNC_OUTBOX_KEYSPACE,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected outbox write event: {other:?}"),
    }
}

async fn write_index(storage: &StorageHandle, key: Vec<u8>) {
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space: OUTBOX_INDEX_KEYSPACE,
            key: ByteView::from(key),
            value: Value::from(vec![1u8]),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected index write event: {other:?}"),
    }
}

#[tokio::test]
async fn malformed_record_deleted() {
    let storage = MemoryStorage::open();
    let corrupt_key = b"000-corrupt-outbox".to_vec();
    write_raw_record(&storage, corrupt_key.clone(), vec![1, 2, 3]).await;

    let batch = outbox_page(&storage, None, OUTBOX_DRAIN_SIZE)
        .await
        .expect("outbox read succeeds");

    assert!(batch.records.is_empty());
    assert!(!batch.has_more);
    assert_eq!(batch.next_start_after, Some(corrupt_key.clone()));
    assert_eq!(
        read_outbox_record(&storage, &corrupt_key)
            .await
            .expect("corrupt record was deleted"),
        None
    );
}

#[tokio::test]
async fn malformed_before_valid() {
    let storage = MemoryStorage::open();
    let corrupt_key = b"000-corrupt-outbox".to_vec();
    let valid = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    write_raw_record(&storage, corrupt_key.clone(), vec![1, 2, 3]).await;
    match storage
        .send_effect(write_outbox_effect(&valid).expect("valid outbox effect"))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected valid outbox write event: {other:?}"),
    }

    let batch = outbox_page(&storage, None, 1)
        .await
        .expect("outbox read succeeds");

    assert!(batch.records.is_empty());
    assert!(batch.has_more);
    assert_eq!(batch.next_start_after, Some(corrupt_key.clone()));
    let next = outbox_page(&storage, batch.next_start_after, 1)
        .await
        .expect("outbox read after malformed page succeeds");
    assert_eq!(next.records, vec![(outbox_key(&valid).to_vec(), valid)]);
    assert!(!next.has_more);
    assert_eq!(
        read_outbox_record(&storage, &corrupt_key)
            .await
            .expect("corrupt record was deleted"),
        None
    );
}

#[test]
fn prefix_kind_scoped() {
    let upsert = DocumentOutboxEvent::Upsert {
        bytes: vec![1, 2],
        change: change(),
    };
    let delete = DocumentOutboxEvent::Delete {
        change: delete_change(),
    };

    assert_eq!(outbox_prefix(&upsert), outbox_prefix(&upsert));
    assert_ne!(outbox_prefix(&upsert), outbox_prefix(&delete));
}

#[test]
fn record_roundtrip_deduplicates() {
    let peer = node(3);
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![peer, peer],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let bytes = postcard::to_allocvec(&record).expect("record serializes");
    let decoded: DocumentOutboxRecord = postcard::from_bytes(&bytes).expect("record decodes");

    assert_eq!(decoded, record);
    assert_eq!(decoded.peers, vec![peer]);
}

#[test]
fn upsert_roundtrip_revision() {
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(3)],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        true,
    );
    let bytes = postcard::to_allocvec(&record).expect("record serializes");
    let decoded: DocumentOutboxRecord = postcard::from_bytes(&bytes).expect("record decodes");

    assert_eq!(decoded, record);
    assert!(decoded.allow_genesis);
    // Upsert mirrors the envelope change's ref, never the admin fallback.
    assert_eq!(decoded.placement, change().placement);
    assert_ne!(
        decoded.placement,
        aruna_core::structs::placement::record::PlacementRef::NIL
    );
}

#[test]
fn delete_roundtrip_revision() {
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(3)],
        DocumentOutboxEvent::Delete {
            change: delete_change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let bytes = postcard::to_allocvec(&record).expect("record serializes");
    let decoded: DocumentOutboxRecord = postcard::from_bytes(&bytes).expect("record decodes");

    assert_eq!(decoded, record);
    assert_eq!(decoded.placement, delete_change().placement);
}

#[test]
fn kind_keys_unique() {
    let event = DocumentOutboxEvent::Upsert {
        bytes: vec![1],
        change: change(),
    };
    let left = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        event.clone(),
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let right = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        event,
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let prefix = outbox_prefix(&left.event);

    assert_ne!(outbox_key(&left), outbox_key(&right));
    assert!(outbox_key(&left).starts_with(prefix.as_ref()));
    assert!(outbox_key(&right).starts_with(prefix.as_ref()));
}

#[test]
fn keys_follow_id() {
    let event = DocumentOutboxEvent::Upsert {
        bytes: vec![1],
        change: change(),
    };
    let mut older = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        event.clone(),
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    older.outbox_id = Ulid::from_parts(1, 0);
    let mut newer = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::RealmConfig {
            realm_id: RealmId::from_bytes([9u8; 32]),
        },
        vec![node(2)],
        event,
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    newer.outbox_id = Ulid::from_parts(2, 0);

    assert!(outbox_key(&older) < outbox_key(&newer));
}

#[test]
fn admin_keys_ordered() {
    let user_id = UserId::local(Ulid::from_parts(7, 1), RealmId::from_bytes([3; 32]));
    let target = DocumentTarget::User { user_id };
    let mut earlier = new_identified_record(
        Ulid::generate(),
        node(1),
        target.clone(),
        Vec::new(),
        user_admin_event(user_id, 1),
        placement(9),
        false,
    );
    earlier.outbox_id = Ulid::from_parts(2, 2);
    let mut later = new_identified_record(
        Ulid::generate(),
        node(1),
        target,
        Vec::new(),
        user_admin_event(user_id, 2),
        placement(9),
        false,
    );
    later.outbox_id = Ulid::from_parts(1, 1);

    assert!(outbox_key(&earlier) < outbox_key(&later));
    // AdminOperation records take the supplied ref (no envelope change).
    assert_eq!(earlier.placement, placement(9));
}

#[test]
fn admin_prefix_scopes() {
    let user_id = UserId::local(Ulid::from_parts(7, 1), RealmId::from_bytes([3; 32]));
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::User { user_id },
        Vec::new(),
        user_admin_event(user_id, 1),
        placement(9),
        false,
    );
    let key = outbox_key(&record);

    assert!(key.starts_with(admin_outbox_prefix(node(1)).as_ref()));
    assert!(!key.starts_with(admin_outbox_prefix(node(2)).as_ref()));
}

#[test]
fn index_uses_key() {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::RealmConfig { realm_id },
        Vec::new(),
        revocation_event(1),
        placement(9),
        false,
    );
    let (keyspace, key, value) = revocation_index_entry(&record);

    assert_eq!(keyspace, OUTBOX_INDEX_KEYSPACE);
    assert_eq!(key, outbox_key(&record));
    assert_eq!(value, Value::from(vec![1u8]));
}

#[tokio::test]
async fn delete_clears_index() {
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::RealmConfig { realm_id },
        Vec::new(),
        revocation_event(1),
        placement(9),
        false,
    );
    let record_key = outbox_key(&record).to_vec();
    let (_, index_key, _) = revocation_index_entry(&record);
    write_raw_record(
        &storage,
        record_key.clone(),
        postcard::to_allocvec(&record).expect("record serializes"),
    )
    .await;
    write_index(&storage, index_key.to_vec()).await;

    delete_outbox_records(&storage, vec![record_key.clone()])
        .await
        .expect("outbox delete succeeds");
    assert!(
        read_outbox_record(&storage, &record_key)
            .await
            .expect("outbox read succeeds")
            .is_none()
    );
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space: OUTBOX_INDEX_KEYSPACE,
            key: index_key,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => {}
        other => panic!("unexpected index read event: {other:?}"),
    }
}

#[tokio::test]
async fn keeps_generic_index() {
    let storage = MemoryStorage::open();
    let user_id = UserId::local(Ulid::from_parts(7, 1), RealmId::from_bytes([3; 32]));
    let metadata = new_identified_record(
        Ulid::generate(),
        node(1),
        target(),
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let admin = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::User { user_id },
        Vec::new(),
        user_admin_event(user_id, 1),
        placement(9),
        false,
    );
    let metadata_key = outbox_key(&metadata).to_vec();
    let admin_key = outbox_key(&admin).to_vec();
    write_raw_record(
        &storage,
        metadata_key.clone(),
        postcard::to_allocvec(&metadata).expect("metadata serializes"),
    )
    .await;
    write_raw_record(
        &storage,
        admin_key.clone(),
        postcard::to_allocvec(&admin).expect("admin serializes"),
    )
    .await;
    write_index(&storage, metadata_key.clone()).await;
    write_index(&storage, admin_key.clone()).await;

    delete_outbox_records(&storage, vec![metadata_key.clone(), admin_key.clone()])
        .await
        .expect("outbox delete succeeds");

    for key in [metadata_key, admin_key] {
        match storage
            .send_storage_effect(StorageEffect::Read {
                key_space: OUTBOX_INDEX_KEYSPACE,
                key: ByteView::from(key),
                txn_id: None,
            })
            .await
        {
            Event::Storage(StorageEvent::ReadResult { value: Some(_), .. }) => {}
            other => panic!("unexpected index read event: {other:?}"),
        }
    }
}

#[tokio::test]
async fn clears_malformed_index() {
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([7u8; 32]);
    let record = new_identified_record(
        Ulid::generate(),
        node(1),
        DocumentTarget::RealmConfig { realm_id },
        Vec::new(),
        revocation_event(1),
        placement(9),
        false,
    );
    let record_key = outbox_key(&record).to_vec();
    write_raw_record(&storage, record_key.clone(), vec![1, 2, 3]).await;
    write_index(&storage, record_key.clone()).await;

    delete_outbox_records(&storage, vec![record_key.clone()])
        .await
        .expect("outbox delete succeeds");
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space: OUTBOX_INDEX_KEYSPACE,
            key: ByteView::from(record_key),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => {}
        other => panic!("unexpected index read event: {other:?}"),
    }
}

#[test]
fn key_ignores_placement() {
    let user_id = UserId::local(Ulid::from_parts(7, 1), RealmId::from_bytes([3; 32]));
    let event = user_admin_event(user_id, 1);
    let outbox_id = Ulid::from_parts(5, 5);
    let target = DocumentTarget::User { user_id };
    let nil = new_identified_record(
        outbox_id,
        node(1),
        target.clone(),
        Vec::new(),
        event.clone(),
        aruna_core::structs::placement::record::PlacementRef::NIL,
        false,
    );
    let sharded = new_identified_record(
        outbox_id,
        node(1),
        target,
        Vec::new(),
        event,
        placement(17),
        false,
    );
    // The FIFO key layout must not depend on the placement field.
    assert_ne!(nil.placement, sharded.placement);
    assert_eq!(outbox_key(&nil), outbox_key(&sharded));
}

#[tokio::test]
async fn probe_ignores_target() {
    let storage = MemoryStorage::open();
    let before = Ulid::generate().timestamp_ms();
    // Each target key ends in a ULID of another time, which the lag probe must not read.
    let user_id = UserId::local(Ulid::from_parts(1, 7), RealmId::from_bytes([7u8; 32]));
    let admin_ms = before - 30_000;
    let admin = new_identified_record(
        Ulid::from_parts(admin_ms, 1),
        node(1),
        DocumentTarget::User { user_id },
        vec![node(2)],
        user_admin_event(user_id, 4),
        placement(5),
        false,
    );
    let mut unknown = b"unknown-layout/".to_vec();
    unknown.extend_from_slice(&Ulid::from_parts(2, 0).to_bytes());
    // The probe decodes admin rows, so this one holds its real value.
    let admin_row = postcard::to_allocvec(&admin).expect("admin row encodes");
    write_raw_record(&storage, outbox_key(&admin).to_vec(), admin_row).await;
    write_raw_record(&storage, unknown, Vec::new()).await;

    let first = probe_outbox_lag(&storage, true)
        .await
        .expect("outbox probe succeeds");
    let after = Ulid::generate().timestamp_ms();
    let admin_ages = before - admin_ms..=after - admin_ms;
    assert_eq!(first.depth, 2);
    assert!(
        admin_ages.contains(&first.oldest_age_ms),
        "admin row age: {first:?}"
    );

    let upsert_ms = before - 60_000;
    let upsert = new_identified_record(
        Ulid::from_parts(upsert_ms, 2),
        node(1),
        DocumentTarget::MetadataRegistry {
            group_id: Ulid::from_parts(3, 8),
            document_id: Ulid::from_parts(1 << 47, 9),
        },
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        placement(5),
        false,
    );
    write_raw_record(&storage, outbox_key(&upsert).to_vec(), Vec::new()).await;

    let second = probe_outbox_lag(&storage, true)
        .await
        .expect("outbox probe succeeds");
    let end = Ulid::generate().timestamp_ms();
    let upsert_ages = before - upsert_ms..=end - upsert_ms;
    assert_eq!(second.depth, 3);
    assert!(
        upsert_ages.contains(&second.oldest_age_ms),
        "upsert row age: {second:?}"
    );
}

#[tokio::test]
async fn recovered_upsert_age() {
    let storage = MemoryStorage::open();
    let before = Ulid::generate().timestamp_ms();
    // Recovery keeps the day-old event id in the key and stamps the row with an incarnation.
    let mut upsert = new_identified_record(
        Ulid::from_parts(before - 86_400_000, 2),
        node(1),
        DocumentTarget::MetadataRegistry {
            group_id: Ulid::from_parts(3, 8),
            document_id: Ulid::from_parts(1 << 47, 9),
        },
        vec![node(2)],
        DocumentOutboxEvent::Upsert {
            bytes: vec![4, 5],
            change: change(),
        },
        placement(5),
        false,
    );
    let recovered_ms = before - 30_000;
    upsert.incarnation = Some(Ulid::from_parts(recovered_ms, 1));
    let row = postcard::to_allocvec(&upsert).expect("upsert row encodes");
    write_raw_record(&storage, outbox_key(&upsert).to_vec(), row).await;

    let snapshot = probe_outbox_lag(&storage, true)
        .await
        .expect("outbox probe succeeds");
    let after = Ulid::generate().timestamp_ms();
    let ages = before - recovered_ms..=after - recovered_ms;
    assert!(
        ages.contains(&snapshot.oldest_age_ms),
        "recovered row age: {snapshot:?}"
    );
}

fn stored_rows() -> Vec<(Key, aruna_core::types::Value)> {
    vec![(ByteView::from(vec![1]), ByteView::from(vec![2]))]
}

#[test]
fn tails_cover_streams() {
    let mut operation = OutboxTailsOperation::new();
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let empty = || {
        IoResult::Event(Box::new(Event::Storage(StorageEvent::IterResult {
            values: Vec::new(),
            next_start_after: None,
        })))
    };
    let found = IoResult::Event(Box::new(Event::Storage(StorageEvent::IterResult {
        values: stored_rows(),
        next_start_after: None,
    })));
    assert!(matches!(
        operation.next(found),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert!(matches!(
        operation.next(empty()),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let prefix = outbox_stream_prefixes()[0].to_vec();
    assert_eq!(
        operation.next(empty()),
        Ok(Next::Done(vec![(prefix, vec![1])]))
    );
}

#[test]
fn restore_arms_timer() {
    let mut operation = OutboxTimerOperation::new();
    operation.first().unwrap();
    let page = IoResult::Page {
        rows: stored_rows(),
        next: None,
    };
    let arm = Effect::Task(TaskEffect::ScheduleIdleTimer {
        key: TaskKey::DrainSyncOutbox,
        after: Duration::ZERO,
    });
    assert_eq!(
        operation.next(page),
        Ok(Next::Call(IoCall::Effect(Box::new(arm))))
    );
    let armed = Event::Task(TaskEvent::TimerScheduled {
        key: TaskKey::DrainSyncOutbox,
        after: Duration::ZERO,
    });
    assert_eq!(
        operation.next(IoResult::Event(Box::new(armed))),
        Ok(Next::Done(()))
    );
}

#[test]
fn restore_skips_empty() {
    let mut operation = OutboxTimerOperation::new();
    operation.first().unwrap();
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert_eq!(operation.next(page), Ok(Next::Done(())));
}
