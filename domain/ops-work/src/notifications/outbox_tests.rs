//! Tests outbox draining: remote and local delivery, failures, caps and malformed rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::locations::node_id;
use crate::tests::notifications::{record, user};
use aruna_core::calls::ChildOutcome;
use aruna_core::operation::TransactionMode;
use aruna_core::storage_entries::outbox_write_entry;
use aruna_core::structs::execution::notification::{NotificationClass, NotificationKind};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::user::id::UserId;
use ulid::Ulid;

const NOW_MS: u64 = 1_700_000_000_000;

fn outbox_row(record: NotificationRecord) -> (Key, Value) {
    let outbox = NotificationOutboxRecord {
        outbox_id: Ulid::from_parts(NOW_MS - 1_000, 1),
        record,
    };
    let (_, key, value) = outbox_write_entry(&outbox).expect("row encodes");
    (key, value)
}

/// A realm config whose only holder is `holder`.
fn config_bytes(holder: NodeId) -> (RealmId, Value) {
    let realm_id = user(1, 2).realm_id;
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(holder, RealmNodeKind::Server);
    let actor = Actor {
        node_id: holder,
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    (
        realm_id,
        Value::from(config.to_bytes(&actor).expect("config encodes")),
    )
}

fn scan(after: Option<Key>, limit: usize) -> Turn {
    Ok(Next::Call(IoCall::Page {
        space: NOTIFICATION_OUTBOX_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after,
        limit,
    }))
}

fn rows(rows: Vec<(Key, Value)>) -> IoResult {
    IoResult::Page { rows, next: None }
}

fn delete_call(key: Key) -> Turn {
    let delete = StorageEffect::BatchDelete {
        deletes: vec![(NOTIFICATION_OUTBOX_KEYSPACE, key)],
        txn_id: None,
    };
    Ok(Next::Call(IoCall::from(Effect::Storage(delete))))
}

fn delete_result() -> IoResult {
    IoResult::Event(Box::new(Event::Storage(StorageEvent::BatchDeleteResult {
        entries: Vec::new(),
    })))
}

fn head(values: Vec<(Key, Value)>) -> IoResult {
    IoResult::Event(Box::new(Event::Storage(StorageEvent::IterResult {
        values,
        next_start_after: None,
    })))
}

fn answer(message: NotificationTransportMessage) -> IoResult {
    IoResult::Event(Box::new(Event::Net(NetEvent::Notification(Ok(Box::new(
        message,
    ))))))
}

/// Reads one page with one remote row and its realm config, up to the remote delivery.
fn at_remote(holder: NodeId) -> (DrainOutboxOperation, Key) {
    let notice = record(user(1, 2), NotificationClass::Direct, NOW_MS);
    let (key, value) = outbox_row(notice.clone());
    let (realm_id, config) = config_bytes(holder);
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), NOW_MS);
    assert_eq!(operation.first(), scan(None, OUTBOX_BATCH_SIZE + 1));
    let config_key = Key::from(realm_id.as_bytes().to_vec());
    assert_eq!(
        operation.next(rows(vec![(key.clone(), value)])),
        Ok(Next::Call(IoCall::Read(vec![(
            REALM_CONFIG_KEYSPACE,
            config_key
        )])))
    );
    let request = NotificationRequest {
        node: holder,
        message: NotificationTransportMessage::DeliverBatch {
            records: vec![notice],
        },
    };
    assert_eq!(
        operation.next(IoResult::Values(vec![Some(config)])),
        Ok(Next::Call(IoCall::from(Effect::Net(
            NetEffect::Notification(Box::new(request))
        ))))
    );
    (operation, key)
}

#[test]
fn remote_success_calls() {
    let (mut operation, key) = at_remote(node_id(2));
    let ack = answer(NotificationTransportMessage::DeliverAck { written: 1 });
    assert_eq!(operation.next(ack), delete_call(key));
    assert_eq!(operation.next(delete_result()), Ok(Next::Call(head_call())));
    assert_eq!(operation.next(head(Vec::new())), Ok(Next::Done(None)));
    assert_eq!(operation.transaction(), TransactionMode::Separate);
}

/// A failed delete keeps the rows, goes on with the run and asks for a retry.
#[test]
fn delete_failure_continues() {
    let (mut operation, _) = at_remote(node_id(2));
    let ack = answer(NotificationTransportMessage::DeliverAck { written: 1 });
    operation.next(ack).unwrap();
    let failed = IoResult::Event(Box::new(Event::Storage(StorageEvent::Error {
        error: aruna_core::errors::StorageError::Timeout,
    })));
    assert_eq!(
        operation.next(failed),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

/// A failed local upsert keeps the rows and asks for a retry; the run goes on.
#[test]
fn local_failure_retries() {
    let local = node_id(1);
    let (key, value) = outbox_row(record(user(1, 2), NotificationClass::Direct, NOW_MS));
    let (_, config) = config_bytes(local);
    let mut operation = DrainOutboxOperation::new(Some(local), NOW_MS);
    operation.first().unwrap();
    operation.next(rows(vec![(key, value)])).unwrap();
    assert!(matches!(
        operation.next(IoResult::Values(vec![Some(config)])),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let failed = Err::<InboxWriteOutcome, _>(InboxError::Conflict);
    let failed = IoResult::Child(ChildOutcome::new(failed));
    assert_eq!(
        operation.next(failed),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

/// A full inbox keeps only its own rows; the other recipient's notices go on.
#[test]
fn full_inbox_isolated() {
    let capped = record(user(1, 2), NotificationClass::Transient, NOW_MS);
    let other = record(user(1, 3), NotificationClass::Transient, NOW_MS);
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), NOW_MS);
    operation.page.local = vec![
        (Key::from(vec![1]), capped.clone()),
        (Key::from(vec![2]), other.clone()),
    ];
    let upsert = operation.upsert_local();
    assert!(matches!(upsert, Ok(Next::Call(IoCall::Child(_)))));
    let full = Err::<InboxWriteOutcome, _>(InboxError::TransientCap(capped.recipient));
    let upsert = operation.next(IoResult::Child(ChildOutcome::new(full)));
    assert!(matches!(upsert, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.page.local, vec![(Key::from(vec![2]), other)]);
    let stored = Ok::<_, InboxError>(InboxWriteOutcome::default());
    assert_eq!(
        operation.next(IoResult::Child(ChildOutcome::new(stored))),
        delete_call(Key::from(vec![2]))
    );
    assert_eq!(
        operation.next(delete_result()),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

fn deletes(keys: Vec<Key>) -> Turn {
    let space = || NOTIFICATION_OUTBOX_KEYSPACE;
    let delete = StorageEffect::BatchDelete {
        deletes: keys.into_iter().map(|key| (space(), key)).collect(),
        txn_id: None,
    };
    Ok(Next::Call(IoCall::from(Effect::Storage(delete))))
}

/// A drain that holds the realm config of `user(1, 2)` with this node as its holder.
fn local_drain() -> DrainOutboxOperation {
    let local = node_id(1);
    let (realm_id, config) = config_bytes(local);
    let config = RealmConfigDocument::from_bytes(&config).expect("config decodes");
    let mut operation = DrainOutboxOperation::new(Some(local), NOW_MS);
    operation.configs.insert(realm_id, Some(config));
    operation
}

/// One page with more transient notices for one recipient than its inbox keeps.
#[test]
fn transient_cap_progresses() {
    let mut operation = local_drain();
    let notice = record(user(1, 2), NotificationClass::Transient, NOW_MS);
    let keys: Vec<Key> = (0..=TRANSIENT_USER_CAP)
        .map(|at| Key::from((at as u32).to_be_bytes().to_vec()))
        .collect();
    operation.page.records = (keys.iter().enumerate())
        .map(|(at, key)| {
            let outbox = NotificationOutboxRecord {
                outbox_id: Ulid::from_parts(NOW_MS - 1_000, at as u128),
                record: notice.clone(),
            };
            (key.clone(), outbox)
        })
        .collect();
    assert!(matches!(
        operation.group(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(operation.page.local.len(), TRANSIENT_USER_CAP);
    assert!(operation.retry);
    // The first 500 commit and leave, the last stays queued for the next run.
    let stored = Ok::<_, InboxError>(InboxWriteOutcome::default());
    assert_eq!(
        operation.next(IoResult::Child(ChildOutcome::new(stored))),
        deletes(keys[..TRANSIENT_USER_CAP].to_vec())
    );
    assert_eq!(
        operation.next(delete_result()),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

/// A full inbox halves the recipient's transient rows and keeps its direct ones.
#[test]
fn capped_direct_commits() {
    let recipient = user(1, 2);
    let transient = record(recipient, NotificationClass::Transient, NOW_MS);
    let direct = record(recipient, NotificationClass::Direct, NOW_MS);
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), NOW_MS);
    operation.page.local = vec![
        (Key::from(vec![1]), transient.clone()),
        (Key::from(vec![2]), direct.clone()),
        (Key::from(vec![3]), transient.clone()),
    ];
    operation.upsert_local().unwrap();
    let full = || {
        let full = Err::<InboxWriteOutcome, _>(InboxError::TransientCap(recipient));
        IoResult::Child(ChildOutcome::new(full))
    };
    assert!(matches!(
        operation.next(full()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let halved = vec![
        (Key::from(vec![1]), transient),
        (Key::from(vec![2]), direct.clone()),
    ];
    assert_eq!(operation.page.local, halved);
    assert!(matches!(
        operation.next(full()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(operation.page.local, vec![(Key::from(vec![2]), direct)]);
    let stored = Ok::<_, InboxError>(InboxWriteOutcome::default());
    assert_eq!(
        operation.next(IoResult::Child(ChildOutcome::new(stored))),
        delete_call(Key::from(vec![2]))
    );
}

/// A new page reads its realm configs again instead of a config an earlier page read.
#[test]
fn page_rereads_configs() {
    let mut operation = local_drain();
    let (key, value) = outbox_row(record(user(1, 2), NotificationClass::Direct, NOW_MS));
    let realm_id = user(1, 2).realm_id;
    operation.first().unwrap();
    assert_eq!(
        operation.next(rows(vec![(key, value)])),
        Ok(Next::Call(IoCall::Read(vec![(
            REALM_CONFIG_KEYSPACE,
            Key::from(realm_id.as_bytes().to_vec())
        )])))
    );
}

/// An upload notice for `recipient`, which queues a webhook job.
fn upload(recipient: UserId) -> NotificationRecord {
    let mut notice = record(recipient, NotificationClass::Direct, NOW_MS);
    notice.kind = NotificationKind::ShareUpload {
        share_id: Ulid::from_parts(4, 4),
        node_id: node_id(3),
        group_id: Ulid::from_parts(5, 5),
        bucket: "inbox".to_string(),
        key: "a.csv".to_string(),
        size_bytes: 9,
    };
    notice
}

/// Each realm's held notices queue against that realm's own config.
#[test]
fn realms_queue_apart() {
    let local = node_id(1);
    let (first, second) = (upload(user(1, 2)), upload(user(2, 2)));
    let mut placed = RealmConfigDocument::new(first.recipient.realm_id, Vec::new(), 3);
    placed.seed_default_placement();
    placed.seed_job_control(local, 0);
    let unplaced = RealmConfigDocument::new(second.recipient.realm_id, Vec::new(), 3);
    let mut operation = DrainOutboxOperation::new(Some(local), NOW_MS);
    let configs = [(&first, &placed), (&second, &unplaced)];
    for (notice, config) in configs {
        let realm_id = notice.recipient.realm_id;
        operation.configs.insert(realm_id, Some(config.clone()));
    }
    let queue = |(notice, config): (&NotificationRecord, &RealmConfigDocument)| -> Turn {
        let held = std::slice::from_ref(notice);
        let enqueue = EnqueueDeliveriesOperation::new(local, Some(config), held, NOW_MS);
        Ok(Next::Call(IoCall::child(enqueue)))
    };
    let held = vec![second.clone(), first.clone()];
    assert_eq!(operation.run_enqueue(held), queue(configs[0]));
    let queued = Ok::<_, EnqueueError>(());
    let turn = operation.next(IoResult::Child(ChildOutcome::new(queued)));
    assert_eq!(turn, queue(configs[1]));
    // The second realm has no job placement, so the local rows stay for the next run.
    let failed = Err::<(), _>(EnqueueError::Submit {
        channel: "webhook",
        reason: "unplaced".to_string(),
    });
    assert_eq!(
        operation.next(IoResult::Child(ChildOutcome::new(failed))),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

#[test]
fn rejected_holder_retries() {
    let (mut operation, _) = at_remote(node_id(2));
    let reject = answer(NotificationTransportMessage::Reject(
        "not the holder".to_string(),
    ));
    assert_eq!(
        operation.next(reject),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

fn deliver_call(holder: NodeId, records: Vec<NotificationRecord>) -> Turn {
    let message = NotificationTransportMessage::DeliverBatch { records };
    let request = NotificationRequest {
        node: holder,
        message,
    };
    let effect = Effect::Net(NetEffect::Notification(Box::new(request)));
    Ok(Next::Call(IoCall::from(effect)))
}

/// Drains `rows` at `now_ms` up to the first delivery to the only holder.
fn remote_drain(now_ms: u64, holder: NodeId, rows: Vec<(Key, Value)>) -> DrainOutboxOperation {
    let (_, config) = config_bytes(holder);
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), now_ms);
    operation.first().unwrap();
    operation.next(IoResult::Page { rows, next: None }).unwrap();
    assert!(matches!(
        operation.next(IoResult::Values(vec![Some(config)])),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    operation
}

/// A full remote inbox keeps only its transient rows; the direct notices arrive once.
#[test]
fn remote_full_isolated() {
    let holder = node_id(2);
    let full = || {
        answer(NotificationTransportMessage::InboxFull {
            recipient: user(1, 2),
        })
    };
    let transient = record(user(1, 2), NotificationClass::Transient, NOW_MS);
    let direct = record(user(1, 2), NotificationClass::Direct, NOW_MS);
    let other = record(user(1, 3), NotificationClass::Direct, NOW_MS);
    let rows: Vec<(Key, Value)> = [&transient, &direct, &other]
        .into_iter()
        .enumerate()
        .map(|(at, notice)| {
            let outbox = NotificationOutboxRecord {
                outbox_id: Ulid::from_parts(NOW_MS - 1_000, at as u128),
                record: notice.clone(),
            };
            let (_, key, value) = outbox_write_entry(&outbox).expect("row encodes");
            (key, value)
        })
        .collect();
    let keys: Vec<Key> = rows.iter().map(|(key, _)| key.clone()).collect();

    let mut operation = remote_drain(NOW_MS, holder, rows.clone());
    let unaffected = vec![direct, other];
    assert_eq!(
        operation.next(full()),
        deliver_call(holder, unaffected.clone())
    );
    let ack = answer(NotificationTransportMessage::DeliverAck { written: 2 });
    assert_eq!(operation.next(ack), deletes(keys[1..].to_vec()));
    assert_eq!(
        operation.next(delete_result()),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );

    // Later runs carry only the held row, until the inbox frees a slot.
    let later = NOW_MS + DELIVERY_RETRY_AFTER.as_millis() as u64;
    let mut operation = remote_drain(later, holder, rows[..1].to_vec());
    assert_eq!(
        operation.next(full()),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
    let mut operation = remote_drain(later * 2 - NOW_MS, holder, rows[..1].to_vec());
    let ack = answer(NotificationTransportMessage::DeliverAck { written: 1 });
    assert_eq!(operation.next(ack), deletes(keys[..1].to_vec()));
}

/// A full answer for a recipient the batch does not hold is a failed holder.
#[test]
fn stray_full_fails() {
    let (mut operation, _) = at_remote(node_id(2));
    let full = answer(NotificationTransportMessage::InboxFull {
        recipient: user(1, 3),
    });
    assert_eq!(
        operation.next(full),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
    assert!(operation.failed_holders.contains(&node_id(2)));
}

#[test]
fn expired_rows_dropped() {
    let (key, value) = outbox_row(record(user(1, 2), NotificationClass::Direct, NOW_MS));
    let late = NOW_MS + OUTBOX_RETENTION_MS + 10_000;
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), late);
    operation.first().unwrap();
    assert_eq!(
        operation.next(rows(vec![(key.clone(), value)])),
        delete_call(key)
    );
}

#[test]
fn malformed_rows_kept() {
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), NOW_MS);
    operation.first().unwrap();
    let malformed = || (Key::from(vec![1]), Value::from(vec![1, 2, 3]));
    assert_eq!(
        operation.next(rows(vec![malformed()])),
        Ok(Next::Call(head_call()))
    );
    let head = head(vec![
        malformed(),
        (Key::from(vec![2]), Value::from(vec![1])),
    ]);
    assert_eq!(
        operation.next(head),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

#[test]
fn no_transport_retries() {
    let mut operation = DrainOutboxOperation::new(None, NOW_MS);
    assert_eq!(
        operation.first(),
        Ok(Next::Done(Some(DELIVERY_RETRY_AFTER)))
    );
}

#[test]
fn unexpected_results_fail() {
    let mut operation = DrainOutboxOperation::new(Some(node_id(1)), NOW_MS);
    operation.first().unwrap();
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(IoError::Unexpected { .. })
    ));
}

#[test]
fn restore_arms_pending() {
    let row = (Key::from(vec![1]), Value::from(vec![1]));
    let page = |rows| IoResult::Page { rows, next: None };
    let arm = TaskEffect::ShortenTimer {
        key: TaskKey::DrainNotificationOutbox,
        after: Duration::ZERO,
    };
    let mut shorten = RestoreOutboxOperation::shorten(Duration::ZERO);
    assert!(matches!(
        shorten.first(),
        Ok(Next::Call(IoCall::Page { limit: 1, .. }))
    ));
    assert_eq!(
        shorten.next(page(vec![row.clone()])),
        Ok(Next::Call(IoCall::from(Effect::Task(arm))))
    );
    let scheduled = Event::Task(TaskEvent::TimerScheduled {
        key: TaskKey::DrainNotificationOutbox,
        after: Duration::ZERO,
    });
    assert_eq!(
        shorten.next(IoResult::Event(Box::new(scheduled))),
        Ok(Next::Done(true))
    );

    let mut empty = RestoreOutboxOperation::shorten(Duration::ZERO);
    assert_eq!(empty.next(page(Vec::new())), Ok(Next::Done(false)));
    let mut probe = RestoreOutboxOperation::probe();
    assert_eq!(probe.next(page(vec![row])), Ok(Next::Done(true)));
    assert!(probe.next(IoResult::Done).is_err());
}
