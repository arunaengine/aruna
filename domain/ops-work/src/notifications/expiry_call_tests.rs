//! Tests the prune calls: success, future rows, cutoff failures and the restore trace.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::notifications::{record, user};

const NOW_MS: u64 = 400 * 24 * 60 * 60 * 1000;

fn page_call(space: KeySpace, after: Option<Key>) -> Turn {
    Ok(Next::Call(IoCall::Page {
        space,
        prefix: Key::from(Vec::new()),
        after,
        limit: 4,
    }))
}

fn rows(rows: Vec<(Key, Value)>, next: Option<Key>) -> IoResult {
    IoResult::Page { rows, next }
}

fn space(key_space: KeySpace, key: Key) -> (KeySpace, Key) {
    (key_space, key)
}

fn outlived() -> Value {
    Value::from(0u64.to_be_bytes().to_vec())
}

fn pruned(result: Result<(), IoError>) -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

#[test]
fn prune_success_calls() {
    let due = record(user(1, 2), NotificationClass::Direct, 1_000);
    let index = notification_prune_key(&due);
    let direct = notification_inbox_key(due.recipient, 1_000, due.notification_id);
    let transient = notification_inbox_key(
        due.recipient,
        (1_000 + DIRECT_TTL_MS).saturating_sub(TRANSIENT_TTL_MS),
        due.notification_id,
    );
    let mut operation = PruneNotificationsOperation::new(NOW_MS, 4);
    assert_eq!(operation.first(), page_call(PRUNE_INDEX_KEYSPACE, None));
    assert_eq!(
        operation.next(rows(vec![(index.clone(), Value::from(Vec::new()))], None)),
        Ok(Next::Call(IoCall::Read(vec![
            space(NOTIFICATION_INBOX_KEYSPACE, direct.clone()),
            space(NOTIFICATION_INBOX_KEYSPACE, transient),
        ])))
    );
    assert_eq!(
        operation.next(IoResult::Values(vec![Some(Value::from(vec![1])), None])),
        Ok(Next::Call(IoCall::Delete(vec![
            space(PRUNE_INDEX_KEYSPACE, index),
            space(NOTIFICATION_INBOX_KEYSPACE, direct),
        ])))
    );
    assert_eq!(
        operation.next(IoResult::Done),
        page_call(NOTIFICATION_INBOX_KEYSPACE, None)
    );
    assert_eq!(
        operation.next(rows(Vec::new(), None)),
        page_call(NOTIFICATION_CUTOFF_KEYSPACE, None)
    );
    let cutoff = Key::from(b"cutoff".to_vec());
    assert!(matches!(
        operation.next(rows(vec![(cutoff, outlived())], None)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let Ok(Next::Done(outcome)) = operation.next(pruned(Ok(()))) else {
        panic!("prune finishes");
    };
    assert_eq!(outcome.expired, 1);
    assert_eq!(outcome.rearm(), NOTIFICATION_POLL_AFTER);
}

#[test]
fn future_row_stops() {
    let future = record(user(1, 2), NotificationClass::Direct, NOW_MS);
    let mut operation = PruneNotificationsOperation::new(NOW_MS, 4);
    operation.first().unwrap();
    let index = (notification_prune_key(&future), Value::from(Vec::new()));
    assert_eq!(
        operation.next(rows(vec![index], Some(Key::from(vec![9])))),
        page_call(NOTIFICATION_INBOX_KEYSPACE, None)
    );
    operation.next(rows(Vec::new(), None)).unwrap();
    let Ok(Next::Done(outcome)) = operation.next(rows(Vec::new(), None)) else {
        panic!("prune finishes");
    };
    assert_eq!(
        outcome.next_due_after,
        Some(Duration::from_millis(DIRECT_TTL_MS))
    );
    assert_eq!(outcome.rearm(), NOTIFICATION_POLL_AFTER);
}

#[test]
fn cutoff_failure_fails() {
    let mut operation = PruneNotificationsOperation::new(NOW_MS, 4);
    operation.state = PruneState::Cutoff { next: None };
    let failed = pruned(Err(IoError::Storage(StorageError::Timeout)));
    assert_eq!(
        operation.next(failed),
        Err(PruneError::Storage(StorageError::Timeout))
    );
    // A conflict leaves the outlived times to the next sweep.
    let mut operation = PruneNotificationsOperation::new(NOW_MS, 4);
    operation.state = PruneState::Cutoff { next: None };
    assert!(matches!(
        operation.next(pruned(Err(IoError::Conflict))),
        Ok(Next::Done(_))
    ));
    assert_eq!(
        PruneError::from(IoError::Storage(StorageError::Timeout)),
        PruneError::Storage(StorageError::Timeout)
    );
    let mut operation = PruneNotificationsOperation::new(NOW_MS, 4);
    operation.first().unwrap();
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(PruneError::Io(IoError::Unexpected { .. }))
    ));
}

// A deletion that renewed a time the sweep saw expired keeps it.
#[test]
fn renewed_cutoff_kept() {
    let key = Key::from(vec![1]);
    let mut cutoff = CutoffPruneOperation {
        keys: vec![key.clone(), Key::from(vec![2])],
        now_ms: NOW_MS,
        deleting: false,
    };
    assert_eq!(
        cutoff.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    assert!(matches!(cutoff.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 2));
    let renewed = Value::from(NOW_MS.to_be_bytes().to_vec());
    assert_eq!(
        cutoff.next(IoResult::Values(vec![Some(outlived()), Some(renewed)])),
        Ok(Next::Call(IoCall::Delete(vec![space(
            NOTIFICATION_CUTOFF_KEYSPACE,
            key
        )])))
    );
    assert_eq!(cutoff.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn restore_trace() {
    let mut operation = RestorePruneOperation::new(NOW_MS);
    let malformed = (Key::from(vec![1, 2]), Value::from(Vec::new()));
    let arm = |after| {
        Ok(Next::Call(IoCall::from(Effect::Task(
            TaskEffect::ShortenTimer {
                key: TaskKey::PruneNotifications,
                after,
            },
        ))))
    };
    let rows = |rows| IoResult::Page { rows, next: None };
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Page { limit: 1, .. }))
    ));
    assert_eq!(
        operation.next(rows(vec![malformed.clone()])),
        Ok(Next::Call(IoCall::Delete(vec![space(
            PRUNE_INDEX_KEYSPACE,
            malformed.0
        )])))
    );
    assert_eq!(operation.next(IoResult::Done), arm(Duration::ZERO));
    let scheduled = Event::Task(TaskEvent::TimerScheduled {
        key: TaskKey::PruneNotifications,
        after: Duration::ZERO,
    });
    assert_eq!(
        operation.next(IoResult::Event(Box::new(scheduled))),
        Ok(Next::Done(()))
    );

    let mut empty = RestorePruneOperation::new(NOW_MS);
    assert_eq!(empty.next(rows(Vec::new())), arm(NOTIFICATION_POLL_AFTER));
    let failed = Event::Task(TaskEvent::Error {
        key: None,
        message: "closed".to_string(),
    });
    assert!(empty.next(IoResult::Event(Box::new(failed))).is_err());
}
