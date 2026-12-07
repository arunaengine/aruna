//! Tests the inbox upsert calls for success, redelivery and empty batches.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::notifications::{record, user};

fn notice() -> NotificationRecord {
    record(user(1, 2), NotificationClass::Direct, 1_000)
}

fn inbox_key(record: &NotificationRecord) -> Key {
    notification_inbox_key(
        record.recipient,
        record.created_at_ms,
        record.notification_id,
    )
}

#[test]
fn upsert_success_calls() {
    let record = notice();
    let mut upsert = UpsertInboxOperation::new(vec![record.clone()]);
    assert_eq!(
        upsert.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    let space = NOTIFICATION_INBOX_KEYSPACE;
    assert_eq!(
        upsert.first(),
        Ok(Next::Call(IoCall::Read(vec![(space, inbox_key(&record))])))
    );
    let Ok(Next::Call(IoCall::Write(writes))) = upsert.next(IoResult::Values(vec![None])) else {
        panic!("one write");
    };
    assert_eq!(writes, inbox_write_entries(&record).unwrap());
    let Ok(Next::Done(outcome)) = upsert.next(IoResult::Done) else {
        panic!("done");
    };
    assert_eq!(
        (outcome.written, outcome.recipients),
        (1, vec![record.recipient])
    );
}

#[test]
fn redelivery_writes_nothing() {
    let record = notice();
    let mut upsert = UpsertInboxOperation::new(vec![record.clone()]);
    upsert.first().unwrap();
    let stored = IoResult::Values(vec![Some(Value::from(vec![1]))]);
    let Ok(Next::Done(outcome)) = upsert.next(stored) else {
        panic!("done");
    };
    assert_eq!((outcome.written, outcome.held), (0, vec![record]));
}

#[test]
fn empty_batch_done() {
    let mut upsert = UpsertInboxOperation::new(Vec::new());
    assert_eq!(upsert.first(), Ok(Next::Done(InboxWriteOutcome::default())));
    let mut other = UpsertInboxOperation::new(vec![notice()]);
    other.first().unwrap();
    assert!(other.next(IoResult::Woke).is_err());
}
