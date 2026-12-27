//! Tests the holder read as calls: pages that hidden watch notices do not use up, the unread
//! cap, and marking in chunks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::notifications::watch::paths::WatchAuthorizationDenial;
use crate::tests::notifications::{record, user};
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::structs::execution::notification::notification_inbox_key;
use aruna_core::structs::execution::notification_watch::WatchAuthorizationBinding;
use aruna_core::types::Value;

fn recipient() -> UserId {
    user(1, 2)
}

fn notice(at: u64) -> NotificationRecord {
    record(recipient(), NotificationClass::Direct, at)
}

/// A transient watch notice, which shows only while its watch is authorized.
fn watched(at: u64) -> NotificationRecord {
    let mut notice = record(recipient(), NotificationClass::Transient, at);
    notice.kind = NotificationKind::MetadataCreated {
        path: "meta/group/dataset".to_string(),
        group_id: Ulid::from_parts(5, 5),
        document_id: Ulid::from_parts(6, 6),
        actor_user_id: recipient(),
    };
    notice.watch_authorization = Some(WatchAuthorizationBinding::default());
    notice
}

fn page(records: Vec<NotificationRecord>, next: Option<&[u8]>) -> IoResult {
    let output = ListNotificationsOutput {
        records,
        next_cursor: next.map(<[u8]>::to_vec),
    };
    IoResult::Child(ChildOutcome::new(Ok::<_, ListNotificationsError>(output)))
}

fn verdict(authorization: WatchAuthorization) -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, WatchCheckError>(authorization)))
}

fn denied() -> WatchAuthorization {
    WatchAuthorization::Denied(WatchAuthorizationDenial::PermissionDenied)
}

/// A hidden watch notice does not use up the page: the next page fills it.
#[test]
fn hidden_rows_refill() {
    let read = HolderRead::List {
        cursor: None,
        limit: 2,
    };
    let mut list = HolderReadOperation::new(recipient(), read);
    assert!(matches!(list.first(), Ok(Next::Call(IoCall::Child(_)))));
    let (newest, oldest) = (notice(30), notice(10));
    let first = page(vec![newest.clone(), watched(20)], Some(b"c1"));
    assert!(matches!(list.next(first), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(list.state, HolderState::Check);
    assert!(matches!(
        list.next(verdict(denied())),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(list.state, HolderState::Page);
    let Ok(Next::Done(HolderAnswer::Listed {
        records,
        next_cursor,
    })) = list.next(page(vec![oldest.clone()], None))
    else {
        panic!("the second page fills the list");
    };
    assert_eq!(records, vec![newest, oldest]);
    assert_eq!(next_cursor, None);
}

/// Read and hidden notices are not counted; an unavailable check fails the read.
#[test]
fn unread_counts_visible() {
    let mut unread = HolderReadOperation::new(recipient(), HolderRead::Unread);
    unread.first().unwrap();
    let mut read = notice(40);
    read.read_at_ms = Some(41);
    unread
        .next(page(vec![read, notice(30), watched(20)], None))
        .unwrap();
    assert_eq!(
        unread.next(verdict(WatchAuthorization::Authorized)),
        Ok(Next::Done(HolderAnswer::Unread {
            count: 2,
            capped: false
        }))
    );

    let mut failing = HolderReadOperation::new(recipient(), HolderRead::Unread);
    failing.first().unwrap();
    failing.next(page(vec![watched(20)], None)).unwrap();
    let down = WatchAuthorization::Unavailable("down".to_string());
    assert_eq!(
        failing.next(verdict(down)),
        Err(HolderReadError::Unavailable("down".to_string()))
    );
}

/// Marking reads full pages, marks the named visible records, and sums the marks.
#[test]
fn marks_named_records() {
    let named = notice(30);
    let read = HolderRead::Mark {
        ids: vec![named.notification_id],
        up_to_ms: None,
        now_ms: 99,
    };
    let mut mark = HolderReadOperation::new(recipient(), read);
    mark.first().unwrap();
    let marking = mark.next(page(vec![named, notice(20)], None));
    assert!(matches!(marking, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(mark.state, HolderState::Mark);
    let done = MarkReadOutput { marked: 1 };
    let done = IoResult::Child(ChildOutcome::new(Ok::<_, MarkReadError>(done)));
    assert_eq!(mark.next(done), Ok(Next::Done(HolderAnswer::Marked(1))));

    let too_many = HolderRead::Mark {
        ids: vec![Ulid::nil(); MARK_MAX_IDS + 1],
        up_to_ms: None,
        now_ms: 99,
    };
    let mut refused = HolderReadOperation::new(recipient(), too_many);
    assert_eq!(refused.first(), Err(HolderReadError::TooManyIds));
    let nothing = HolderRead::Mark {
        ids: Vec::new(),
        up_to_ms: None,
        now_ms: 99,
    };
    let mut idle = HolderReadOperation::new(recipient(), nothing);
    assert_eq!(idle.first(), Ok(Next::Done(HolderAnswer::Marked(0))));
}

#[test]
fn unexpected_results_fail() {
    let mut list = HolderReadOperation::new(recipient(), HolderRead::Unread);
    list.first().unwrap();
    assert!(matches!(
        list.next(IoResult::Done),
        Err(HolderReadError::Io(IoError::Unexpected { .. }))
    ));
}

/// A transaction conflict while marking backs off and retries instead of failing the call.
#[test]
fn mark_retries_conflict() {
    let named = notice(30);
    let read = HolderRead::Mark {
        ids: vec![named.notification_id],
        up_to_ms: None,
        now_ms: 99,
    };
    let mut mark = HolderReadOperation::new(recipient(), read);
    mark.first().unwrap();
    let marking = mark.next(page(vec![named.clone()], None));
    let Ok(Next::Call(IoCall::Child(mut marking))) = marking else {
        panic!("a mark child");
    };

    // Each page is a transaction of its own, which the marking runs as a child.
    let Some(Effect::SubOperation(mut sub)) = marking.start().pop() else {
        panic!("a retrying page");
    };
    let effects = sub.start();
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction {
            read: false
        })]
    ));
    let first = Ulid::from_parts(1, 1);
    let effects = sub.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: first,
    }));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::Iter { txn_id: Some(id), .. })] if *id == first
    ));
    let effects = sub.step(Event::Storage(StorageEvent::Error {
        error: StorageError::TransactionConflict,
    }));
    assert!(!sub.is_complete());
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::Delay(_)))
    );

    let effects = sub.step(Event::Delayed);
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction {
            read: false
        })]
    ));
    let second = Ulid::from_parts(2, 2);
    sub.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: second,
    }));
    let key = notification_inbox_key(named.recipient, named.created_at_ms, named.notification_id);
    let bytes = Value::from(named.to_bytes().unwrap());
    let effects = sub.step(Event::Storage(StorageEvent::IterResult {
        values: vec![(key, bytes)],
        next_start_after: None,
    }));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::BatchWrite { txn_id: Some(id), .. })] if *id == second
    ));
    let effects = sub.step(Event::Storage(StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    }));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::CommitTransaction { txn_id })] if *txn_id == second
    ));
    sub.step(Event::Storage(StorageEvent::TransactionCommitted {
        txn_id: second,
        sequence: 1,
    }));
    assert!(sub.is_complete());
    marking.step(sub.finalize());
    assert!(marking.is_complete());
    let Event::Child(outcome) = marking.finalize() else {
        panic!("a child outcome");
    };
    assert_eq!(
        outcome.take::<MarkReadOutput, MarkReadError>(),
        Some(Ok(MarkReadOutput { marked: 1 }))
    );
}

/// Marking skips unrelated and already-read watch notices, while still checking targeted ones.
#[test]
fn unrelated_watch_skipped() {
    let other = watched(40);
    let mut read = watched(30);
    read.read_at_ms = Some(31);
    let named = notice(20);

    let by_id = HolderRead::Mark {
        ids: vec![named.notification_id],
        up_to_ms: None,
        now_ms: 99,
    };
    let mut mark = HolderReadOperation::new(recipient(), by_id);
    mark.first().unwrap();
    let step = mark.next(page(vec![other.clone(), read.clone(), named.clone()], None));
    assert!(matches!(step, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(mark.state, HolderState::Mark);
    let done = IoResult::Child(ChildOutcome::new(Ok::<_, MarkReadError>(MarkReadOutput {
        marked: 1,
    })));
    assert_eq!(mark.next(done), Ok(Next::Done(HolderAnswer::Marked(1))));

    let by_time = HolderRead::Mark {
        ids: Vec::new(),
        up_to_ms: Some(30),
        now_ms: 99,
    };
    let mut mark = HolderReadOperation::new(recipient(), by_time);
    mark.first().unwrap();
    let step = mark.next(page(vec![other.clone(), read, named], None));
    assert!(matches!(step, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(mark.state, HolderState::Mark);

    let target = HolderRead::Mark {
        ids: vec![other.notification_id],
        up_to_ms: None,
        now_ms: 99,
    };
    let mut mark = HolderReadOperation::new(recipient(), target);
    mark.first().unwrap();
    let step = mark.next(page(vec![other], None));
    assert!(matches!(step, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(mark.state, HolderState::Check);
    assert_eq!(
        mark.next(verdict(denied())),
        Ok(Next::Done(HolderAnswer::Marked(0)))
    );
}
