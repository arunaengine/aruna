//! Tests that the calls of a set go out joined and that each member gets its own answer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::effects::{IterStart, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use byteview::ByteView;
use tempfile::tempdir;
use tokio::task::JoinSet;

use super::handle::StorageHandle;
use super::joined::JoinedCalls;
use super::memory::MemoryStorage;
use super::tests::{every_kind, open_kind};

const ROWS: &str = "joined_rows";

fn key(member: u8, row: u8) -> ByteView {
    ByteView::from(vec![member, row])
}

fn read(member: u8) -> StorageEffect {
    let reads = vec![(ROWS, key(member, 0)), (ROWS, key(member, 9))];
    StorageEffect::BatchRead {
        reads,
        txn_id: None,
    }
}

fn page(member: u8, start: Option<IterStart>) -> StorageEffect {
    StorageEffect::Iter {
        key_space: ROWS,
        prefix: Some(ByteView::from(vec![member])),
        start,
        limit: 1,
        txn_id: None,
    }
}

fn last(member: u8) -> StorageEffect {
    StorageEffect::Last {
        key_space: ROWS,
        prefix: Some(ByteView::from(vec![member])),
        txn_id: None,
    }
}

fn write(member: u8, row: u8) -> StorageEffect {
    StorageEffect::BatchWrite {
        writes: vec![(ROWS, key(member, row), key(member, row))],
        txn_id: None,
    }
}

fn delete(member: u8, row: u8) -> StorageEffect {
    StorageEffect::BatchDelete {
        deletes: vec![(ROWS, key(member, row))],
        txn_id: None,
    }
}

/// Asks `effects` at the same time as members of one set. Answers them in their order, with the
/// number of calls that waited before the first answer.
async fn ask_set(
    handle: &StorageHandle,
    effects: Vec<StorageEffect>,
) -> (Vec<StorageEvent>, usize) {
    let calls = Arc::new(JoinedCalls::default());
    let count = effects.len();
    let mut members = JoinSet::new();
    for (at, effect) in effects.into_iter().enumerate() {
        let (handle, calls) = (handle.clone(), calls.clone());
        members.spawn(async move {
            let ask = calls.scope(handle.send_storage_effect(effect));
            match ask.await {
                Event::Storage(event) => (at, event),
                other => panic!("unexpected event: {other:?}"),
            }
        });
    }
    let mut waiting = Vec::new();
    while waiting.len() < count {
        tokio::task::yield_now().await;
        waiting.extend(calls.take());
    }
    let waited = waiting.len();
    handle.answer_set(waiting).await;
    let mut answers = members.join_all().await;
    answers.sort_by_key(|(at, _)| *at);
    (
        answers.into_iter().map(|(_, event)| event).collect(),
        waited,
    )
}

async fn ask_alone(handle: &StorageHandle, effects: Vec<StorageEffect>) -> Vec<StorageEvent> {
    let mut answers = Vec::new();
    for effect in effects {
        match handle.send_storage_effect(effect).await {
            Event::Storage(event) => answers.push(event),
            other => panic!("unexpected event: {other:?}"),
        }
    }
    answers
}

/// Every joined kind for more members than one reading thread takes.
fn mixed_reads() -> Vec<StorageEffect> {
    (0..100u8)
        .flat_map(|member| {
            let after = IterStart::After(key(member, 0));
            [
                read(member),
                page(member, None),
                page(member, Some(after)),
                last(member),
            ]
        })
        .collect()
}

// Each member hears what it would hear alone, on every database and on the memory store.
#[tokio::test]
async fn members_hear_theirs() {
    let check = async |handle: StorageHandle| {
        let writes = || -> Vec<_> {
            let rows = |member| (0..member % 4).map(move |row| write(member, row));
            (0..100u8).flat_map(rows).collect()
        };
        let (written, waited) = ask_set(&handle, writes()).await;
        assert_eq!(waited, writes().len());
        assert_eq!(written, ask_alone(&handle, writes()).await);
        let alone = ask_alone(&handle, mixed_reads()).await;
        assert_eq!(ask_set(&handle, mixed_reads()).await.0, alone);
        let deletes = || -> Vec<_> { (0..50u8).map(|member| delete(member, 1)).collect() };
        let (deleted, _) = ask_set(&handle, deletes()).await;
        assert_eq!(deleted, ask_alone(&handle, deletes()).await);
        let left = ask_alone(&handle, mixed_reads()).await;
        assert_ne!(left, alone);
        assert_eq!(ask_set(&handle, mixed_reads()).await.0, left);
    };
    every_kind(async |kind| {
        let dir = tempdir().unwrap();
        check(open_kind(kind, dir.path())).await;
    })
    .await;
    check(MemoryStorage::open()).await;
}

// The calls of a transaction belong to it alone, so they never wait for a set.
#[tokio::test]
async fn transactions_stay_alone() {
    let handle = MemoryStorage::open();
    let txn_id = handle.begin_write().await;
    let mut row = write(1, 0);
    *row.txn_slot().unwrap() = Some(txn_id);
    let commit = StorageEffect::CommitTransaction { txn_id };
    let calls = Arc::new(JoinedCalls::default());
    let answers = calls.scope(ask_alone(&handle, vec![row, commit])).await;
    assert!(matches!(
        answers.last(),
        Some(StorageEvent::TransactionCommitted { .. })
    ));
    assert!(calls.take().is_empty());
}

// A refused joined change is refused for each member, with the reason.
#[tokio::test]
async fn members_share_failure() {
    let handle = MemoryStorage::open();
    handle.close_writes();
    let effects = vec![write(1, 0), read(1), delete(2, 0)];
    let (answers, _) = ask_set(&handle, effects).await;
    let closed = StorageEvent::Error {
        error: StorageError::Closed,
    };
    assert_eq!(answers[0], closed);
    assert!(matches!(answers[1], StorageEvent::BatchReadResult { .. }));
    assert_eq!(answers[2], closed);
}
