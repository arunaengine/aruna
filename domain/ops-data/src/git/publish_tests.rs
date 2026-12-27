//! Tests publishing Git records call by call.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::identity::realm::RealmConfigDocument;

use super::super::testing::{auth, child, dataset, node, realm};
use super::*;
use ulid::Ulid;

fn config() -> RealmConfigDocument {
    RealmConfigDocument::new(realm(), Vec::new(), 3)
}

fn unlock() -> GitChange {
    GitChange::Unlock {
        id: Ulid::from_bytes([3; 16]),
    }
}

fn publishing(node_id: Option<NodeId>) -> PublishRecordOperation {
    let extras = (None, Vec::new());
    PublishRecordOperation::new(node_id, &dataset(), auth().user_id, unlock(), extras)
}

// A node without a network identity cannot say that it holds the document.
#[test]
fn holders_need_node() {
    let mut holders = HoldersOperation::new(None, &dataset());
    assert_eq!(holders.first(), Err(GitError::Unavailable));
}

// A node outside the document's holders is told so.
#[test]
fn outsider_not_holder() {
    let mut holders = HoldersOperation::new(Some(node(9)), &dataset());
    holders.first().unwrap();
    let answer = holders.next(child(Ok::<_, GetConfigError>(config())));
    assert_eq!(answer, Err(GitError::NotHolder));
}

// An unreadable realm config leaves the store unavailable.
#[test]
fn missing_config_unavailable() {
    let mut publish = publishing(Some(node(1)));
    publish.first().unwrap();
    let missing = Err::<RealmConfigDocument, _>(GetConfigError::DocumentNotFound);
    assert_eq!(publish.next(child(missing)), Err(GitError::Unavailable));
}

// The time on a record is the runner's stamp, and a full history refuses a new record.
#[test]
fn full_history_refuses() {
    let mut publish = publishing(Some(node(1)));
    publish.stamp(42);
    assert_eq!(publish.now_ms, 42);
    publish.step = PublishStep::Scan;
    publish.config = Some(config());
    let record = |seed: u128| GitRecord {
        event_id: Ulid::from(seed),
        realm_id: realm(),
        group_id: dataset().group_id,
        document_id: dataset().document_id,
        placement: dataset().placement,
        user_id: auth().user_id,
        node_id: node(1),
        occurred_at_ms: 1,
        change: unlock(),
    };
    let full: Vec<_> = (0..MAX_RECORDS as u128).map(record).collect();
    let answer = publish.next(child(Ok::<_, GitError>(full)));
    assert_eq!(answer, Err(GitError::Full));
}

// On a slow clock an unlock still sorts after the lock it releases, but keeps its own time.
#[test]
fn unlock_follows_lock() {
    let mut publish = publishing(Some(node(1)));
    publish.seed(7);
    publish.stamp(10);
    publish.config = Some(config());
    let lock = GitChange::Lock {
        id: Ulid::from_bytes([3; 16]),
        path: "a.bin".into(),
    };
    let mut claim = super::super::testing::record(1, lock);
    claim.event_id = Ulid::from_parts(11, u128::MAX >> 48);
    publish.build(std::slice::from_ref(&claim)).unwrap();
    let unlock = publish.record.clone().unwrap();
    assert_eq!(unlock.occurred_at_ms, 10);
    assert_eq!(
        publish.mint.mint(10).timestamp_ms(),
        10,
        "ids of the outbox"
    );
    let state = super::super::state::reduce(&[unlock, claim], &Default::default()).0;
    assert!(state.locks.is_empty());
}

// A stored record makes later refreshes project again before replication is woken.
#[test]
fn stored_record_noted() {
    let mut publish = publishing(Some(node(1)));
    publish.step = PublishStep::Commit;
    let Ok(Next::Call(IoCall::Effect(effect))) = publish.next(child(Ok::<(), GitError>(()))) else {
        panic!("expected the store call");
    };
    let aruna_core::effects::Effect::Git(call) = *effect else {
        panic!("expected a Git call");
    };
    let expected = aruna_core::git::GitCall::RecordStored {
        document_id: dataset().document_id,
        forget: true,
    };
    assert_eq!(*call, expected);
}
