//! Tests the result expiry rows on in-memory storage and the sweep's decisions: closing before
//! purging, dropping unpublished intents, and keeping a pinned version for a later pass.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;

use super::*;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[2; 32]).public()
}

fn context() -> (StorageHandle, DriverContext) {
    let storage = MemoryStorage::open();
    let context = DriverContext::storage_only(storage.clone());
    (storage, context)
}

fn intent(query_id: u128) -> ResultIntent {
    ResultIntent {
        state: IntentState::Open,
        group_id: Ulid(3),
        bucket: "results".to_string(),
        key: format!("_query_results/{query_id}.parquet"),
        query_id: Ulid(query_id),
    }
}

async fn row(storage: &StorageHandle, key: Vec<u8>) -> Option<Value> {
    let read = StorageEffect::Read {
        key_space: RESULT_EXPIRY_KEYSPACE.to_string(),
        key: key.into(),
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        other => panic!("unexpected answer {other:?}"),
    }
}

async fn write(storage: &StorageHandle, key: Vec<u8>, value: Vec<u8>) {
    let write = StorageEffect::Write {
        key_space: RESULT_EXPIRY_KEYSPACE.to_string(),
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    let event = storage.send_storage_effect(write).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn unpublished_intents_expire() {
    let (storage, context) = context();
    let open = OpenIntentOperation::new(1_000, intent(7));
    let key = open.key().to_vec();
    drive(open, &context).await.unwrap();
    let again = drive(OpenIntentOperation::new(1_000, intent(7)), &context).await;
    assert_eq!(again, Err(ResultExpiryError::IntentExists));

    // Not yet due: the pass leaves it.
    let early = drive(ExpireResultsOperation::new(999, realm(), node()), &context).await;
    assert_eq!(early.unwrap(), ExpiryOutcome::default());
    assert!(row(&storage, key.clone()).await.is_some());

    let due = drive(
        ExpireResultsOperation::new(1_000, realm(), node()),
        &context,
    )
    .await;
    assert_eq!(due.unwrap().expired, 1);
    assert!(row(&storage, key).await.is_none());
}

#[tokio::test]
async fn closing_records_version() {
    // The close reads the published row in its transaction, so the purge knows the exact version;
    // the intent no longer reads as open, so a late upload's fence fails.
    let (storage, context) = context();
    let open = intent(8);
    let key = ResultIntent::key(1_000, open.query_id);
    let fence = open.fence(key.clone()).unwrap();
    write(&storage, key.clone(), open.to_bytes().unwrap()).await;
    write(
        &storage,
        fence.published_key.clone(),
        Ulid(42).to_bytes().to_vec(),
    )
    .await;

    let close = CloseIntentOperation {
        key: key.clone(),
        intent: None,
    };
    let closed = drive(close, &context).await.unwrap().unwrap();

    assert_eq!(
        closed.state,
        IntentState::Closing {
            version_id: Some(Ulid(42))
        }
    );
    let stored = row(&storage, key).await.unwrap();
    assert_ne!(stored.as_ref(), fence.open.as_slice());
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

/// A sweep waiting for the purge of version 42 of the intent of query 9.
fn purging() -> (ExpireResultsOperation, Vec<u8>) {
    let mut sweep = ExpireResultsOperation::new(2_000, realm(), node());
    let key = ResultIntent::key(1_000, Ulid(9));
    sweep.step = Step::Purge(key.clone());
    (sweep, key)
}

fn query() -> MembershipQuery {
    MembershipQuery {
        key: "_query_results/9.parquet".to_string(),
        version_id: Ulid(42),
    }
}

#[test]
fn pinned_result_kept() {
    // A release pins the result, so the closed intent stays for a later pass.
    let (mut sweep, _) = purging();

    let turn = sweep.next(child(Ok::<_, PurgeVersionsError>(vec![(
        query(),
        PurgeOutcome::Pinned,
    )])));

    assert_eq!(
        turn,
        Ok(Next::Done(ExpiryOutcome {
            kept: 1,
            ..Default::default()
        }))
    );
}

#[test]
fn purged_result_dropped() {
    let (mut sweep, key) = purging();

    let turn = sweep.next(child(Ok::<_, PurgeVersionsError>(vec![(
        query(),
        PurgeOutcome::Purged,
    )])));

    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the row deletes, got {turn:?}")
    };
    assert!(
        deletes
            .iter()
            .any(|(_, deleted)| deleted.as_ref() == key.as_slice())
    );
    let done = sweep.next(IoResult::Done);
    assert_eq!(
        done,
        Ok(Next::Done(ExpiryOutcome {
            expired: 1,
            ..Default::default()
        }))
    );
}

#[test]
fn kept_rows_passed() {
    // A full page of kept rows does not end the pass: it reads on after them, so later due
    // results are reached without a pass that starts over.
    let (mut sweep, _) = purging();
    sweep.outcome.more = true;
    sweep.outcome.kept = EXPIRY_PAGE;
    assert_eq!(sweep.next_intent(), Ok(Next::Call(sweep.pages.call())));
    assert_eq!(sweep.step, Step::Page);
    assert!(!sweep.outcome.more);
}
