//! Tests the result expiry state machines step by step: opening an intent, closing before
//! purging, dropping unpublished intents, one page per run, and the cursor past kept rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;

use super::*;

fn ids() -> (RealmId, NodeId) {
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    (RealmId::from_bytes([1; 32]), node)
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

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn page(keys: &[Vec<u8>], next: Option<Vec<u8>>) -> IoResult {
    let rows = keys
        .iter()
        .map(|key| (Key::from(key.clone()), Value::from(vec![1])));
    IoResult::Page {
        rows: rows.collect(),
        next: next.map(Key::from),
    }
}

#[test]
fn intents_open_once() {
    // An intent that exists already is never overwritten by a second query of the same id.
    let mut open = OpenIntentOperation::new(1_000, intent(7));
    assert!(matches!(open.first(), Ok(Next::Call(IoCall::Read(_)))));
    let taken = open.next(IoResult::Values(vec![Some(vec![1].into())]));
    assert_eq!(taken, Err(ResultExpiryError::IntentExists));

    let mut open = OpenIntentOperation::new(1_000, intent(7));
    open.first().unwrap();
    let Ok(Next::Call(IoCall::Write(rows))) = open.next(IoResult::Values(vec![None])) else {
        panic!("expected the intent write")
    };
    assert_eq!(
        rows[0].1.as_ref(),
        ResultIntent::key(1_000, Ulid(7)).as_slice()
    );
    assert_eq!(open.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn closing_records_version() {
    // The close reads the published row in its transaction, so the purge knows the exact version;
    // the intent no longer reads as open, so a late upload's fence fails.
    let open = intent(8);
    let key = ResultIntent::key(1_000, open.query_id);
    let fence = open.fence(key.clone()).unwrap();
    let mut close = CloseIntentOperation {
        key: key.clone(),
        intent: None,
    };
    assert!(matches!(close.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 2));

    let stored = vec![
        Some(open.to_bytes().unwrap().into()),
        Some(Ulid(42).to_bytes().to_vec().into()),
    ];
    let Ok(Next::Call(IoCall::Write(rows))) = close.next(IoResult::Values(stored)) else {
        panic!("expected the closing write")
    };
    assert_ne!(rows[0].2.as_ref(), fence.open.as_slice());
    let Ok(Next::Done(Some(closed))) = close.next(IoResult::Done) else {
        panic!("expected the closed intent")
    };
    assert_eq!(
        closed.state,
        IntentState::Closing {
            version_id: Some(Ulid(42))
        }
    );
}

#[test]
fn unpublished_intents_expire() {
    // A due intent that published nothing only drops its rows; a later one ends the page and
    // the next run starts over.
    let due = ResultIntent::key(1_000, Ulid(7));
    let later = ResultIntent::key(5_000, Ulid(8));
    let mut sweep = ExpireResultsOperation::new(2_000, ids(), None);
    assert!(matches!(
        sweep.first(),
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));

    let turn = sweep.next(page(&[due.clone(), later], Some(vec![9])));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let closed = ResultIntent {
        state: IntentState::Closing { version_id: None },
        ..intent(7)
    };
    let turn = sweep.next(child(Ok::<_, ResultExpiryError>(Some(closed))));
    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the row deletes, got {turn:?}")
    };
    assert!(
        deletes
            .iter()
            .any(|(_, key)| key.as_ref() == due.as_slice())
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
fn full_pages_continue() {
    // A page of only due rows hands its cursor on, so the next run reads past the rows this one
    // kept instead of meeting them again.
    let due = ResultIntent::key(1_000, Ulid(7));
    let published = ResultIntent::published_key(&due);
    let mut sweep = ExpireResultsOperation::new(2_000, ids(), None);
    sweep.first().unwrap();
    sweep
        .next(page(
            &[due.clone(), published.clone()],
            Some(published.clone()),
        ))
        .unwrap();
    let pinned = ResultIntent {
        state: IntentState::Closing {
            version_id: Some(Ulid(42)),
        },
        ..intent(7)
    };
    sweep
        .next(child(Ok::<_, ResultExpiryError>(Some(pinned))))
        .unwrap();
    let info = None::<BucketInfo>;
    let bucket = child(info.ok_or(GetBucketError::NotFound));
    let turn = sweep.next(bucket);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Delete(_)))));
    let Ok(Next::Done(outcome)) = sweep.next(IoResult::Done) else {
        panic!("expected the page outcome")
    };
    assert!(outcome.more);
    assert_eq!(outcome.next, Some(published.clone()));

    let mut resumed = ExpireResultsOperation::new(2_000, ids(), outcome.next);
    let Ok(Next::Call(IoCall::Page { after, .. })) = resumed.first() else {
        panic!("expected a page read")
    };
    assert_eq!(after.as_deref(), Some(published.as_slice()));
}

/// A sweep waiting for the purge of version 42 of the intent of query 9.
fn purging() -> (ExpireResultsOperation, Vec<u8>) {
    let mut sweep = ExpireResultsOperation::new(2_000, ids(), None);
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
