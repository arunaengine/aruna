//! Tests the candidate version purge as calls and results: pinned versions stay, the rest are
//! deleted with the release guards and caller fences, and an unchecked release stops the batch.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::SystemTime;

use aruna_core::calls::{ChildOutcome, IoError};
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BUCKET_RELEASE_KEYSPACE};
use aruna_core::structs::storage::format::Compression;
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::*;
use crate::s3::object::delete::DeleteObjectResult;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn candidate(key: &str, id: u128) -> MembershipQuery {
    MembershipQuery {
        key: key.to_string(),
        version_id: Ulid(id),
    }
}

fn input(candidates: Vec<MembershipQuery>) -> PurgeVersionsInput {
    PurgeVersionsInput {
        realm_id: realm(),
        node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
        bucket: "results".to_string(),
        info: BucketInfo {
            group_id: Ulid::from_bytes([3; 16]),
            created_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::nil(realm()),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        },
        auth: AuthContext::new(UserId::nil(realm()), realm()),
        candidates,
        fences: vec![(BLOB_HEAD_KEYSPACE.to_string(), Key::from(vec![9]), None)],
        table: None,
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn release_guard() -> ReleaseGuards {
    vec![(
        BUCKET_RELEASE_KEYSPACE.to_string(),
        Key::from(vec![1]),
        None,
    )]
}

fn deleted(key: &str) -> BulkDeleteOutcome {
    BulkDeleteOutcome {
        key: key.to_string(),
        requested_version_id: None,
        result: Ok(DeleteObjectResult {
            version_id: Ulid(1),
            delete_marker: false,
        }),
    }
}

/// The bulk delete a turn starts, inspected through its debug form.
fn bulk_debug(turn: &Turn) -> String {
    match turn {
        Ok(Next::Call(IoCall::Child(child))) => format!("{child:?}"),
        other => panic!("expected a child, got {other:?}"),
    }
}

#[test]
fn pinned_versions_stay() {
    let mut operation = PurgeVersionsOperation::new(input(vec![
        candidate("old", 1),
        candidate("kept", 2),
        candidate("gone", 3),
    ]));
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    let pins = child(Ok::<_, PinnedError>((
        vec![false, true, false],
        release_guard(),
    )));
    let turn = operation.next(pins);

    // Only the unpinned versions are deleted, as the nil user, under both guard rows.
    let bulk = bulk_debug(&turn);
    assert!(bulk.contains("\"old\"") && bulk.contains("\"gone\"") && !bulk.contains("\"kept\""));
    assert!(bulk.contains(BUCKET_RELEASE_KEYSPACE) && bulk.contains(BLOB_HEAD_KEYSPACE));
    let missing = BulkDeleteOutcome {
        result: Err(DeleteObjectError::NoSuchVersion),
        ..deleted("gone")
    };
    let turn = operation.next(child(Ok::<_, DeleteObjectError>(vec![
        deleted("old"),
        missing,
    ])));
    let Ok(Next::Done(outcomes)) = turn else {
        panic!("expected outcomes, got {turn:?}")
    };
    let outcomes: Vec<(String, PurgeOutcome)> = (outcomes.into_iter())
        .map(|(query, outcome)| (query.key, outcome))
        .collect();
    let expected = [
        ("kept", PurgeOutcome::Pinned),
        ("old", PurgeOutcome::Purged),
        ("gone", PurgeOutcome::Purged),
    ];
    let expected: Vec<(String, PurgeOutcome)> = (expected.into_iter())
        .map(|(key, outcome)| (key.to_string(), outcome))
        .collect();
    assert_eq!(outcomes, expected);
}

#[test]
fn unchecked_pins_refuse() {
    // A release that could not be read may pin a candidate, so nothing is deleted.
    let mut operation = PurgeVersionsOperation::new(input(vec![candidate("a", 1)]));
    operation.first().unwrap();

    let unchecked = PinnedError::Unchecked("crate unreadable".to_string());
    let turn = operation.next(child(Err::<(Vec<bool>, ReleaseGuards), _>(
        unchecked.clone(),
    )));

    assert_eq!(turn.err(), Some(PurgeVersionsError::Pins(unchecked)));
}

#[test]
fn failed_delete_reported() {
    // A fence that changed fails only that version's delete, which a later pass retries.
    let mut operation = PurgeVersionsOperation::new(input(vec![candidate("a", 1)]));
    operation.first().unwrap();
    operation
        .next(child(Ok::<_, PinnedError>((
            vec![false],
            ReleaseGuards::new(),
        ))))
        .unwrap();
    let conflict = BulkDeleteOutcome {
        result: Err(DeleteObjectError::from(IoError::Conflict)),
        ..deleted("a")
    };

    let turn = operation.next(child(Ok::<_, DeleteObjectError>(vec![conflict])));

    let Ok(Next::Done(outcomes)) = turn else {
        panic!("expected outcomes, got {turn:?}")
    };
    assert!(matches!(outcomes[0].1, PurgeOutcome::Failed(_)));
}

#[test]
fn batches_bound_checks() {
    let candidates = (0..PURGE_BATCH as u128 + 1)
        .map(|id| candidate("k", id))
        .collect();
    let mut operation = PurgeVersionsOperation::new(input(candidates));
    operation.first().unwrap();
    assert_eq!(operation.batch.len(), PURGE_BATCH);

    let all_pinned = vec![true; PURGE_BATCH];
    let turn = operation.next(child(Ok::<_, PinnedError>((
        all_pinned,
        ReleaseGuards::new(),
    ))));

    // Every version of the first batch is pinned, so the second batch is checked next.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.batch.len(), 1);
    assert_eq!(operation.outcomes.len(), PURGE_BATCH);
}

#[test]
fn failures_stop_purges() {
    // A purge that stops on failure starts no batch after one with a failed delete.
    let candidates = (0..PURGE_BATCH as u128 + 1)
        .map(|id| candidate("k", id))
        .collect();
    let mut operation = PurgeVersionsOperation::new(input(candidates)).stop_on_failure();
    operation.first().unwrap();
    let free = vec![false; PURGE_BATCH];
    let turn = operation.next(child(Ok::<_, PinnedError>((free, ReleaseGuards::new()))));
    assert!(bulk_debug(&turn).contains("stops: true"));
    let raced = BulkDeleteOutcome {
        result: Err(DeleteObjectError::FenceTaken),
        ..deleted("k")
    };
    let turn = operation.next(child(Ok::<_, DeleteObjectError>(vec![raced])));
    let Ok(Next::Done(outcomes)) = turn else {
        panic!("the failed batch ends the purge, got {turn:?}")
    };
    assert!(matches!(outcomes[0].1, PurgeOutcome::Failed(_)));
}
