//! Tests copy reclaim: owner pins, alias scans, grace periods, fences and sweep limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use std::time::Duration;
use ulid::Ulid;

use aruna_core::structs::storage::cleanup::CleanupStrategy;

use crate::blob::reclaim_sweep::{
    BackendStatusOperation, RECLAIM_TICK_LIMIT, ReclaimOutcome, ReclaimSweepError,
    ReclaimSweepOperation,
};
use aruna_core::calls::CallRun;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keyspaces::PATHS_INDEX_KEYSPACE;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::CopyOwner;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::usage::{UsageCounters, usage_backend_key, usage_hash_key};
use aruna_core::types::Value;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{memory_context, path_context};
use aruna_storage::scan::iter_prefix_page;
use std::collections::HashMap;
use tempfile::tempdir;

async fn sweep_at(
    context: &DriverContext,
    now: SystemTime,
    start_after: Option<aruna_core::types::Key>,
) -> Result<ReclaimOutcome, ReclaimSweepError> {
    let catalog = aruna_runner::driver::node_routing(context).catalog;
    drive(
        ReclaimSweepOperation::new(catalog, now, start_after),
        context,
    )
    .await
}

const HASH: [u8; 32] = [4u8; 32];

fn answer(value: Option<Vec<u8>>) -> IoResult {
    IoResult::Values(vec![value.map(Into::into)])
}

/// The key space of the first row a step reads.
fn space(turn: &Turn) -> &str {
    match turn {
        Ok(Next::Call(IoCall::Read(rows))) => rows[0].0,
        other => panic!("expected a read, got {other:?}"),
    }
}

/// Long past its grace, so only the case under test decides the verdict.
fn reclaim_op(key: ReclaimCandidateKey) -> ReclaimBlobOperation {
    ReclaimBlobOperation::new(key, SystemTime::UNIX_EPOCH, SystemTime::now())
}

fn location(size: u64) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "storage".to_string(),
        backend_path: "bucket/key_01".to_string(),
        ulid: Ulid::from_bytes([5u8; 16]),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: size,
        hashes: HashMap::from([(
            aruna_core::structs::checksum::HASH_BLAKE3.to_string(),
            HASH.to_vec(),
        )]),
    }
}

fn candidate_key() -> ReclaimCandidateKey {
    ReclaimCandidateKey::new(BackendRef::node_default(), EncodingClass::Raw, HASH)
}

async fn write(context: &DriverContext, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    aruna_runner::testing::write_value(&context.storage_handle, key_space, key, value).await;
}

async fn read(context: &DriverContext, key_space: &'static str, key: Vec<u8>) -> Option<Value> {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space,
            key: key.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        other => panic!("unexpected read event: {other:?}"),
    }
}

/// Location row, queue row and the counters a write would have credited.
async fn seed(context: &DriverContext, size: u64) {
    write(
        context,
        BLOB_LOCATIONS_KEYSPACE,
        BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        location(size).to_bytes().unwrap(),
    )
    .await;
    write(
        context,
        BLOB_RECLAIM_KEYSPACE,
        candidate_key().to_bytes(),
        ReclaimCandidate {
            enqueued_at: SystemTime::UNIX_EPOCH,
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
    let counters = UsageCounters {
        stored_blobs: 1,
        stored_bytes: size,
        ..Default::default()
    };
    write(
        context,
        aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
        usage_hash_key(&HASH),
        counters.to_bytes().unwrap(),
    )
    .await;
    write(
        context,
        aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
        usage_backend_key(&BackendRef::node_default(), shard_of_hash()),
        UsageCounters {
            stored_bytes: size,
            ..Default::default()
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
}

fn shard_of_hash() -> usize {
    aruna_core::structs::storage::usage::shard_for_hash(&HASH)
}

async fn add_alias(context: &DriverContext, version_id: Ulid, pins: bool) {
    let alias = HashIndex::new(
        HASH,
        version_id,
        RealmId::from_bytes([1u8; 32]),
        Ulid::from_bytes([2u8; 16]),
        iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        "bucket",
        "key",
    );
    write(
        context,
        PATHS_INDEX_KEYSPACE,
        alias.to_bytes().unwrap(),
        Vec::new(),
    )
    .await;
    let backend = if pins {
        BackendRef::node_default()
    } else {
        BackendRef::Node("cold".to_string())
    };
    write(
        context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new("bucket", "key", version_id)
            .to_bytes()
            .unwrap(),
        BlobVersion::materialized(
            HASH,
            backend,
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        )
        .to_bytes()
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn frees_unreferenced_copy() {
    // The location row, the queue row, the counters and the queued physical
    // delete all move in one transaction.
    let context = memory_context();
    seed(&context, 10).await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Freed { bytes: 10 });
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes()
        )
        .await
        .is_none()
    );
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_none()
    );
    let counters = read(
        &context,
        aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
        usage_hash_key(&HASH),
    )
    .await
    .unwrap();
    assert_eq!(
        UsageCounters::from_bytes(counters.as_ref()).unwrap(),
        UsageCounters::default()
    );
    let (queued, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert_eq!(queued.len(), 1);
}

#[tokio::test]
async fn archive_owner_pins() {
    // A pending or mid-promotion version owns the archive without any hash alias.
    let context = memory_context();
    seed(&context, 10).await;
    let version = VersionKey::new("bucket", "key", Ulid::from_bytes([6u8; 16]));
    let owner = CopyOwner::new(ArchiveKey::of(&location(10)), version);
    write(
        &context,
        aruna_core::keyspaces::COPY_OWNER_KEYSPACE,
        owner.key().unwrap(),
        Vec::new(),
    )
    .await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Pinned);
    let location_key = BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default());
    assert!(
        read(&context, BLOB_LOCATIONS_KEYSPACE, location_key.to_bytes())
            .await
            .is_some()
    );
}

#[test]
fn alias_scan_bounded() {
    let mut reclaim = reclaim_op(candidate_key());
    let Ok(Next::Call(IoCall::Page { limit, .. })) = reclaim.scan_aliases(None) else {
        panic!("expected an alias page");
    };
    assert_eq!(limit, ALIAS_PAGE);
}

#[tokio::test]
async fn later_page_pins() {
    // A live alias past the first page still keeps the copy.
    let context = memory_context();
    seed(&context, 10).await;
    for n in 0..ALIAS_PAGE as u128 {
        add_alias(&context, Ulid::from_parts(1, n), false).await;
    }
    add_alias(&context, Ulid::from_parts(2, 0), true).await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Pinned);
}

#[tokio::test]
async fn pinned_copy_survives() {
    // An alias whose version still names this backend cancels the candidate.
    let context = memory_context();
    seed(&context, 10).await;
    add_alias(&context, Ulid::from_bytes([6u8; 16]), true).await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Pinned);
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes()
        )
        .await
        .is_some()
    );
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn refreshed_candidate_waits() {
    let context = memory_context();
    seed(&context, 10).await;
    let refreshed = ReclaimCandidate {
        enqueued_at: SystemTime::UNIX_EPOCH + Duration::from_secs(3_600),
    };
    write(
        &context,
        BLOB_RECLAIM_KEYSPACE,
        candidate_key().to_bytes(),
        refreshed.to_bytes().unwrap(),
    )
    .await;
    let sweep_time =
        SystemTime::UNIX_EPOCH + CleanupStrategy::DEFAULT_RECLAIM_AFTER + Duration::from_secs(1);

    let verdict = drive(
        ReclaimBlobOperation::new(candidate_key(), SystemTime::UNIX_EPOCH, sweep_time),
        &context,
    )
    .await
    .unwrap();

    assert_eq!(verdict, ReclaimVerdict::NotDue);
    assert_eq!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes()).await,
        Some(refreshed.to_bytes().unwrap().into())
    );
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        )
        .await
        .is_some()
    );
}

#[tokio::test]
async fn missing_owner_blocks() {
    let context = memory_context();
    seed(&context, 10).await;
    let version_id = Ulid::from_bytes([6u8; 16]);
    add_alias(&context, version_id, true).await;
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("bucket", "key", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));

    assert_eq!(
        drive(reclaim_op(candidate_key()), &context).await,
        Err(ReclaimBlobError::MissingOwner)
    );
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_some()
    );
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        )
        .await
        .is_some()
    );
    let (queued, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert!(queued.is_empty());
}

#[tokio::test]
async fn corrupt_owner_blocks() {
    let context = memory_context();
    seed(&context, 10).await;
    let version_id = Ulid::from_bytes([6u8; 16]);
    add_alias(&context, version_id, true).await;
    write(
        &context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new("bucket", "key", version_id)
            .to_bytes()
            .unwrap(),
        vec![255],
    )
    .await;

    assert!(drive(reclaim_op(candidate_key()), &context).await.is_err());
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_some()
    );
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        )
        .await
        .is_some()
    );
}

#[tokio::test]
async fn retained_states_survive() {
    use aruna_core::keyspaces::MANAGED_COPY_KEYSPACE;
    use aruna_core::structs::storage::blob::{
        ManagedCopyQuarantine, ManagedCopyRecord, ManagedCopyState,
    };
    for state in [
        ManagedCopyState::Registered,
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::SubjectTransition),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::PolicyViolation),
        ManagedCopyState::UnresolvedDeparted,
    ] {
        let context = memory_context();
        seed(&context, 10).await;
        let version_id = Ulid::from_bytes([6u8; 16]);
        add_alias(&context, version_id, true).await;
        let copy = ManagedCopyRecord::new(
            VersionKey::new("bucket", "key", version_id),
            iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
            location(10),
            Vec::new(),
            0,
            state,
        )
        .unwrap();
        let key = copy.key().to_bytes().unwrap();
        let value = copy.to_bytes().unwrap();
        write(&context, MANAGED_COPY_KEYSPACE, key.clone(), value.clone()).await;

        assert_eq!(
            drive(reclaim_op(candidate_key()), &context).await.unwrap(),
            ReclaimVerdict::Pinned
        );
        assert_eq!(
            read(&context, MANAGED_COPY_KEYSPACE, key).await,
            Some(value.into())
        );
        assert!(
            read(
                &context,
                BLOB_LOCATIONS_KEYSPACE,
                BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default())
                    .to_bytes(),
            )
            .await
            .is_some()
        );
    }
}

#[tokio::test]
async fn cleanup_survives_restart() {
    let dir = tempdir().unwrap();
    let before = path_context(dir.path().to_str().unwrap());
    seed(&before, 10).await;
    assert_eq!(
        drive(reclaim_op(candidate_key()), &before).await.unwrap(),
        ReclaimVerdict::Freed { bytes: 10 }
    );
    before.storage_handle.close().await;

    let after = path_context(dir.path().to_str().unwrap());
    assert_eq!(
        drive(reclaim_op(candidate_key()), &after).await.unwrap(),
        ReclaimVerdict::Dropped
    );
    let counters = read(
        &after,
        aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
        usage_hash_key(&HASH),
    )
    .await
    .unwrap();
    assert_eq!(
        UsageCounters::from_bytes(&counters).unwrap(),
        UsageCounters::default()
    );
    let outcome = aruna_runner::driver::drive(
        crate::blob::cleanup::ProcessCleanupOperation::new(crate::blob::cleanup::CleanupNode {
            routing: aruna_runner::driver::node_routing(&after),
            has_blob: after.blob_handle.is_some(),
        }),
        &after,
    )
    .await
    .unwrap();
    assert_eq!(outcome.failed, 1);
    let (queued, _) = iter_prefix_page(
        &after.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert_eq!(queued.len(), 1);
    assert!(matches!(BlobCleanupWork::from_bytes(&queued[0].1).unwrap(),
        BlobCleanupWork::DeleteBlob { location: queued } if queued == location(10)));
}

#[tokio::test]
async fn refresh_conflicts_commit() {
    let context = memory_context();
    seed(&context, 10).await;
    let mut operation = CallRun::new(reclaim_op(candidate_key()));
    let mut effects = std::collections::VecDeque::from_iter(operation.start());
    let mut refreshed = false;
    while !operation.is_complete() {
        let effect = effects.pop_front().expect("reclaim must make progress");
        if matches!(
            effect,
            Effect::Storage(StorageEffect::CommitTransaction { .. })
        ) {
            assert!(!refreshed);
            refreshed = true;
            write(
                &context,
                BLOB_RECLAIM_KEYSPACE,
                candidate_key().to_bytes(),
                ReclaimCandidate {
                    enqueued_at: SystemTime::UNIX_EPOCH + Duration::from_secs(3_600),
                }
                .to_bytes()
                .unwrap(),
            )
            .await;
        }
        let event = context.storage_handle.send_effect(effect).await;
        effects.extend(operation.step(event));
    }
    assert!(refreshed);
    assert_eq!(
        operation.finalize(),
        Err(ReclaimBlobError::Storage(StorageError::TransactionConflict))
    );
    let (queued, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert!(queued.is_empty());
    assert!(
        read(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            BlobLocationKey::new(HASH, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        )
        .await
        .is_some()
    );
    let counters = read(
        &context,
        aruna_core::keyspaces::USAGE_STATS_KEYSPACE,
        usage_hash_key(&HASH),
    )
    .await
    .unwrap();
    assert_eq!(
        UsageCounters::from_bytes(&counters).unwrap().stored_bytes,
        10
    );

    let due = SystemTime::UNIX_EPOCH + CleanupStrategy::DEFAULT_RECLAIM_AFTER * 2;
    assert_eq!(sweep_at(&context, due, None).await.unwrap().freed, 1);
}

#[tokio::test]
async fn other_never_pins() {
    // Deduplication is per backend, so a copy elsewhere holds nothing here.
    let context = memory_context();
    seed(&context, 10).await;
    add_alias(&context, Ulid::from_bytes([7u8; 16]), false).await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Freed { bytes: 10 });
}

#[tokio::test]
async fn missing_location_drops() {
    let context = memory_context();
    write(
        &context,
        BLOB_RECLAIM_KEYSPACE,
        candidate_key().to_bytes(),
        ReclaimCandidate {
            enqueued_at: SystemTime::UNIX_EPOCH,
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();

    assert_eq!(verdict, ReclaimVerdict::Dropped);
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn grace_defers_candidate() {
    // Inside the grace window the sweep leaves both rows alone.
    let context = memory_context();
    seed(&context, 10).await;

    let outcome = sweep_at(&context, SystemTime::UNIX_EPOCH, None)
        .await
        .unwrap();

    assert_eq!(outcome.not_due, 1);
    assert_eq!(outcome.freed, 0);
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_some()
    );
}

#[tokio::test]
async fn reclaim_uses_enqueue() {
    // A candidate written after a long apply carries its enqueue time, so a
    // sweep past the operation-start grace but not the enqueue grace must
    // defer it rather than free the bytes early.
    let context = memory_context();
    seed(&context, 10).await;
    let started_at = SystemTime::UNIX_EPOCH;
    let enqueued_at = started_at + Duration::from_secs(6 * 60 * 60);
    write(
        &context,
        BLOB_RECLAIM_KEYSPACE,
        candidate_key().to_bytes(),
        ReclaimCandidate { enqueued_at }.to_bytes().unwrap(),
    )
    .await;

    let started_grace =
        started_at + CleanupStrategy::DEFAULT_RECLAIM_AFTER + Duration::from_secs(1);
    let outcome = sweep_at(&context, started_grace, None).await.unwrap();

    assert_eq!(outcome.not_due, 1);
    assert_eq!(outcome.freed, 0);
    assert!(
        read(&context, BLOB_RECLAIM_KEYSPACE, candidate_key().to_bytes())
            .await
            .is_some()
    );

    let enqueued_grace =
        enqueued_at + CleanupStrategy::DEFAULT_RECLAIM_AFTER + Duration::from_secs(1);
    let outcome = sweep_at(&context, enqueued_grace, None).await.unwrap();

    assert_eq!(outcome.freed, 1);
    assert_eq!(outcome.freed_bytes, 10);
}

#[tokio::test]
async fn sweep_frees_due() {
    let context = memory_context();
    seed(&context, 10).await;
    let due =
        SystemTime::UNIX_EPOCH + CleanupStrategy::DEFAULT_RECLAIM_AFTER + Duration::from_secs(1);

    let outcome = sweep_at(&context, due, None).await.unwrap();

    assert_eq!(outcome.freed, 1);
    assert_eq!(outcome.freed_bytes, 10);
}

#[tokio::test]
async fn sweep_caps_tick() {
    // A long queue must hand the task loop back instead of draining in one
    // tick; the rows left over are picked up by the retry sweep.
    let context = memory_context();
    for index in 0..=RECLAIM_TICK_LIMIT {
        let mut blake3 = [0u8; 32];
        blake3[..8].copy_from_slice(&(index as u64).to_be_bytes());
        write(
            &context,
            BLOB_RECLAIM_KEYSPACE,
            ReclaimCandidateKey::new(BackendRef::node_default(), EncodingClass::Raw, blake3)
                .to_bytes(),
            ReclaimCandidate {
                enqueued_at: SystemTime::UNIX_EPOCH,
            }
            .to_bytes()
            .unwrap(),
        )
        .await;
    }
    let due =
        SystemTime::UNIX_EPOCH + CleanupStrategy::DEFAULT_RECLAIM_AFTER + Duration::from_secs(1);

    let outcome = sweep_at(&context, due, None).await.unwrap();

    assert!(outcome.capped);
    assert_eq!(outcome.dropped, RECLAIM_TICK_LIMIT);

    // The cursor resumes past the capped tick, so the tail is not starved.
    let resumed = sweep_at(&context, due, outcome.next_start_after)
        .await
        .unwrap();

    assert!(!resumed.capped);
    assert_eq!(resumed.dropped, 1);
    assert!(resumed.next_start_after.is_none());
}

#[test]
fn fence_drops_retain() {
    // A tenant flip to retain is read inside the transaction and stands down.
    let backend_id = Ulid::from_bytes([8u8; 16]);
    let mut operation = reclaim_op(ReclaimCandidateKey::new(
        BackendRef::Group(backend_id),
        EncodingClass::Raw,
        HASH,
    ));
    operation.first().unwrap();
    let candidate = ReclaimCandidate {
        enqueued_at: SystemTime::UNIX_EPOCH,
    };
    operation
        .next(answer(Some(candidate.to_bytes().unwrap())))
        .unwrap();

    let turn = operation.next(answer(Some(group_record(
        backend_id,
        CleanupStrategy::Retain,
    ))));

    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the queue row to be dropped, got {turn:?}")
    };
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].0, BLOB_RECLAIM_KEYSPACE);
}

#[test]
fn forced_ignores_retain() {
    // A renamed file's old location goes under retain too, also without a queued candidate.
    let backend_id = Ulid::from_bytes([8u8; 16]);
    let key = ReclaimCandidateKey::new(BackendRef::Group(backend_id), EncodingClass::Raw, HASH);
    let mut operation = reclaim_op(key).forced();
    operation.first().unwrap();
    let turn = operation.next(answer(None));
    assert_eq!(space(&turn), STORAGE_BACKEND_KEYSPACE);
    let turn = operation.next(answer(Some(group_record(
        backend_id,
        CleanupStrategy::Retain,
    ))));
    // The location is read next, so the alias scan still decides.
    assert_eq!(space(&turn), BLOB_LOCATIONS_KEYSPACE);
}

#[test]
fn fence_keeps_row() {
    // A grace the tenant lengthened after the sweep read it must leave the
    // queue row alone rather than delete the copy under the old value.
    let backend_id = Ulid::from_bytes([8u8; 16]);
    let enqueued_at = SystemTime::UNIX_EPOCH;
    let sweep_time = enqueued_at + Duration::from_secs(60);
    let mut operation = ReclaimBlobOperation::new(
        ReclaimCandidateKey::new(BackendRef::Group(backend_id), EncodingClass::Raw, HASH),
        enqueued_at,
        sweep_time,
    );
    operation.first().unwrap();
    let candidate = ReclaimCandidate { enqueued_at };
    operation
        .next(answer(Some(candidate.to_bytes().unwrap())))
        .unwrap();
    let grace = CleanupStrategy::Reclaim {
        after: Duration::from_secs(3_600),
    };

    let turn = operation.next(answer(Some(group_record(backend_id, grace))));

    assert!(matches!(turn, Ok(Next::Done(ReclaimVerdict::NotDue))));
}

fn group_record(backend_id: Ulid, cleanup: CleanupStrategy) -> Vec<u8> {
    GroupStorage {
        backend_id,
        group_id: Ulid::from_bytes([2u8; 16]),
        name: "tenant".to_string(),
        kind: aruna_core::structs::storage::group_backend::GroupBackendKind::S3,
        public_config: HashMap::new(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup,
    }
    .to_bytes()
    .unwrap()
}

#[tokio::test]
async fn status_counts_backend() {
    // Another backend's queue rows must not show up in this one's depth.
    let context = memory_context();
    seed(&context, 10).await;
    write(
        &context,
        BLOB_RECLAIM_KEYSPACE,
        ReclaimCandidateKey::new(
            BackendRef::Node("cold".to_string()),
            EncodingClass::Raw,
            [9u8; 32],
        )
        .to_bytes(),
        ReclaimCandidate {
            enqueued_at: SystemTime::UNIX_EPOCH,
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let status = drive(
        BackendStatusOperation::new(&BackendRef::node_default()),
        &context,
    )
    .await
    .unwrap();

    assert_eq!(status.pending_candidates, 1);
    assert_eq!(status.queued_cleanups, 0);
    assert_eq!(status.oldest_enqueued_at, Some(SystemTime::UNIX_EPOCH));
    assert!(!status.truncated);
}

#[tokio::test]
async fn status_dates_cleanups() {
    // A stalled physical delete outlives its candidate row, so the queue
    // time has to come from the cleanup key itself.
    let context = memory_context();
    let queued = Ulid::from_datetime(SystemTime::UNIX_EPOCH + Duration::from_secs(120));
    write(
        &context,
        BLOB_CLEANUP_KEYSPACE,
        queued.to_bytes().to_vec(),
        BlobCleanupWork::DeleteBlob {
            location: location(10),
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let status = drive(
        BackendStatusOperation::new(&BackendRef::node_default()),
        &context,
    )
    .await
    .unwrap();

    assert_eq!(status.pending_candidates, 0);
    assert_eq!(status.queued_cleanups, 1);
    assert_eq!(status.oldest_enqueued_at, Some(queued.datetime()));
}

#[test]
fn rejects_stray_event() {
    // A write acknowledgement is not a transaction start.
    let mut operation = reclaim_op(candidate_key());
    operation.first().unwrap();

    let turn = operation.next(IoResult::Done);

    assert!(matches!(turn, Err(ReclaimBlobError::Io(_))));
}

#[tokio::test]
async fn keeps_external_bytes() {
    let context = memory_context();
    let backend_id = Ulid::from_bytes([7u8; 16]);
    let backend = BackendRef::Group(backend_id);
    let record = GroupStorage {
        backend_id,
        group_id: Ulid::from_bytes([8u8; 16]),
        name: "tenant".to_string(),
        kind: aruna_core::structs::storage::group_backend::GroupBackendKind::S3,
        public_config: HashMap::new(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: CleanupStrategy::Reclaim {
            after: Duration::from_secs(60),
        },
    };
    write(
        &context,
        STORAGE_BACKEND_KEYSPACE,
        backend_id.to_bytes().to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    let imported = BackendLocation {
        backend: backend.clone(),
        storage_bucket: String::new(),
        backend_path: "raw/a.csv".to_string(),
        ..location(10)
    };
    let location_key = BlobLocationKey::new(HASH, EncodingClass::Raw, backend.clone());
    write(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        location_key.to_bytes(),
        imported.to_bytes().unwrap(),
    )
    .await;
    let backend_version = version_key(imported.ulid).to_vec();
    write(
        &context,
        BACKEND_VERSION_KEYSPACE,
        backend_version.clone(),
        b"v1".to_vec(),
    )
    .await;
    let proof = proof_keys(proof_id(&imported), imported.blob_size)
        .next()
        .unwrap();
    write(&context, FILE_PROOF_KEYSPACE, proof.to_vec(), vec![2]).await;
    let candidate = ReclaimCandidateKey::new(backend, EncodingClass::Raw, HASH);
    let queued = ReclaimCandidate {
        enqueued_at: SystemTime::UNIX_EPOCH,
    };
    write(
        &context,
        BLOB_RECLAIM_KEYSPACE,
        candidate.to_bytes(),
        queued.to_bytes().unwrap(),
    )
    .await;

    assert_eq!(
        drive(reclaim_op(candidate), &context).await.unwrap(),
        ReclaimVerdict::Freed { bytes: 10 }
    );
    assert!(
        read(&context, BLOB_LOCATIONS_KEYSPACE, location_key.to_bytes())
            .await
            .is_none()
    );
    let version = read(&context, BACKEND_VERSION_KEYSPACE, backend_version).await;
    assert!(version.is_none());
    // The proof of the file goes with its location.
    assert!(
        read(&context, FILE_PROOF_KEYSPACE, proof.to_vec())
            .await
            .is_none()
    );
    let (cleanups, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert!(
        cleanups.is_empty(),
        "no delete is queued for imported bytes"
    );
}

#[tokio::test]
async fn reclaim_drops_outboard() {
    use crate::blob::cleanup::{CleanupNode, ProcessCleanupOperation};
    use aruna_core::keyspaces::BLOB_OUTBOARD_KEYSPACE;
    use aruna_core::structs::storage::outboard::{
        OUTBOARD_CHUNK_LOG, OUTBOARD_MIN_SIZE, outboard_key, outboard_prefix,
    };
    let context = memory_context();
    seed(&context, OUTBOARD_MIN_SIZE).await;
    // Another copy on another backend stays; freeing this copy still drops the outboard pages.
    add_alias(&context, Ulid::from_bytes([6u8; 16]), false).await;

    let prefix = outboard_prefix(HASH, OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG);
    let other_prefix = outboard_prefix([9u8; 32], OUTBOARD_MIN_SIZE, OUTBOARD_CHUNK_LOG);
    write(
        &context,
        BLOB_OUTBOARD_KEYSPACE,
        outboard_key(&prefix, 0).to_vec(),
        vec![1; 40],
    )
    .await;
    write(
        &context,
        BLOB_OUTBOARD_KEYSPACE,
        outboard_key(&prefix, 1).to_vec(),
        vec![2; 40],
    )
    .await;
    write(
        &context,
        BLOB_OUTBOARD_KEYSPACE,
        outboard_key(&other_prefix, 0).to_vec(),
        vec![3; 40],
    )
    .await;

    let verdict = drive(reclaim_op(candidate_key()), &context).await.unwrap();
    assert_eq!(
        verdict,
        ReclaimVerdict::Freed {
            bytes: OUTBOARD_MIN_SIZE
        }
    );
    let (queued, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_CLEANUP_KEYSPACE,
        None,
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert_eq!(queued.len(), 2);

    let node = CleanupNode {
        routing: aruna_runner::driver::node_routing(&context),
        has_blob: false,
    };
    for _ in 0..2 {
        drive(ProcessCleanupOperation::new(node.clone()), &context)
            .await
            .unwrap();
    }
    let (left, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_OUTBOARD_KEYSPACE,
        Some(prefix.into()),
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert!(left.is_empty());
    let (kept, _) = iter_prefix_page(
        &context.storage_handle,
        BLOB_OUTBOARD_KEYSPACE,
        Some(other_prefix.into()),
        None,
        10,
        None,
    )
    .await
    .unwrap();
    assert_eq!(kept.len(), 1);
}
