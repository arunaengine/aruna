//! Unit tests for durable SMB pending close queuing, checkpoint sealing, CAS leasing,
//! post-restart recovery, failure classification and bounded draining.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::SettleRowsOperation;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::CurrentVersionPointer;
use aruna_core::structs::storage::multipart::MultipartChecksumType;
use aruna_core::structs::storage::object_read::ObjectInfo;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, FileIdentity, HandleIdentity, HandleKind, NfsStageRecord,
    PendingCloseRecord, PublishAttempt, SealedClose, StageBase, VfsBootState, VfsRecord,
};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{ByteRange, InstanceSummary, VfsEffect, VfsEvent, VfsFailure};
use ulid::Ulid;

use super::*;
use crate::s3::object::get::{GetObjectError, GetObjectResult};
use crate::s3::object::put::prepare::{PreparePutError, PreparedPut};
use crate::vfs::STATE_PAGE;
use crate::vfs::handles_tests::granted;
use crate::vfs::publish::{CloseOutcome, Published};
use crate::vfs::recovery::ReceiptOutcome;

const NODE_KEY: [u8; 32] = [0x58; 32];

fn serving() -> (NodeId, RealmId) {
    (
        iroh::SecretKey::from_bytes(&NODE_KEY).public(),
        RealmId::from_bytes([1; 32]),
    )
}

fn sample_identity() -> HandleIdentity {
    HandleIdentity::File(FileIdentity::Unpublished {
        token: Ulid::from_parts(5, 5),
        predecessor: None,
    })
}

fn sample_record(prior: Option<PublishAttempt>) -> PendingCloseRecord {
    let (_, realm_id) = serving();
    let owner_user = UserId::new(Ulid::from_parts(1, 1), realm_id);
    PendingCloseRecord {
        scope: BucketScope::new("data", 1),
        open_id: Ulid::from_parts(2, 2),
        instance_id: 9,
        boot_generation: 4,
        identity: sample_identity(),
        key: "file.txt".into(),
        kind: HandleKind::File,
        access_key: "AKUSER1".into(),
        write: true,
        delete_on_close: false,
        delete_pending: false,
        disposition_owner: None,
        version_id: Some(Ulid::from_parts(3, 3)),
        owner_user,
        auth: AuthContext::new(owner_user, realm_id),
        group_id: Ulid::from_parts(4, 4),
        sealed_checkpoint: None,
        prior_publish: prior,
        attempts: 0,
        next_at_ms: 100,
        generation: 0,
        lease_until_ms: 0,
    }
}

fn sample_summary(dirty: bool) -> InstanceSummary {
    InstanceSummary {
        instance_id: 9,
        key: "file.txt".into(),
        kind: HandleKind::File,
        handle_id: None,
        identity: sample_identity(),
        logical_size: 4,
        base_limit: 0,
        dirty,
        delete_pending: false,
        disposition_owner: None,
        open_count: 0,
        writer_count: 0,
        detached: None,
        stage_id: None,
        generation: 0,
        change: 1,
        base_version: None,
        edit_generation: 2,
        allows_delete: true,
        sealed_edit: None,
        draft: None,
        saving: false,
    }
}

fn sample_prepared(record: &PendingCloseRecord, key: &str, size: u64) -> PreparedPut {
    let (node_id, realm_id) = serving();
    PreparedPut {
        user_id: record.owner_user,
        group_id: record.group_id,
        realm_id,
        node_id,
        bucket: record.scope.bucket.clone(),
        key: key.to_string(),
        content_length: size,
        exists: false,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(record.group_id),
    }
}

fn boot_value(generation: u64) -> Option<Value> {
    let state = VfsBootState {
        boot_generation: generation,
        ..VfsBootState::default()
    };
    Some(Value::from(state.to_bytes().expect("boot encodes")))
}

fn vfs_result(event: VfsEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Vfs(Box::new(event))))
}

#[test]
fn retry_decisions_hold() {
    let published = Published {
        version_id: Ulid::from_parts(1, 1),
        life_id: None,
    };
    assert!(!close_retry_done(Ok((CloseOutcome::Pending, true))));
    assert!(close_retry_done(Ok((CloseOutcome::Pending, false))));
    assert!(!close_retry_done(Ok((CloseOutcome::DeleteDeferred, true))));
    assert!(close_retry_done(Ok((CloseOutcome::DeleteDeferred, false))));
    assert!(!close_retry_done(Ok((
        CloseOutcome::RetainedPending(Ulid::from_parts(9, 9)),
        true
    ))));
    assert!(close_retry_done(Ok((
        CloseOutcome::RetainedPending(Ulid::from_parts(9, 9)),
        false
    ))));
    assert!(close_retry_done(Ok((CloseOutcome::Closed, true))));
    assert!(close_retry_done(Ok((
        CloseOutcome::Published(published),
        true
    ))));
    assert!(!close_retry_done(Err(VfsError::Unavailable("down".into()))));
    assert!(!close_retry_done(Err(VfsError::Storage("io".into()))));

    // Exercise the real `From<VfsFailure>` conversion so top-level variants stay covered.
    let transient = [
        VfsFailure::Io("io".into()),
        VfsFailure::Unconfigured,
        VfsFailure::NoSpace,
        VfsFailure::ShareViolation,
        VfsFailure::LockConflict,
        VfsFailure::DeletePending,
        VfsFailure::VaultFenced("fenced".into()),
        VfsFailure::Conflict,
    ];
    for failure in transient {
        let converted = VfsError::from(failure.clone());
        assert!(
            !close_retry_done(Err(converted)),
            "expected transient via From<VfsFailure>: {failure:?}"
        );
        assert!(
            !close_retry_done(Err(VfsError::Vfs(failure))),
            "expected transient when wrapped"
        );
    }

    let terminal = [
        VfsFailure::NotFound,
        VfsFailure::Overflow,
        VfsFailure::CounterExhausted,
        VfsFailure::CorruptStage("bad".into()),
        VfsFailure::LockOrder,
    ];
    for failure in terminal {
        let converted = VfsError::from(failure.clone());
        assert!(
            close_retry_done(Err(converted)),
            "expected terminal via From<VfsFailure>: {failure:?}"
        );
        assert!(
            close_retry_done(Err(VfsError::Vfs(failure))),
            "expected terminal when wrapped"
        );
    }

    assert!(close_retry_done(Err(VfsError::Denied)));
    assert!(close_retry_done(Err(VfsError::NotFound)));
    assert_eq!(close_retry_delay(0), CLOSE_RETRY_MIN);
    assert!(close_retry_delay(6) > Duration::from_secs(1));
    assert_eq!(close_retry_delay(20), CLOSE_RETRY_MAX);
}

#[test]
fn owns_publish_checks() {
    let mut summary = sample_summary(true);
    assert!(!owns_publish(false, false, &summary));
    summary.writer_count = 1;
    assert!(owns_publish(true, false, &summary));
    summary.writer_count = 2;
    assert!(!owns_publish(true, false, &summary));
    summary.writer_count = 1;
    assert!(!owns_publish(true, true, &summary));
}

#[test]
fn enqueue_preserves_existing() {
    let prior = PublishAttempt {
        attempt_id: Ulid::from_parts(7, 7),
        key: "file.txt".into(),
        logical_size: 4,
        expected_edit: Some(2),
    };
    let record = sample_record(Some(prior));
    let mut op = EnqueueCloseOperation::new(serving(), record.clone(), 500);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    let existing = Value::from(record.to_bytes().expect("encodes"));
    // Even an existing-row hit must complete IoCall::Sync before acknowledging durable handoff.
    assert_eq!(
        op.next(IoResult::Values(vec![Some(existing), boot_value(4)]))
            .unwrap(),
        Next::Call(IoCall::Sync)
    );
    let Next::Then { output, calls } = op.next(IoResult::Done).unwrap() else {
        panic!("expected Next::Then after sync when row exists");
    };
    assert!(!output);
    assert_eq!(calls, vec![arm_drain_call()]);

    // Existing row discovered during Insert also waits for IoCall::Sync before returning false.
    let permit_race = Ulid::from_parts(7, 7);
    let mut race = EnqueueCloseOperation::new(serving(), record.clone(), 500);
    race.first().unwrap();
    race.next(IoResult::Values(vec![None, boot_value(4)]))
        .unwrap();
    race.next(vfs_result(VfsEvent::PermitAcquired {
        permit_id: permit_race,
    }))
    .unwrap();
    race.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<InstanceSummary>,
        VfsError,
    >(None))))
        .unwrap();
    assert_eq!(
        race.next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
            false
        ))))
        .unwrap(),
        Next::Call(IoCall::Sync)
    );
    let Next::Then { output, calls } = race.next(IoResult::Done).unwrap() else {
        panic!("expected Next::Then after insert-race sync");
    };
    assert!(!output);
    assert_eq!(
        calls,
        vec![
            vfs_call(VfsEffect::ReleasePermit {
                permit_id: permit_race
            }),
            arm_drain_call()
        ]
    );

    // Fresh row without a live VFS instance inserts, syncs and arms the timer.
    let mut fresh = EnqueueCloseOperation::new(serving(), record, 500);
    assert!(matches!(fresh.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        fresh.next(IoResult::Values(vec![None, boot_value(4)])),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let unconfigured = vfs_result(VfsEvent::Failed(VfsFailure::Unconfigured));
    assert!(matches!(
        fresh.next(unconfigured),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        fresh
            .next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
                true
            ))))
            .unwrap(),
        Next::Call(IoCall::Sync)
    );
    let turn = fresh.next(IoResult::Done).unwrap();
    let Next::Then { output, calls } = turn else {
        panic!("expected Next::Then after sync");
    };
    assert!(output);
    assert_eq!(calls, vec![arm_drain_call()]);
}

#[test]
fn enqueue_seals_volatile() {
    let permit_seal = Ulid::from_parts(11, 11);
    let record = sample_record(None);
    let mut op = EnqueueCloseOperation::new(serving(), record, 500);
    op.seed(99);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        op.next(IoResult::Values(vec![None, boot_value(7)])),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert!(matches!(
        op.next(vfs_result(VfsEvent::PermitAcquired {
            permit_id: permit_seal
        })),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let found = Ok::<Option<InstanceSummary>, VfsError>(Some(sample_summary(true)));
    let turn = op.next(IoResult::Child(ChildOutcome::new(found))).unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::BeginCheckpoint { generation: 1, .. }))
    ));
    let turn = op
        .next(vfs_result(VfsEvent::CheckpointPlan {
            missing_base: Vec::new(),
            logical_size: 4,
        }))
        .unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::SealCheckpoint { .. }))
    ));
    let turn = op
        .next(vfs_result(VfsEvent::CheckpointWritten {
            filename: "chk-1.bin".into(),
            size: 4,
        }))
        .unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::PromoteCheckpoint { generation: 1, .. }))
    ));
    assert!(matches!(
        op.next(vfs_result(VfsEvent::Done)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        op.next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
            true
        ))))
        .unwrap(),
        Next::Call(IoCall::Sync)
    );
    let Next::Then { output, calls } = op.next(IoResult::Done).unwrap() else {
        panic!("expected Next::Then after durable seal");
    };
    assert!(output);
    assert_eq!(
        calls,
        vec![
            vfs_call(VfsEffect::ReleasePermit {
                permit_id: permit_seal
            }),
            arm_drain_call()
        ]
    );
}

#[test]
fn settle_completes_applied() {
    let prior = PublishAttempt {
        attempt_id: Ulid::from_parts(8, 8),
        key: "moved.txt".into(),
        logical_size: 12,
        expected_edit: Some(3),
    };
    let record = sample_record(Some(prior.clone()));
    let mut op = SettlePublishOperation::new(serving(), record, prior);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
    let version_id = Ulid::from_parts(9, 9);
    let applied = Ok::<ReceiptOutcome, VfsError>(ReceiptOutcome::Applied {
        version_id: Some(version_id),
        life_id: None,
    });
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(applied)))
        .unwrap();
    let Next::Then { output, calls } = turn else {
        panic!("expected completion child in Next::Then");
    };
    assert_eq!(output, Some(version_id));
    assert_eq!(calls.len(), 1);
    assert!(matches!(calls[0], IoCall::Child(_)));
}

#[test]
fn volatile_draft_cleans() {
    let record = sample_record(None);
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 500);
    op.seed(42);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));

    // ClaimCloseOperation acquires lease -> ReadBoot checks boot generation matches.
    let mut claimed = record.clone();
    claimed.generation = 1;
    claimed.lease_until_ms = 500 + CLOSE_LEASE_MS;
    let lease = Ok::<Option<PendingCloseRecord>, VfsError>(Some(claimed));
    assert!(matches!(
        op.next(IoResult::Child(ChildOutcome::new(lease))),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(matches!(
        op.next(IoResult::Values(vec![boot_value(4)])),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    // LookupInstance returns dirty volatile SMB stage with no sealed checkpoint.
    let found = Ok::<Option<InstanceSummary>, VfsError>(Some(sample_summary(true)));
    assert!(matches!(
        op.next(IoResult::Child(ChildOutcome::new(found))),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    // PrepareMarker succeeds -> triggers PreparePublish.
    let marker = Ok::<PreparedPut, PreparePutError>(sample_prepared(&record, "", 0));
    assert!(matches!(
        op.next(IoResult::Child(ChildOutcome::new(marker))),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    // PreparePublish succeeds -> emits BeginCheckpoint for temporary draft.
    let publish = Ok::<PreparedPut, PreparePutError>(sample_prepared(&record, "file.txt", 4));
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(publish)))
        .unwrap();
    let Next::Call(IoCall::Effect(effect)) = turn else {
        panic!("expected BeginCheckpoint effect");
    };
    assert!(matches!(
        *effect,
        Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::BeginCheckpoint { generation: 1, .. })
    ));

    // CheckpointPlan with no missing base -> SealCheckpoint.
    let plan = vfs_result(VfsEvent::CheckpointPlan {
        missing_base: Vec::new(),
        logical_size: 4,
    });
    let turn = op.next(plan).unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::SealCheckpoint { .. }))
    ));

    // Aborting mid-flight emits both AbortCheckpoint and RemoveCheckpoint.
    let abort_calls = op.abort();
    assert_eq!(abort_calls.len(), 2);
    assert!(matches!(
        abort_calls[0],
        IoCall::Effect(ref effect)
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::AbortCheckpoint { .. }))
    ));
    assert!(matches!(
        abort_calls[1],
        IoCall::Effect(ref effect)
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::RemoveCheckpoint { .. }))
    ));
}

#[test]
fn fill_rejects_unexpected() {
    let mut record = sample_record(None);
    let life_id = Ulid::from_parts(11, 11);
    let base_ver = Ulid::from_parts(12, 12);
    record.version_id = Some(base_ver);
    record.identity = HandleIdentity::File(FileIdentity::Committed { life_id });
    let mut summary = sample_summary(true);
    summary.identity = record.identity.clone();
    summary.base_version = Some(base_ver);

    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 500);
    op.seed(7);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    op.next(IoResult::Values(vec![boot_value(4)])).unwrap();
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<InstanceSummary>,
        VfsError,
    >(Some(summary)))))
        .unwrap();
    let marker = Ok::<PreparedPut, PreparePutError>(sample_prepared(&record, "", 0));
    op.next(IoResult::Child(ChildOutcome::new(marker))).unwrap();
    let publish = Ok::<PreparedPut, PreparePutError>(sample_prepared(&record, "file.txt", 4));
    op.next(IoResult::Child(ChildOutcome::new(publish)))
        .unwrap();
    op.next(vfs_result(VfsEvent::CheckpointPlan {
        missing_base: vec![ByteRange {
            offset: 0,
            length: 4,
        }],
        logical_size: 4,
    }))
    .unwrap();
    op.next(granted()).unwrap();
    let read = GetObjectResult {
        blob: aruna_core::stream::BackendStream::empty(),
        location: None,
        metadata: Default::default(),
        info: ObjectInfo {
            size: 4,
            version_created_at: None,
            etag: None,
            checksum_type: MultipartChecksumType::FullObject,
            hashes: Default::default(),
            composite_hashes: Default::default(),
            part_count: None,
        },
        source_metadata: None,
        source_binding: None,
        last_refresh: None,
        version_id: Some(base_ver),
        resolved_version_id: Some(base_ver),
        resolved_range: None,
        source_policies: Vec::new(),
        served_source: None,
        reference_bound: true,
        holder_encrypted: false,
    };
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        GetObjectResult,
        GetObjectError,
    >(read))))
        .unwrap();
    let bytes = BlobEvent::StreamCollected {
        bytes: Ok(b"abcd".to_vec()),
    };
    op.next(IoResult::Event(Box::new(Event::Blob(Box::new(bytes)))))
        .unwrap();

    // Non-Done event on FillDraft must NOT advance to SealCheckpoint; it aborts cleanup instead.
    let turn = op
        .next(vfs_result(VfsEvent::CheckpointPlan {
            missing_base: Vec::new(),
            logical_size: 4,
        }))
        .unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::AbortCheckpoint { .. }))
    ));
}

#[test]
fn restart_recovers_sealed() {
    let mut record = sample_record(None);
    let stage_id = Ulid::from_parts(21, 21);
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.seed(12);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();

    // Boot generation advanced (5 != 4): skips LookupById and checks the durable checkpoint.
    let turn = op.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::CheckStage { stage_id: id, generation: 1, expected_size: 4 } if id == stage_id))
    ));

    // Valid checkpoint reads current head; a newer committed head retains the stage safely.
    let turn = op
        .next(vfs_result(VfsEvent::StageChecked {
            valid: true,
            size: 4,
        }))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Read(_))));
    let newer = CurrentVersionPointer::next_live_fresh(
        None,
        Ulid::from_parts(99, 99),
        Ulid::from_parts(88, 88),
    )
    .unwrap();
    let turn = op
        .next(IoResult::Values(vec![
            Some(Value::from(newer.to_bytes().unwrap())),
            None,
        ]))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Write(_))));
    assert_eq!(op.next(IoResult::Done).unwrap(), Next::Call(IoCall::Sync));
    assert!(matches!(
        op.next(IoResult::Done),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        op.next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
            .unwrap(),
        Next::Done(RetryCloseOutcome::Ended)
    );
}

#[test]
fn restart_keeps_missing() {
    let mut record = sample_record(None);
    let stage_id = Ulid::from_parts(22, 22);
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    op.next(IoResult::Values(vec![boot_value(5)])).unwrap();

    // Missing checkpoint file retains the pending obligation instead of silently deleting it.
    let turn = op
        .next(vfs_result(VfsEvent::StageChecked {
            valid: false,
            size: 0,
        }))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let Next::Done(RetryCloseOutcome::Pending { next_at_ms }) = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(2))))
        .unwrap()
    else {
        panic!("expected Pending outcome retaining obligation");
    };
    assert!(next_at_ms > 900);
}

#[test]
fn cas_guards_hold() {
    let mut record = sample_record(None);
    record.generation = 2;
    record.lease_until_ms = 900;
    let encoded = Value::from(record.to_bytes().expect("encodes"));

    let mut active = ClaimCloseOperation::new(record.scope.clone(), record.open_id, 2, 500);
    assert!(matches!(active.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(
        active
            .next(IoResult::Values(vec![Some(encoded.clone())]))
            .unwrap(),
        Next::Done(None)
    );

    let mut wrong_gen = ClaimCloseOperation::new(record.scope.clone(), record.open_id, 1, 1_000);
    assert!(matches!(wrong_gen.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(
        wrong_gen
            .next(IoResult::Values(vec![Some(encoded.clone())]))
            .unwrap(),
        Next::Done(None)
    );

    let mut claim = ClaimCloseOperation::new(record.scope.clone(), record.open_id, 2, 1_000);
    assert!(matches!(claim.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        claim.next(IoResult::Values(vec![Some(encoded.clone())])),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Next::Done(Some(claimed)) = claim.next(IoResult::Done).unwrap() else {
        panic!("expected claimed record");
    };
    assert_eq!(claimed.generation, 3);
    assert_eq!(claimed.lease_until_ms, 1_000 + CLOSE_LEASE_MS);

    let mut save_missing = SaveCloseOperation::new(record.clone(), 2);
    assert!(matches!(
        save_missing.first(),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(matches!(
        save_missing.next(IoResult::Values(vec![None])),
        Err(VfsError::Conflict)
    ));

    let mut save_stale = SaveCloseOperation::new(record.clone(), 1);
    assert!(matches!(
        save_stale.first(),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(matches!(
        save_stale.next(IoResult::Values(vec![Some(encoded.clone())])),
        Err(VfsError::Conflict)
    ));

    let mut save_ok = SaveCloseOperation::new(record.clone(), 2);
    assert!(matches!(save_ok.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        save_ok.next(IoResult::Values(vec![Some(encoded.clone())])),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert_eq!(save_ok.next(IoResult::Done).unwrap(), Next::Done(3));

    let mut del_missing = DeleteCloseOperation::new(record.scope.clone(), record.open_id, 2);
    assert!(matches!(
        del_missing.first(),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert_eq!(
        del_missing.next(IoResult::Values(vec![None])).unwrap(),
        Next::Done(())
    );

    let mut del_stale = DeleteCloseOperation::new(record.scope.clone(), record.open_id, 1);
    assert!(matches!(del_stale.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        del_stale.next(IoResult::Values(vec![Some(encoded.clone())])),
        Err(VfsError::Conflict)
    ));

    let mut del_ok = DeleteCloseOperation::new(record.scope.clone(), record.open_id, 2);
    assert!(matches!(del_ok.first(), Ok(Next::Call(IoCall::Read(_)))));
    assert!(matches!(
        del_ok.next(IoResult::Values(vec![Some(encoded)])),
        Ok(Next::Call(IoCall::Delete(_)))
    ));
    assert_eq!(del_ok.next(IoResult::Done).unwrap(), Next::Done(()));
}

#[test]
fn drain_drops_corrupt() {
    let mut valid = sample_record(None);
    valid.next_at_ms = 2_500;
    let valid_key = Key::from(b"k2".as_slice());
    let corrupt_key = Key::from(b"k1".as_slice());
    let rows = vec![
        (corrupt_key.clone(), Value::from(b"not-a-record".as_slice())),
        (valid_key, Value::from(valid.to_bytes().expect("encodes"))),
    ];
    let mut op =
        DrainClosesOperation::all(500, None, None, Some(serving()), NodeRouting::default());
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Page { .. }))));
    let turn = op.next(IoResult::Page { rows, next: None }).unwrap();
    let seen = b"not-a-record".to_vec();
    let settle = SettleRowsOperation::delete(NFS_STATE_KEYSPACE, corrupt_key, seen);
    assert_eq!(turn, Next::Call(settle.into_call()));
    let settled = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
    let Next::Done(outcome) = op.next(settled).unwrap() else {
        panic!("expected Done after deleting corrupt row");
    };
    assert_eq!(outcome.next_after, Some(Duration::from_millis(2_000)));
    assert_eq!(outcome.next_cursor, None);
    assert_eq!(outcome.earliest_due_ms, Some(2_500));
}

#[test]
fn drain_caps_page() {
    let mut rows = Vec::with_capacity(STATE_PAGE);
    for index in 0..STATE_PAGE {
        let mut record = sample_record(None);
        record.open_id = Ulid::from_parts(10 + index as u64, index as u128);
        record.next_at_ms = 5_000 + (index as u64) * 100;
        let key = Key::from(format!("row-{index:04}").into_bytes());
        rows.push((key, Value::from(record.to_bytes().expect("encodes"))));
    }
    let last_key = rows.last().unwrap().0.clone();
    let mut page_one =
        DrainClosesOperation::all(1_000, None, None, Some(serving()), NodeRouting::default());
    assert!(matches!(
        page_one.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let Next::Done(first) = page_one
        .next(IoResult::Page {
            rows,
            next: Some(last_key.clone()),
        })
        .unwrap()
    else {
        panic!("expected Done after single page");
    };
    assert_eq!(first.next_after, Some(Duration::ZERO));
    assert_eq!(first.next_cursor, Some(last_key));
    assert_eq!(first.earliest_due_ms, Some(5_000));

    let mut page_two = DrainClosesOperation::all(
        1_000,
        first.next_cursor,
        first.earliest_due_ms,
        Some(serving()),
        NodeRouting::default(),
    );
    assert!(matches!(
        page_two.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let Next::Done(second) = page_two
        .next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap()
    else {
        panic!("expected Done on empty trailing page");
    };
    assert_eq!(second.next_after, Some(Duration::from_millis(4_000)));
    assert_eq!(second.next_cursor, None);
}

#[test]
fn enqueue_captures_disposition() {
    let mut record = sample_record(None);
    record.write = false;
    record.delete_on_close = false;
    let mut op = EnqueueCloseOperation::new(serving(), record.clone(), 500);
    op.first().unwrap();
    assert!(matches!(
        op.next(IoResult::Values(vec![None, boot_value(4)])),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert!(matches!(
        op.next(vfs_result(VfsEvent::PermitAcquired {
            permit_id: Ulid::from_parts(13, 13)
        })),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let mut summary = sample_summary(false);
    summary.key = "renamed.txt".into();
    summary.delete_pending = true;
    summary.disposition_owner = Some(aruna_core::structs::storage::vfs::StageOwner {
        user: record.owner_user,
        access_key: "AKDEL".into(),
        mount_id: Ulid::nil(),
        scope: aruna_core::structs::storage::vfs::StageScope::User,
    });
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(summary)))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    assert_eq!(
        op.next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
            true
        ))))
        .unwrap(),
        Next::Call(IoCall::Sync)
    );
    assert!(matches!(
        op.next(IoResult::Done),
        Ok(Next::Then { output: true, .. })
    ));
}

#[test]
fn clear_disposition_disarms() {
    use crate::vfs::io::{DispositionInput, VfsDispositionOperation};
    let mut pending = sample_record(None);
    pending.write = false;
    pending.delete_on_close = false;
    pending.delete_pending = true;
    pending.disposition_owner = Some(aruna_core::structs::storage::vfs::StageOwner {
        user: pending.owner_user,
        access_key: "AKDEL".into(),
        mount_id: Ulid::nil(),
        scope: aruna_core::structs::storage::vfs::StageScope::User,
    });

    // SyncDeleteOperation ignores rows from an older boot generation even with same instance_id.
    let mut wrong_boot =
        SyncDeleteOperation::new(pending.scope.clone(), pending.open_id, 5, false, None);
    assert!(matches!(
        wrong_boot.first(),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert_eq!(
        wrong_boot
            .next(IoResult::Values(vec![Some(Value::from(
                pending.to_bytes().expect("encodes"),
            ))]))
            .unwrap(),
        Next::Done(false)
    );

    // Matching boot clears delete_pending + owner and bumps generation atomically.
    let mut clear =
        SyncDeleteOperation::new(pending.scope.clone(), pending.open_id, 4, false, None);
    assert!(matches!(clear.first(), Ok(Next::Call(IoCall::Read(_)))));
    let Next::Call(IoCall::Write(rows)) = clear
        .next(IoResult::Values(vec![Some(Value::from(
            pending.to_bytes().expect("encodes"),
        ))]))
        .unwrap()
    else {
        panic!("expected Write clearing delete_pending");
    };
    let cleared = PendingCloseRecord::from_bytes(rows[0].2.as_ref()).expect("decodes");
    assert!(!cleared.delete_pending);
    assert!(!cleared.wants_delete());
    assert!(cleared.disposition_owner.is_none());
    assert_eq!(cleared.generation, pending.generation + 1);
    assert_eq!(clear.next(IoResult::Done).unwrap(), Next::Done(true));

    // VfsDispositionOperation(pending = false) reads boot, scans CLOSE_TAG, clears row and syncs.
    let mut disp = VfsDispositionOperation::new(DispositionInput {
        context: smb_context(serving(), &pending, 600),
        key: pending.key.clone(),
        kind: HandleKind::File,
        instance_id: pending.instance_id,
        open_id: Ulid::from_parts(99, 99),
        pending: false,
        owner: None,
    });
    disp.first().unwrap();
    assert!(matches!(
        disp.next(granted()),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let permit_disp = Ulid::from_parts(21, 21);
    assert!(matches!(
        disp.next(vfs_result(VfsEvent::PermitAcquired {
            permit_id: permit_disp
        })),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let mut summary = sample_summary(false);
    summary.delete_pending = false;
    assert!(matches!(
        disp.next(vfs_result(VfsEvent::Instance(Some(summary)))),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(matches!(
        disp.next(IoResult::Values(vec![boot_value(4)])),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let mut older_boot = pending.clone();
    older_boot.boot_generation = 3;
    let older_val = Value::from(older_boot.to_bytes().expect("encodes"));
    let row_val = Value::from(pending.to_bytes().expect("encodes"));
    // Older boot row with same instance_id is ignored; only boot 4 row triggers ClearDelete.
    assert!(matches!(
        disp.next(IoResult::Page {
            rows: vec![
                (Key::from(vec![0u8]), older_val),
                (Key::from(vec![1u8]), row_val),
            ],
            next: None,
        }),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        disp.next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
            true
        ))))
        .unwrap(),
        Next::Call(IoCall::Sync)
    );
    let Next::Then { calls, .. } = disp.next(IoResult::Done).unwrap() else {
        panic!("expected permit release after sync");
    };
    assert_eq!(
        calls,
        vec![vfs_call(VfsEffect::ReleasePermit {
            permit_id: permit_disp
        })]
    );

    // Idempotent retry when no rows remain still completes IoCall::Sync before acknowledging.
    let mut retry_disp = VfsDispositionOperation::new(DispositionInput {
        context: smb_context(serving(), &cleared, 610),
        key: cleared.key.clone(),
        kind: HandleKind::File,
        instance_id: cleared.instance_id,
        open_id: Ulid::from_parts(99, 99),
        pending: false,
        owner: None,
    });
    retry_disp.first().unwrap();
    retry_disp.next(granted()).unwrap();
    retry_disp
        .next(vfs_result(VfsEvent::PermitAcquired {
            permit_id: permit_disp,
        }))
        .unwrap();
    let mut clean_summary = sample_summary(false);
    clean_summary.delete_pending = false;
    retry_disp
        .next(vfs_result(VfsEvent::Instance(Some(clean_summary))))
        .unwrap();
    retry_disp
        .next(IoResult::Values(vec![boot_value(4)]))
        .unwrap();
    assert_eq!(
        retry_disp
            .next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
            .unwrap(),
        Next::Call(IoCall::Sync)
    );
    assert!(matches!(
        retry_disp.next(IoResult::Done),
        Ok(Next::Then { .. })
    ));

    // After restart, retrying the cleared row retires it without issuing any delete.
    let mut retry =
        RetryCloseOperation::new(serving(), NodeRouting::default(), cleared.clone(), 900);
    retry.first().unwrap();
    let mut claimed = cleared;
    claimed.generation += 1;
    retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(claimed)))))
        .unwrap();
    // Restarted boot (5 != 4) goes straight to DeleteCloseOperation, skipping VfsRemoveOperation.
    let turn = retry.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    assert_eq!(
        retry
            .next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
            .unwrap(),
        Next::Done(RetryCloseOutcome::Ended)
    );
}

#[test]
fn cancel_beats_retry() {
    // A retry read a deletion that is cancelled before the retry saves its row. The row never got
    // the mark, yet the cancel must change it, or the retry would bring the deletion back.
    use crate::vfs::io::{DispositionInput, VfsDispositionOperation};
    let rows = |record: &PendingCloseRecord| {
        IoResult::Values(vec![Some(Value::from(record.to_bytes().expect("encodes")))])
    };
    let mut leased = sample_record(None);
    (leased.generation, leased.lease_until_ms) = (3, 900);
    let cleared = |record: &PendingCloseRecord| {
        let (scope, open_id) = (record.scope.clone(), record.open_id);
        let mut clear = SyncDeleteOperation::new(scope, open_id, 4, false, None);
        clear.first().unwrap();
        clear.next(rows(record)).unwrap()
    };
    let Next::Call(IoCall::Write(written)) = cleared(&leased) else {
        panic!("expected the row of the running retry to change");
    };
    let cancelled = PendingCloseRecord::from_bytes(written[0].2.as_ref()).expect("decodes");
    assert_eq!(cancelled.generation, 4);
    assert_eq!(cleared(&sample_record(None)), Next::Done(false));

    let mut retried = leased.clone();
    retried.delete_pending = true;
    let mut save = SaveCloseOperation::new(retried, leased.generation);
    save.first().unwrap();
    assert_eq!(save.next(rows(&cancelled)), Err(VfsError::Conflict));

    let scanned = |record: &PendingCloseRecord| {
        let mut cancel = VfsDispositionOperation::new(DispositionInput {
            context: smb_context(serving(), record, 600),
            key: record.key.clone(),
            kind: HandleKind::File,
            instance_id: record.instance_id,
            open_id: Ulid::from_parts(99, 99),
            pending: false,
            owner: None,
        });
        cancel.first().unwrap();
        cancel.next(granted()).unwrap();
        let permit_id = Ulid::from_parts(21, 21);
        let permit = VfsEvent::PermitAcquired { permit_id };
        cancel.next(vfs_result(permit)).unwrap();
        let kept = VfsEvent::Instance(Some(sample_summary(false)));
        cancel.next(vfs_result(kept)).unwrap();
        cancel.next(IoResult::Values(vec![boot_value(4)])).unwrap();
        let row = Value::from(record.to_bytes().expect("encodes"));
        cancel.next(IoResult::Page {
            rows: vec![(Key::from(vec![1u8]), row)],
            next: None,
        })
    };
    assert!(matches!(scanned(&leased), Ok(Next::Call(IoCall::Child(_)))));

    // A retry that publishes has saved the marks it read, so it keeps its row and can retire it.
    let mut publishing = leased.clone();
    publishing.prior_publish = Some(PublishAttempt {
        attempt_id: Ulid::from_parts(6, 6),
        key: leased.key.clone(),
        logical_size: 4,
        expected_edit: None,
    });
    assert_eq!(cleared(&publishing), Next::Done(false));
    assert_eq!(scanned(&publishing), Ok(Next::Call(IoCall::Sync)));
}

#[test]
fn dirty_delete_seals() {
    // Dirty last writer handed off under cancellable delete_pending still seals a checkpoint, so
    // clearing disposition before restart recovers the dirty bytes instead of losing them.
    let mut record = sample_record(None);
    record.write = true;
    record.delete_on_close = false;
    let mut op = EnqueueCloseOperation::new(serving(), record, 500);
    op.seed(55);
    op.first().unwrap();
    op.next(IoResult::Values(vec![None, boot_value(4)]))
        .unwrap();
    op.next(vfs_result(VfsEvent::PermitAcquired {
        permit_id: Ulid::from_parts(30, 30),
    }))
    .unwrap();
    let mut summary = sample_summary(true);
    summary.delete_pending = true;
    summary.writer_count = 1;
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(summary)))))
        .unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::BeginCheckpoint { .. }))
    ));
}

#[test]
fn later_copy_apart() {
    // The instance rests on the copy of an earlier queued close, which goes when that close ends,
    // so a later close gets a copy of its own, with edits made since the first copy or without.
    for sealed_edit in [1, 2] {
        let mut op = EnqueueCloseOperation::new(serving(), sample_record(None), 500);
        op.seed(55);
        op.first().unwrap();
        op.next(IoResult::Values(vec![None, boot_value(4)]))
            .unwrap();
        let permit_id = Ulid::from_parts(30, 30);
        op.next(vfs_result(VfsEvent::PermitAcquired { permit_id }))
            .unwrap();
        let mut found = sealed_instance();
        found.sealed_edit = Some(sealed_edit);
        let earlier = found.stage_id;
        let Ok(Next::Call(IoCall::Effect(effect))) = op.next(answered(Some(found))) else {
            panic!("the close names the earlier copy at edit {sealed_edit}");
        };
        let Effect::Vfs(effect) = *effect else {
            panic!("expected a file server call");
        };
        assert!(matches!(
            *effect,
            VfsEffect::BeginCheckpoint { stage_id, generation: 1, .. } if Some(stage_id) != earlier
        ));
    }
}

#[test]
fn restored_delete_first() {
    // Restart with delete still active honors delete first instead of publishing the checkpoint.
    for held in [true, false] {
        restored_delete(held);
    }
}

/// Retries a queued delete after a restart, whose checkpoint is still on disk when `held`.
fn restored_delete(held: bool) {
    let mut deleting = sample_record(None);
    deleting.delete_pending = true;
    deleting.sealed_checkpoint = Some(SealedClose {
        stage_id: Ulid::from_parts(31, 31),
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut retry_del =
        RetryCloseOperation::new(serving(), NodeRouting::default(), deleting.clone(), 900);
    retry_del.first().unwrap();
    let mut claimed = deleting;
    claimed.generation += 1;
    retry_del
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(claimed)))))
        .unwrap();
    let mut turn = retry_del
        .next(IoResult::Values(vec![boot_value(5)]))
        .unwrap();
    // The checkpoint may be looked up first; whether it is there or not, the delete runs.
    if matches!(turn, Next::Call(IoCall::Effect(_))) {
        let size = if held { 4 } else { 0 };
        let checked = VfsEvent::StageChecked { valid: held, size };
        turn = retry_del.next(vfs_result(checked)).unwrap();
    }
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    // A refused delete keeps the bytes for recovery, unless the final delete took them along.
    let refused = Err::<(), _>(VfsError::Denied);
    let turn = retry_del.next(IoResult::Child(ChildOutcome::new(refused)));
    match held {
        true => assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_))))),
        false => assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_))))),
    }
}

#[test]
fn open_delete_persists() {
    // Per-open FILE_DELETE_ON_CLOSE survives enqueue even when summary.delete_pending is false,
    // and ClearDeleteOperation never erases it.
    let mut record = sample_record(None);
    record.write = false;
    record.delete_on_close = true;
    record.delete_pending = false;
    let mut op = EnqueueCloseOperation::new(serving(), record.clone(), 500);
    op.first().unwrap();
    op.next(IoResult::Values(vec![None, boot_value(4)]))
        .unwrap();
    op.next(vfs_result(VfsEvent::PermitAcquired {
        permit_id: Ulid::from_parts(31, 31),
    }))
    .unwrap();
    let mut summary = sample_summary(false);
    summary.delete_pending = false;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<InstanceSummary>,
        VfsError,
    >(Some(summary)))))
        .unwrap();
    assert!(op.record_wants_delete());

    let mut clear = SyncDeleteOperation::new(record.scope.clone(), record.open_id, 4, false, None);
    clear.first().unwrap();
    let mut both = record;
    both.delete_pending = true;
    let Next::Call(IoCall::Write(rows)) = clear
        .next(IoResult::Values(vec![Some(Value::from(
            both.to_bytes().expect("encodes"),
        ))]))
        .unwrap()
    else {
        panic!("expected Write clearing only delete_pending");
    };
    let updated = PendingCloseRecord::from_bytes(rows[0].2.as_ref()).expect("decodes");
    assert!(!updated.delete_pending);
    assert!(updated.delete_on_close);
    assert!(updated.wants_delete());
}

#[test]
fn handoff_syncs_owner() {
    use crate::vfs::io::{DispositionInput, VfsDispositionOperation};
    use aruna_core::structs::storage::vfs::{StageOwner, StageScope};

    let mut record = sample_record(None);
    record.write = false;
    record.delete_on_close = true;
    record.delete_pending = true;
    let owner_a = StageOwner {
        user: record.owner_user,
        access_key: "AK_A".into(),
        mount_id: Ulid::nil(),
        scope: StageScope::User,
    };
    let owner_b = StageOwner {
        user: UserId::local(Ulid::from_parts(9, 9), RealmId::from_bytes([1; 32])),
        access_key: "AK_B".into(),
        mount_id: Ulid::nil(),
        scope: StageScope::User,
    };
    record.disposition_owner = Some(owner_b.clone());

    // Surviving open clears its disposition while a closed FILE_DELETE_ON_CLOSE keeps
    // delete_pending true and hands off disposition_owner from owner_b to owner_a.
    let mut disp = VfsDispositionOperation::new(DispositionInput {
        context: smb_context(serving(), &record, 620),
        key: record.key.clone(),
        kind: HandleKind::File,
        instance_id: record.instance_id,
        open_id: Ulid::from_parts(88, 88),
        pending: false,
        owner: None,
    });
    disp.first().unwrap();
    disp.next(granted()).unwrap();
    let permit = Ulid::from_parts(22, 22);
    disp.next(vfs_result(VfsEvent::PermitAcquired { permit_id: permit }))
        .unwrap();
    let mut summary = sample_summary(false);
    summary.delete_pending = true;
    summary.disposition_owner = Some(owner_a.clone());
    assert!(matches!(
        disp.next(vfs_result(VfsEvent::Instance(Some(summary)))),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(matches!(
        disp.next(IoResult::Values(vec![boot_value(4)])),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let row_val = Value::from(record.to_bytes().expect("encodes"));
    assert!(matches!(
        disp.next(IoResult::Page {
            rows: vec![(Key::from(vec![1u8]), row_val)],
            next: None,
        }),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        disp.next(IoResult::Child(ChildOutcome::new(Ok::<bool, VfsError>(
            true
        ))))
        .unwrap(),
        Next::Call(IoCall::Sync)
    );
    assert!(matches!(disp.next(IoResult::Done), Ok(Next::Then { .. })));

    // Verify SyncDeleteOperation itself writes owner_a while preserving delete_pending.
    let mut sync = SyncDeleteOperation::new(
        record.scope.clone(),
        record.open_id,
        4,
        true,
        Some(owner_a.clone()),
    );
    sync.first().unwrap();
    let Next::Call(IoCall::Write(rows)) = sync
        .next(IoResult::Values(vec![Some(Value::from(
            record.to_bytes().expect("encodes"),
        ))]))
        .unwrap()
    else {
        panic!("expected Write updating disposition_owner");
    };
    let updated = PendingCloseRecord::from_bytes(rows[0].2.as_ref()).expect("decodes");
    assert!(updated.delete_pending);
    assert_eq!(updated.disposition_owner, Some(owner_a.clone()));
    assert_eq!(updated.generation, record.generation + 1);
    assert_eq!(sync.next(IoResult::Done).unwrap(), Next::Done(true));

    // A live drain while the survivor is still open must NOT retire this delete obligation.
    let mut close = crate::vfs::publish::VfsCloseOperation::new(crate::vfs::publish::CloseInput {
        context: smb_context(serving(), &updated, 650),
        scope: updated.scope.clone(),
        open_id: updated.open_id,
        publish: None,
        stage: None,
    })
    .with_instance(updated.instance_id)
    .with_keep_delete();
    assert!(matches!(close.first(), Ok(Next::Call(IoCall::Effect(_)))));
    assert!(matches!(
        close.next(vfs_result(VfsEvent::Failed(VfsFailure::NotFound))),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let mut held_delete = sample_summary(false);
    held_delete.delete_pending = true;
    held_delete.open_count = 1;
    held_delete.disposition_owner = Some(owner_a.clone());
    assert_eq!(
        close
            .next(vfs_result(VfsEvent::Instance(Some(held_delete.clone()))))
            .unwrap(),
        Next::Done(CloseOutcome::DeleteDeferred)
    );

    let mut live_retry =
        RetryCloseOperation::new(serving(), NodeRouting::default(), updated.clone(), 650);
    live_retry.first().unwrap();
    let mut claimed = updated.clone();
    claimed.generation += 1;
    live_retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(
            claimed.clone(),
        )))))
        .unwrap();
    live_retry
        .next(IoResult::Values(vec![boot_value(4)]))
        .unwrap();
    assert!(matches!(
        live_retry.next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(
            held_delete
        ))))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let marker = sample_prepared(&updated, "", 0);
    assert!(matches!(
        live_retry.next(IoResult::Child(ChildOutcome::new(Ok::<
            PreparedPut,
            PreparePutError,
        >(marker)))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    // Child VfsCloseOperation returns Pending -> SaveCloseOperation retains the row on boot 4.
    let turn = live_retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            CloseOutcome,
            VfsError,
        >(
            CloseOutcome::Pending
        ))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    assert!(matches!(
        live_retry
            .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(3))))
            .unwrap(),
        Next::Done(RetryCloseOutcome::Pending { .. })
    ));

    // After restart on boot 5, recovery deletes the file under replacement owner_a.
    let mut restart =
        RetryCloseOperation::new(serving(), NodeRouting::default(), claimed.clone(), 900);
    restart.first().unwrap();
    claimed.generation = 4;
    restart
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(claimed)))))
        .unwrap();
    // Restarted boot runs VfsRemoveOperation (for top-level key, skipping parent marker).
    let remove_turn = restart.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    assert!(matches!(remove_turn, Next::Call(IoCall::Child(_))));
    assert!(matches!(
        restart
            .next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
            .unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert_eq!(
        restart
            .next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
            .unwrap(),
        Next::Done(RetryCloseOutcome::Ended)
    );
}

#[test]
fn drain_keeps_writer() {
    use crate::vfs::publish::{CloseInput, VfsCloseOperation};

    let stage_id = Ulid::from_parts(36, 36);
    let token = Ulid::from_parts(5, 5);
    let mut record = sample_record(None);
    record.write = true;
    record.delete_on_close = false;
    record.delete_pending = false;
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token,
            predecessor: None,
        },
        handle_id: None,
    });

    // VfsCloseOperation::with_keep_dirty returns Pending when an already-closed writer finds the
    // same dirty attached instance still held by a reopened writer.
    let mut close = VfsCloseOperation::new(CloseInput {
        context: smb_context(serving(), &record, 700),
        scope: record.scope.clone(),
        open_id: record.open_id,
        publish: None,
        stage: None,
    })
    .with_instance(record.instance_id)
    .with_keep_dirty();
    assert!(matches!(close.first(), Ok(Next::Call(IoCall::Effect(_)))));
    assert!(matches!(
        close.next(vfs_result(VfsEvent::Failed(VfsFailure::NotFound))),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let mut live_writer = sample_summary(true);
    live_writer.open_count = 1;
    live_writer.writer_count = 1;
    live_writer.stage_id = Some(stage_id);
    live_writer.generation = 1;
    live_writer.sealed_edit = Some(live_writer.edit_generation);
    assert_eq!(
        close
            .next(vfs_result(VfsEvent::Instance(Some(live_writer.clone()))))
            .unwrap(),
        Next::Done(CloseOutcome::Pending)
    );

    // RetryCloseOperation keeps the row and checkpoint queued when drain runs with a live writer.
    let mut retry =
        RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 700);
    retry.seed(19);
    retry.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation += 1;
    retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(
            claimed.clone(),
        )))))
        .unwrap();
    retry.next(IoResult::Values(vec![boot_value(4)])).unwrap();
    // LookupInstance -> PrepareMarker -> PreparePublish -> OpenCheckpoint -> SavePrior -> Close.
    assert!(matches!(
        retry.next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(
            live_writer
        ))))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let marker = sample_prepared(&record, "", 0);
    assert!(matches!(
        retry.next(IoResult::Child(ChildOutcome::new(Ok::<
            PreparedPut,
            PreparePutError,
        >(marker)))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let publish = sample_prepared(&record, "file.txt", 4);
    assert!(matches!(
        retry.next(IoResult::Child(ChildOutcome::new(Ok::<
            PreparedPut,
            PreparePutError,
        >(publish)))),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert!(matches!(
        retry.next(vfs_result(VfsEvent::CheckpointStream(
            aruna_core::stream::BackendStream::empty(),
        ))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        retry.next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(2)))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    // Child VfsCloseOperation returns Pending -> SaveCloseOperation keeps row + sealed checkpoint.
    let turn = retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            CloseOutcome,
            VfsError,
        >(
            CloseOutcome::Pending
        ))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    assert!(matches!(
        retry
            .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(3))))
            .unwrap(),
        Next::Done(RetryCloseOutcome::Pending { .. })
    ));

    // A restart before the new writer flushes still recovers the earlier sealed bytes.
    let mut restart =
        RetryCloseOperation::new(serving(), NodeRouting::default(), claimed.clone(), 900);
    restart.first().unwrap();
    claimed.generation = 4;
    restart
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(claimed)))))
        .unwrap();
    let check_turn = restart.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    assert!(matches!(
        check_turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::CheckStage { stage_id: id, generation: 1, expected_size: 4 } if id == stage_id))
    ));
}

#[test]
fn drain_waits_disposition() {
    // Live drain between enqueue and disposition clear must keep a closed dirty writer's row
    // pending instead of letting VfsCloseOperation return terminal NotFound.
    let mut record = sample_record(None);
    record.write = true;
    record.delete_on_close = false;
    record.delete_pending = true;
    record.sealed_checkpoint = Some(SealedClose {
        stage_id: Ulid::from_parts(35, 35),
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 700);
    op.first().unwrap();
    let mut claimed = record;
    claimed.generation += 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    // Same live boot (4 == 4) looks up the live instance.
    op.next(IoResult::Values(vec![boot_value(4)])).unwrap();
    let mut summary = sample_summary(true);
    summary.delete_pending = true;
    summary.open_count = 1;
    summary.writer_count = 0;
    // Must persist retry (SaveCloseOperation), NOT run VfsCloseOperation or DeleteClose.
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(summary)))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let done = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(2))))
        .unwrap();
    assert!(matches!(
        done,
        Next::Done(RetryCloseOutcome::Pending { .. })
    ));
}

#[test]
fn restart_quota_keeps() {
    let mut record = sample_record(None);
    let stage_id = Ulid::from_parts(31, 31);
    let token = Ulid::from_parts(5, 5);
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token,
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.seed(15);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    op.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    op.next(vfs_result(VfsEvent::StageChecked {
        valid: true,
        size: 4,
    }))
    .unwrap();
    let watch = Value::from(aruna_core::structs::storage::vfs::encode_token(token).to_vec());
    op.next(IoResult::Values(vec![None, Some(watch)])).unwrap();
    op.next(granted()).unwrap();
    let prepared = sample_prepared(&record, "file.txt", 4);
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        PreparedPut,
        PreparePutError,
    >(prepared))))
        .unwrap();
    op.next(vfs_result(VfsEvent::CheckpointStream(
        aruna_core::stream::BackendStream::empty(),
    )))
    .unwrap();
    op.next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(2))))
        .unwrap();
    // QuotaExceeded on restored sealed PUT keeps the row and checkpoint queued instead of deleting.
    let quota_err = crate::s3::object::put::PutObjectError::QuotaExceeded {
        limit: 10,
        usage: 10,
    };
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(Err::<
            crate::s3::object::put::PutObjectResult,
            crate::s3::object::put::PutObjectError,
        >(quota_err))))
        .unwrap();
    // Next call is SaveCloseOperation (PersistRetry), NOT RemoveCheckpoint or DeleteClose.
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let done = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(3))))
        .unwrap();
    assert!(matches!(
        done,
        Next::Done(RetryCloseOutcome::Pending { .. })
    ));
}

#[test]
fn missing_watch_retains() {
    let mut record = sample_record(None);
    let stage_id = Ulid::from_parts(32, 32);
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    op.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    op.next(vfs_result(VfsEvent::StageChecked {
        valid: true,
        size: 4,
    }))
    .unwrap();
    // Missing watch token (None) must NOT publish; it moves the sealed checkpoint to RetainedStage.
    let turn = op.next(IoResult::Values(vec![None, None])).unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Write(_))));
}

#[test]
fn retires_row_first() {
    let prior = PublishAttempt {
        attempt_id: Ulid::from_parts(40, 40),
        key: "file.txt".into(),
        logical_size: 4,
        expected_edit: None,
    };
    let mut record = sample_record(Some(prior));
    let stage_id = Ulid::from_parts(41, 41);
    record.sealed_checkpoint = Some(SealedClose {
        stage_id,
        generation: 1,
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(5, 5),
            predecessor: None,
        },
        handle_id: None,
    });
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        Option<PendingCloseRecord>,
        VfsError,
    >(Some(claimed)))))
        .unwrap();
    // Restarted boot settles prior receipt as applied.
    op.next(IoResult::Values(vec![boot_value(5)])).unwrap();
    let turn = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<Ulid>,
            VfsError,
        >(Some(
            Ulid::from_parts(42, 42),
        )))))
        .unwrap();
    // Step 1: DeleteCloseOperation runs FIRST.
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    // Step 2: IoCall::Sync commits the row deletion before touching the file on disk.
    assert_eq!(
        op.next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
            .unwrap(),
        Next::Call(IoCall::Sync)
    );
    // Step 3: RemoveCheckpoint reclaims the sealed file only after row deletion synced.
    let turn = op.next(IoResult::Done).unwrap();
    assert!(matches!(
        turn,
        Next::Call(IoCall::Effect(ref effect))
            if matches!(**effect, Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::RemoveCheckpoint { stage_id: id, generation: 1 } if id == stage_id))
    ));
    assert_eq!(
        op.next(vfs_result(VfsEvent::Done)).unwrap(),
        Next::Done(RetryCloseOutcome::Ended)
    );
}

#[test]
fn first_delete_retry() {
    use crate::vfs::publish::{CloseInput, VfsCloseOperation};
    use aruna_core::structs::storage::vfs::{
        NfsStageRecord, StageDisposition, StageOwner, StageScope,
    };
    use aruna_core::vfs_effects::CloseSummary;

    // Non-writer with irrevocable FILE_DELETE_ON_CLOSE queued before CloseOpen ran
    // (summary.delete_pending == false, open_count == 2 with a surviving reader).
    let mut record = sample_record(None);
    record.write = false;
    record.delete_on_close = true;
    record.delete_pending = false;
    let owner = StageOwner {
        user: record.owner_user,
        access_key: record.access_key.clone(),
        mount_id: Ulid::nil(),
        scope: StageScope::User,
    };
    record.disposition_owner = Some(owner.clone());
    let mut retry =
        RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    retry.first().unwrap();
    let mut claimed = record.clone();
    claimed.generation = 1;
    retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<PendingCloseRecord>,
            VfsError,
        >(Some(claimed)))))
        .unwrap();
    retry.next(IoResult::Values(vec![boot_value(4)])).unwrap();
    // Instance still has the original handle + surviving reader; delete_pending is still false.
    let mut summary = sample_summary(false);
    summary.open_count = 2;
    summary.writer_count = 0;
    summary.delete_pending = false;
    let turn = retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            Option<InstanceSummary>,
            VfsError,
        >(Some(summary)))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let prepared = sample_prepared(&record, "file.txt", 0);
    let turn = retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            PreparedPut,
            PreparePutError,
        >(prepared))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    // CloseOpen activates FILE_DELETE_ON_CLOSE, sees surviving reader, and returns Pending.
    // Because delete_on_close is irrevocable, retry MUST retain the row (Pending, NOT Ended).
    let turn = retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            CloseOutcome,
            VfsError,
        >(
            CloseOutcome::Pending
        ))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let done = retry
        .next(IoResult::Child(ChildOutcome::new(Ok::<u64, VfsError>(2))))
        .unwrap();
    assert!(matches!(
        done,
        Next::Done(RetryCloseOutcome::Pending { .. })
    ));

    // Stage handoff to the same owner while delete_pending is true still preserves Pending.
    let stage = NfsStageRecord {
        stage_id: Ulid::from_parts(50, 50),
        handle_id: 7,
        owner: owner.clone(),
        key: record.key.clone(),
        generation: 1,
        checkpoint: "c-1".into(),
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(51, 51),
            predecessor: None,
        },
        source_copies: Vec::new(),
        source_policies: Vec::new(),
        destination_copies: Vec::new(),
        destination_policies: Vec::new(),
        disposition: StageDisposition::Live,
        quota_retry: None,
        foreign_life: None,
        updated_at_ms: 1,
    };
    let mut close = VfsCloseOperation::new(CloseInput {
        context: smb_context(serving(), &record, 900),
        scope: record.scope.clone(),
        open_id: record.open_id,
        publish: None,
        stage: Some(stage.clone()),
    })
    .with_keep_delete()
    .with_successor(owner.clone());
    assert!(matches!(close.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let done = close
        .next(vfs_result(VfsEvent::Closed(CloseSummary {
            instance_id: record.instance_id,
            key: record.key.clone(),
            kind: HandleKind::File,
            remaining_opens: 1,
            remaining_writers: 1,
            delete_pending: true,
            dirty: true,
            detached: None,
            disposition_owner: Some(owner.clone()),
            stage_id: Some(stage.stage_id),
            generation: stage.generation,
            logical_size: 4,
            handle_id: Some(stage.handle_id),
            identity: record.identity.clone(),
            base_version: None,
            edit_generation: 1,
            successor_owner: Some(owner),
        })))
        .unwrap();
    assert_eq!(done, Next::Done(CloseOutcome::DeleteDeferred));
}

#[test]
fn keeps_refused_handoff() {
    use crate::vfs::publish::{CloseInput, VfsCloseOperation};
    use aruna_core::structs::storage::vfs::{
        NfsStageRecord, StageDisposition, StageOwner, StageScope,
    };
    use aruna_core::vfs_effects::CloseSummary;

    let record = sample_record(None);
    let owner = StageOwner {
        user: record.owner_user,
        access_key: record.access_key.clone(),
        mount_id: Ulid::nil(),
        scope: StageScope::User,
    };
    let other_writer = StageOwner {
        user: UserId::new(Ulid::from_parts(77, 77), record.auth.realm_id),
        access_key: "other-key".into(),
        mount_id: Ulid::nil(),
        scope: StageScope::User,
    };
    let stage = NfsStageRecord {
        stage_id: Ulid::from_parts(60, 60),
        handle_id: 9,
        owner: owner.clone(),
        key: record.key.clone(),
        generation: 1,
        checkpoint: "c-9".into(),
        logical_size: 4,
        base: StageBase::Unpublished {
            token: Ulid::from_parts(61, 61),
            predecessor: None,
        },
        source_copies: Vec::new(),
        source_policies: Vec::new(),
        destination_copies: Vec::new(),
        destination_policies: Vec::new(),
        disposition: StageDisposition::Live,
        quota_retry: None,
        foreign_life: None,
        updated_at_ms: 1,
    };

    // Clean foreground delete-on-close with a surviving reader returns DeleteDeferred so the
    // SMB frontend persists the delete obligation before acknowledging the close.
    let mut clean = VfsCloseOperation::new(CloseInput {
        context: smb_context(serving(), &record, 900),
        scope: record.scope.clone(),
        open_id: record.open_id,
        publish: None,
        stage: None,
    })
    .with_keep_delete();
    assert!(matches!(clean.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let done = clean
        .next(vfs_result(VfsEvent::Closed(CloseSummary {
            instance_id: record.instance_id,
            key: record.key.clone(),
            kind: HandleKind::File,
            remaining_opens: 1,
            remaining_writers: 0,
            delete_pending: true,
            dirty: false,
            detached: None,
            disposition_owner: Some(owner.clone()),
            stage_id: None,
            generation: 0,
            logical_size: 0,
            handle_id: None,
            identity: record.identity.clone(),
            base_version: None,
            edit_generation: 0,
            successor_owner: None,
        })))
        .unwrap();
    assert_eq!(done, Next::Done(CloseOutcome::DeleteDeferred));

    // Refused stage handoff while delete_pending is true retains the stage and returns
    // RetainedPending so the durable delete obligation is not retired prematurely.
    let mut close = VfsCloseOperation::new(CloseInput {
        context: smb_context(serving(), &record, 900),
        scope: record.scope.clone(),
        open_id: record.open_id,
        publish: None,
        stage: Some(stage.clone()),
    })
    .with_keep_delete()
    .with_successor(other_writer.clone());
    assert!(matches!(close.first(), Ok(Next::Call(IoCall::Effect(_)))));
    // CloseOpen triggers successor authorization check.
    let turn = close
        .next(vfs_result(VfsEvent::Closed(CloseSummary {
            instance_id: record.instance_id,
            key: record.key.clone(),
            kind: HandleKind::File,
            remaining_opens: 1,
            remaining_writers: 1,
            delete_pending: true,
            dirty: true,
            detached: None,
            disposition_owner: Some(owner),
            stage_id: Some(stage.stage_id),
            generation: stage.generation,
            logical_size: 4,
            handle_id: Some(stage.handle_id),
            identity: record.identity.clone(),
            base_version: None,
            edit_generation: 1,
            successor_owner: Some(other_writer),
        })))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    // Successor authorization is denied -> stage moves to RetainedStage, syncs, emits RetainInstance.
    let turn = close
        .next(IoResult::Child(ChildOutcome::new(Err::<
            crate::vfs::policy::VfsGrant,
            VfsError,
        >(
            VfsError::Denied
        ))))
        .unwrap();
    assert!(matches!(turn, Next::Call(IoCall::Child(_))));
    let turn = close
        .next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
        .unwrap();
    assert_eq!(turn, Next::Call(IoCall::Sync));
    let turn = close.next(IoResult::Done).unwrap();
    match turn {
        Next::Then { output, calls } => {
            assert_eq!(output, CloseOutcome::RetainedPending(stage.stage_id));
            assert_eq!(calls.len(), 1);
        }
        other => panic!("expected RetainedPending with RetainInstance, got {other:?}"),
    }
}

/// The instance of a queued close whose sealed bytes are all it holds, over the committed life 11
/// at version 12.
fn sealed_instance() -> InstanceSummary {
    let life_id = Ulid::from_parts(11, 11);
    InstanceSummary {
        identity: HandleIdentity::File(FileIdentity::Committed { life_id }),
        base_version: Some(Ulid::from_parts(12, 12)),
        stage_id: Some(Ulid::from_parts(70, 70)),
        generation: 1,
        sealed_edit: Some(2),
        ..sample_summary(true)
    }
}

/// The queued close of `sealed_instance`.
fn sealed_record() -> PendingCloseRecord {
    PendingCloseRecord {
        identity: sealed_instance().identity,
        sealed_checkpoint: Some(SealedClose {
            stage_id: Ulid::from_parts(70, 70),
            generation: 1,
            logical_size: 4,
            base: StageBase::Committed {
                version_id: Ulid::from_parts(12, 12),
                life_id: Ulid::from_parts(11, 11),
            },
            handle_id: None,
        }),
        ..sample_record(None)
    }
}

fn answered<T: Send + std::fmt::Debug + PartialEq + 'static>(value: T) -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<T, VfsError>(value)))
}

/// The head of the file at `version` of its life, with no token.
fn head_rows(version: u64) -> IoResult {
    let version = Ulid::from_parts(version, u128::from(version));
    let life = Some(Ulid::from_parts(11, 11));
    let head = CurrentVersionPointer::new(version).with_life(life);
    let head = Value::from(head.to_bytes().unwrap());
    IoResult::Values(vec![Some(head), None])
}

type RetryTurn = Result<Next<RetryCloseOutcome>, VfsError>;

/// Runs a retry of `sealed_record` until its instance, now `found`, is looked up again after the
/// publication was refused with `error`.
fn retry_refused(found: InstanceSummary, error: VfsError) -> (RetryCloseOperation, RetryTurn) {
    let record = sealed_record();
    let mut op = RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
    op.first().unwrap();
    op.next(answered(Some(record.clone()))).unwrap();
    op.next(IoResult::Values(vec![boot_value(4)])).unwrap();
    op.next(answered(Some(sealed_instance()))).unwrap();
    for (key, size) in [("", 0), ("file.txt", 4)] {
        let prepared = Ok::<_, PreparePutError>(sample_prepared(&record, key, size));
        op.next(IoResult::Child(ChildOutcome::new(prepared)))
            .unwrap();
    }
    let stream = aruna_core::stream::BackendStream::empty();
    op.next(vfs_result(VfsEvent::CheckpointStream(stream)))
        .unwrap();
    op.next(answered(2_u64)).unwrap();
    let refused = Err::<CloseOutcome, _>(error);
    let turn = op.next(IoResult::Child(ChildOutcome::new(refused)));
    let scope = record.scope.clone();
    let permit = VfsEffect::AcquirePermit { scope };
    assert_eq!(turn, Ok(Next::Call(vfs_call(permit))));
    let permit_id = Ulid::from_parts(80, 80);
    op.next(vfs_result(VfsEvent::PermitAcquired { permit_id }))
        .unwrap();
    let turn = op.next(vfs_result(VfsEvent::Instance(Some(found))));
    (op, turn)
}

/// Runs a retry of `sealed_record` until its instance, now `found`, is looked up again after the
/// publication was refused with a conflict.
fn refused_retry(found: InstanceSummary) -> (RetryCloseOperation, RetryTurn) {
    retry_refused(found, VfsError::Conflict)
}

/// Ends a retry that gives its permit back before it changes its row.
fn released_retry(mut op: RetryCloseOperation, turn: RetryTurn) -> RetryCloseOperation {
    let permit_id = Ulid::from_parts(80, 80);
    let release = VfsEffect::ReleasePermit { permit_id };
    assert_eq!(turn, Ok(Next::Call(vfs_call(release))));
    let turn = op.next(vfs_result(VfsEvent::Done));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    op
}

#[test]
fn lost_base_retains() {
    // Another version replaced the base, so no retry can pass: recovery keeps the bytes first,
    // then the instance leaves the name and the queued close ends.
    let (mut op, turn) = refused_retry(sealed_instance());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let Ok(Next::Call(IoCall::Write(rows))) = op.next(head_rows(13)) else {
        panic!("the sealed bytes are kept for recovery");
    };
    let kept = NfsStageRecord::from_bytes(rows[0].2.as_ref()).unwrap();
    assert_eq!((kept.key.as_str(), kept.generation), ("file.txt", 1));
    assert_eq!(op.next(IoResult::Done), Ok(Next::Call(IoCall::Sync)));
    let retain = VfsEffect::RetainInstance {
        scope: sealed_record().scope,
        instance_id: 9,
        stage_id: Ulid::from_parts(70, 70),
        generation: 1,
        reason: DetachReason::LostLife,
    };
    let turn = op.next(IoResult::Done);
    assert_eq!(turn, Ok(Next::Call(vfs_call(retain))));
    let turn = op.next(vfs_result(VfsEvent::Done));
    let turn = released_retry(op, turn).next(answered(()));
    assert_eq!(turn, Ok(Next::Done(RetryCloseOutcome::Ended)));
}

#[test]
fn passing_conflict_waits() {
    // While the base holds, a writer joined or newer edits exist, the close stays queued.
    let (mut op, turn) = refused_retry(sealed_instance());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let turn = op.next(head_rows(12));
    let mut waiting = vec![(op, turn)];
    let (mut joined, mut edited) = (sealed_instance(), sealed_instance());
    (joined.open_count, joined.writer_count) = (1, 1);
    edited.edit_generation += 1;
    waiting.extend([joined, edited].map(refused_retry));
    for (op, turn) in waiting {
        let turn = released_retry(op, turn).next(answered(3_u64));
        assert!(matches!(
            turn,
            Ok(Next::Done(RetryCloseOutcome::Pending { .. }))
        ));
    }
}

#[test]
fn refused_retry_retains() {
    // A same-boot permission refusal moves an unchanged sealed close straight to recovery and
    // keeps waiting if a new writer already joined the instance.
    let (mut op, turn) = retry_refused(sealed_instance(), VfsError::Denied);
    let Ok(Next::Call(IoCall::Write(rows))) = turn else {
        panic!("the refused bytes are kept for recovery");
    };
    let kept = NfsStageRecord::from_bytes(rows[0].2.as_ref()).unwrap();
    assert_eq!((kept.key.as_str(), kept.generation), ("file.txt", 1));
    assert_eq!(op.next(IoResult::Done), Ok(Next::Call(IoCall::Sync)));
    let retain = VfsEffect::RetainInstance {
        scope: sealed_record().scope,
        instance_id: 9,
        stage_id: Ulid::from_parts(70, 70),
        generation: 1,
        reason: DetachReason::LostLife,
    };
    assert_eq!(op.next(IoResult::Done), Ok(Next::Call(vfs_call(retain))));
    let turn = op.next(vfs_result(VfsEvent::Done));
    let turn = released_retry(op, turn).next(answered(()));
    assert_eq!(turn, Ok(Next::Done(RetryCloseOutcome::Ended)));

    let mut joined = sealed_instance();
    (joined.open_count, joined.writer_count) = (1, 1);
    let (op, turn) = retry_refused(joined, VfsError::Denied);
    let turn = released_retry(op, turn).next(answered(3_u64));
    assert!(matches!(
        turn,
        Ok(Next::Done(RetryCloseOutcome::Pending { .. }))
    ));
}

#[test]
fn saved_delete_waits() {
    // A new file is marked for deletion and then saved, as an NFS program goes on reading it. The
    // queued delete waits for that program, and after a restart it deletes the saved file.
    let mut record = sample_record(None);
    (record.write, record.delete_on_close) = (false, true);
    let retried = |boot| {
        let mut op =
            RetryCloseOperation::new(serving(), NodeRouting::default(), record.clone(), 900);
        op.first().unwrap();
        op.next(answered(Some(record.clone()))).unwrap();
        op.next(IoResult::Values(vec![boot_value(boot)])).unwrap();
        op
    };
    let mut op = retried(4);
    let life_id = Ulid::from_parts(5, 5);
    let held = InstanceSummary {
        identity: HandleIdentity::File(FileIdentity::Committed { life_id }),
        delete_pending: true,
        open_count: 1,
        ..sample_summary(false)
    };
    op.next(answered(Some(held))).unwrap();
    let marker = Ok::<_, PreparePutError>(sample_prepared(&record, "", 0));
    op.next(IoResult::Child(ChildOutcome::new(marker))).unwrap();
    op.next(answered(CloseOutcome::DeleteDeferred)).unwrap();
    let turn = op.next(answered(3_u64));
    assert!(matches!(
        turn,
        Ok(Next::Done(RetryCloseOutcome::Pending { .. }))
    ));

    // The row still names the file as it was before the save.
    let mut op = retried(5);
    let stale = Err::<(), _>(VfsError::StaleHandle);
    op.next(IoResult::Child(ChildOutcome::new(stale))).unwrap();
    let turn = op.next(answered(()));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = op.next(answered(()));
    assert_eq!(turn, Ok(Next::Done(RetryCloseOutcome::Ended)));
}
