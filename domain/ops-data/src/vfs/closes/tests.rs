//! Unit tests for durable SMB pending close queuing, checkpoint sealing, CAS leasing,
//! post-restart recovery, failure classification and bounded draining.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::CurrentVersionPointer;
use aruna_core::structs::storage::multipart::MultipartChecksumType;
use aruna_core::structs::storage::object_read::ObjectInfo;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, HandleIdentity, HandleKind, PendingCloseRecord, PublishAttempt,
    SealedClose, StageBase, VfsBootState, VfsRecord,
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

