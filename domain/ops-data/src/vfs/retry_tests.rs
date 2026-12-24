//! Unit tests for sans-IO quota retry of writerless checkpoints and combined VFS sweeps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, HandleIdentity, HandleKind, NfsMountBinding, NfsMountTarget,
    NfsStageRecord, QuotaRetry, StageBase, StageDisposition, StageOwner, StageScope,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{InstanceSummary, VfsEffect, VfsEvent, VfsProtocol};
use ulid::Ulid;

use super::*;
use crate::s3::object::put::prepare::{PreparePutError, PreparedPut};

fn id(seed: u8) -> Ulid {
    Ulid::from_bytes([seed; 16])
}

fn serving() -> (NodeId, RealmId) {
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    (node_id, RealmId::from_bytes([1; 32]))
}

fn scope() -> BucketScope {
    BucketScope::new("bucket", 7)
}

fn stage(mount_id: Ulid) -> NfsStageRecord {
    let realm_id = serving().1;
    NfsStageRecord {
        stage_id: id(12),
        handle_id: 4,
        owner: StageOwner {
            user: UserId::new(id(1), realm_id),
            access_key: "KEY1".to_string(),
            mount_id,
            scope: StageScope::User,
        },
        key: "p/a".to_string(),
        generation: 2,
        checkpoint: "c-2".to_string(),
        logical_size: 5,
        base: StageBase::Unpublished {
            token: id(6),
            predecessor: None,
        },
        source_copies: Vec::new(),
        source_policies: Vec::new(),
        destination_copies: Vec::new(),
        destination_policies: Vec::new(),
        disposition: StageDisposition::Live,
        quota_retry: Some(QuotaRetry {
            attempts: 1,
            next_at_ms: 10,
        }),
        foreign_life: None,
        updated_at_ms: 1,
    }
}

fn binding(target: NfsMountTarget) -> NfsMountBinding {
    NfsMountBinding {
        mount_id: id(13),
        host_id: id(14),
        owner: UserId::new(id(1), serving().1),
        access_key: "MOUNT".to_string(),
        group_id: id(15),
        target,
        read_only: true,
        allowed_networks: Vec::new(),
        display_uid: 0,
        display_gid: 0,
        mode: 0o755,
        created_at_ms: 1,
        revoked_at_ms: None,
    }
}

fn instance() -> InstanceSummary {
    InstanceSummary {
        instance_id: 9,
        key: "p/a".to_string(),
        kind: HandleKind::File,
        handle_id: Some(4),
        identity: HandleIdentity::File(FileIdentity::Unpublished {
            token: id(6),
            predecessor: None,
        }),
        logical_size: 5,
        base_limit: 0,
        dirty: true,
        delete_pending: false,
        disposition_owner: None,
        open_count: 0,
        writer_count: 0,
        detached: None,
        stage_id: Some(id(12)),
        generation: 2,
        change: 0,
        base_version: None,
        edit_generation: 3,
        allows_delete: true,
        sealed_edit: Some(3),
        draft: None,
    }
}

#[test]
fn smb_owner_access() {
    let access = owner_access(serving(), &scope(), &stage(Ulid::nil()), None, 50)
        .expect("the SMB successor keeps its bucket share");
    assert_eq!(access.protocol, VfsProtocol::Smb);
    assert_eq!(access.access_key, "KEY1");
    assert!(!access.read_only);
    assert_eq!(access.bucket_scope(), Some(("bucket", 7)));
}

#[test]
fn nfs_owner_access() {
    let mounted = binding(NfsMountTarget::for_bucket("bucket", 7).unwrap());
    let nfs = stage(id(13));
    let access = owner_access(serving(), &scope(), &nfs, Some(&mounted), 50)
        .expect("the NFS owner keeps its mount");
    assert_eq!(access.protocol, VfsProtocol::Nfs);
    assert_eq!(access.access_key, "KEY1");
    assert!(access.read_only);
    assert_eq!(access.target, mounted.target);
    assert!(owner_access(serving(), &scope(), &nfs, None, 50).is_none());
    let other = binding(NfsMountTarget::for_bucket("bucket", 8).unwrap());
    assert!(owner_access(serving(), &scope(), &nfs, Some(&other), 50).is_none());
}

#[test]
fn sealed_edit_gate() {
    let record = stage(Ulid::nil());
    assert_eq!(seal_state(&instance(), &record), Seal::Current(3));
    let edited = InstanceSummary {
        edit_generation: 4,
        ..instance()
    };
    assert_eq!(seal_state(&edited, &record), Seal::Stale);
    let writing = InstanceSummary {
        writer_count: 1,
        edit_generation: 4,
        ..instance()
    };
    assert_eq!(seal_state(&writing, &record), Seal::Held);
    // A queued close sealed the instance further than its row names.
    let ahead = InstanceSummary {
        generation: 3,
        ..instance()
    };
    assert_eq!(seal_state(&ahead, &record), Seal::Stale);
    let rebound = InstanceSummary {
        stage_id: Some(id(13)),
        ..instance()
    };
    assert_eq!(seal_state(&rebound, &record), Seal::Held);
    let unsealed = InstanceSummary {
        sealed_edit: None,
        ..instance()
    };
    assert_eq!(seal_state(&unsealed, &record), Seal::Held);
}

#[test]
fn quota_refusal_reschedules() {
    let mut op = RetryStageOperation::new(serving(), scope(), 4, NodeRouting::default(), 50);
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
    let stage_res = IoResult::Child(ChildOutcome::new(Ok::<_, VfsError>(Some(stage(
        Ulid::nil(),
    )))));
    assert!(matches!(
        op.next(stage_res),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let inst_res = IoResult::Child(ChildOutcome::new(Ok::<_, VfsError>(Some(instance()))));
    assert!(matches!(
        op.next(inst_res),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let prepared = PreparedPut {
        user_id: UserId::new(id(1), serving().1),
        group_id: id(15),
        realm_id: serving().1,
        node_id: serving().0,
        bucket: "bucket".to_string(),
        key: "p/a".to_string(),
        content_length: 5,
        exists: false,
        preassigned_version_id: None,
        quota_ceiling: Some(10),
        routing: NodeRouting::default().snapshot(id(15)),
    };
    let prep_res = IoResult::Child(ChildOutcome::new(Ok::<_, PreparePutError>(prepared)));
    let Ok(Next::Call(IoCall::Effect(effect))) = op.next(prep_res) else {
        panic!("expected OpenCheckpoint effect");
    };
    assert!(matches!(
        *effect,
        Effect::Vfs(ref vfs) if matches!(**vfs, VfsEffect::OpenCheckpoint { .. })
    ));
    let opened = IoResult::Event(Box::new(Event::Vfs(Box::new(VfsEvent::CheckpointStream(
        BackendStream::empty(),
    )))));
    assert!(matches!(op.next(opened), Ok(Next::Call(IoCall::Child(_)))));
    // QuotaExceeded from VfsPublishOperation triggers QuotaStageOperation::reschedule directly.
    let quota_err = IoResult::Child(ChildOutcome::new(Err::<Published, _>(
        VfsError::QuotaExceeded,
    )));
    assert!(matches!(
        op.next(quota_err),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let resched_done = IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(())));
    assert_eq!(
        op.next(resched_done),
        Ok(Next::Done(RetryStageOutcome::Rescheduled))
    );
}
