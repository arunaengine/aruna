//! Unit tests for retained stage admin recovery operations: listing, deletion and publication.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{
    DetachReason, NfsStageRecord, StageBase, StageDisposition, StageOwner, StageScope,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent};

use super::*;
use crate::s3::bucket::key::test_rows::authority_rows;
use crate::s3::object::put::{PutObjectError, PutObjectResult};
use crate::vfs::handles_tests::{asked, context, grant, granted, id, user};
use crate::vfs::hosts::tests::{row, stranger};
use crate::vfs::mutate::tests::stored;

fn retained(generation: u64) -> NfsStageRecord {
    NfsStageRecord {
        stage_id: id(12),
        handle_id: 4,
        owner: StageOwner {
            user: user(),
            access_key: "KEY1".to_string(),
            mount_id: id(13),
            scope: StageScope::User,
        },
        key: "p/a".to_string(),
        generation,
        checkpoint: "c".to_string(),
        logical_size: 5,
        base: StageBase::Unpublished {
            token: id(6),
            predecessor: None,
        },
        source_copies: Vec::new(),
        source_policies: Vec::new(),
        destination_copies: Vec::new(),
        destination_policies: Vec::new(),
        disposition: StageDisposition::Retained {
            reason: DetachReason::LostLife,
        },
        quota_retry: None,
        foreign_life: None,
        updated_at_ms: 1,
    }
}

fn admin() -> StageAdmin {
    StageAdmin {
        context: context(),
        bucket: "bucket".to_string(),
    }
}

fn admitted<O: Operation<Error = VfsError>>(
    operation: &mut O,
    admins: &[UserId],
) -> Result<Next<O::Output>, VfsError> {
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    let info = aruna_test_harness::s3::bucket_info(id(3), stranger());
    let values = authority_rows(&info, None, admins);
    operation.next(IoResult::Values(
        values.into_iter().map(|(_, value)| value).collect(),
    ))
}

#[test]
fn stage_admin_fenced() {
    let mut outsider = DeleteStageOperation::new(admin(), id(12), 2);
    assert_eq!(admitted(&mut outsider, &[]), Err(VfsError::Denied));

    let mut stale = DeleteStageOperation::new(admin(), id(12), 3);
    assert!(matches!(
        admitted(&mut stale, &[user()]),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert_eq!(
        stale.next(IoResult::Values(vec![row(&retained(2))])),
        Err(VfsError::Conflict)
    );

    let mut operation = DeleteStageOperation::new(admin(), id(12), 2);
    admitted(&mut operation, &[user()]).unwrap();
    let turn = operation.next(IoResult::Values(vec![row(&retained(2))]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Delete(_)))));
    let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
        panic!("expected the file removal after the commit");
    };
    let remove = VfsEffect::RemoveCheckpoint {
        stage_id: id(12),
        generation: 2,
    };
    assert_eq!(
        asked(&Ok::<_, VfsError>(Next::<()>::Call(
            calls.into_iter().next().unwrap()
        ))),
        remove
    );
}

#[test]
fn publish_stage_completes() {
    let mut op = PublishStageOperation::new(PublishStageInput {
        admin: admin(),
        stage_id: id(12),
        generation: 2,
        expected_head: None,
        expected_life: None,
        destination: Some("recovered/a".to_string()),
        routing: NodeRouting::default(),
    });
    assert!(matches!(
        admitted(&mut op, &[user()]),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    // Reads retained stage, authorizes target Put, prepares Put config, opens checkpoint.
    assert!(matches!(
        op.next(IoResult::Values(vec![row(&retained(2))])),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        op.next(granted()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let prepared = PreparedPut {
        user_id: user(),
        group_id: id(3),
        realm_id: context().realm_id,
        node_id: context().node_id,
        bucket: "bucket".to_string(),
        key: "recovered/a".to_string(),
        content_length: 5,
        exists: false,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: NodeRouting::default().snapshot(id(3)),
    };
    let prep_res = IoResult::Child(ChildOutcome::new(Ok::<_, PreparePutError>(prepared)));
    let Ok(Next::Call(IoCall::Effect(effect))) = op.next(prep_res) else {
        panic!("expected OpenCheckpoint effect");
    };
    assert!(matches!(
        *effect,
        Effect::Vfs(ref vfs) if matches!(
            **vfs,
            VfsEffect::OpenCheckpoint { stage_id, generation: 2, expected_size: 5 } if stage_id == id(12)
        )
    ));
    let stream_res = IoResult::Event(Box::new(Event::Vfs(Box::new(VfsEvent::CheckpointStream(
        BackendStream::empty(),
    )))));
    assert!(matches!(
        op.next(stream_res),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let put_res = IoResult::Child(ChildOutcome::new(Ok::<_, PutObjectError>(
        PutObjectResult {
            version_id: id(14),
            ..stored()
        },
    )));
    let Ok(Next::Then { output, calls }) = op.next(put_res) else {
        panic!("expected post-put sync, checkpoint removal and completion");
    };
    assert_eq!(output.version_id, id(14));
    assert_eq!(output.key, "recovered/a");
    assert_eq!(calls.len(), 3);
    assert!(matches!(calls[0], IoCall::Sync));
    assert!(matches!(calls[1], IoCall::Effect(_)));
    assert!(matches!(calls[2], IoCall::Child(_)));
}

/// A stage older than the head it replaces gets a version minted at publication, so removing
/// a later delete marker falls back to the published bytes and not to the replaced head.
#[test]
fn publish_mints_version() {
    let mut op = PublishStageOperation::new(PublishStageInput {
        admin: admin(),
        stage_id: id(12),
        generation: 2,
        expected_head: Some(id(14)),
        expected_life: None,
        destination: None,
        routing: NodeRouting::default(),
    });
    admitted(&mut op, &[user()]).unwrap();
    op.next(IoResult::Values(vec![row(&retained(2))])).unwrap();
    let prepare = PreparePutOperation::new(PreparePutInput {
        realm_id: context().realm_id,
        node_id: context().node_id,
        user_id: user(),
        bucket: "bucket".to_string(),
        key: "p/a".to_string(),
        content_length: 5,
        exists: true,
        preassigned_version_id: None,
        routing: NodeRouting::default(),
    })
    .with_bucket(grant().bucket);
    assert_eq!(op.next(granted()), Ok(Next::Call(IoCall::child(prepare))));
}
