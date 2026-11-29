//! Unit tests for retained stage admin recovery operations: listing, deletion and publication.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::vfs::{
    DetachReason, NfsStageRecord, StageBase, StageDisposition, StageOwner, StageScope,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent};

use super::*;
use crate::s3::bucket::key::test_rows::authority_rows;
use crate::s3::object::put::{PutObjectError, PutObjectResult};
use crate::vfs::handles_tests::{asked, context, granted, id, user};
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

