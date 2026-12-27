//! Shared helpers and retry classification for durable SMB pending closes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod drain;
mod enqueue;
mod retry;
mod store;

use std::time::Duration;

use aruna_core::backoff::capped_backoff;
use aruna_core::calls::{IoCall, IoResult};
use aruna_core::effects::Effect;
use aruna_core::id::NodeId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, HandleIdentity, NfsMountTarget, PendingCloseRecord, PublishAttempt,
    StageBase,
};
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::vfs_effects::{InstanceSummary, VfsEffect, VfsEvent, VfsFailure, VfsProtocol};
use tracing::warn;
use ulid::Ulid;

use super::policy::VfsAccessContext;
use super::publish::CloseOutcome;
use super::{VfsError, vfs_call, vfs_event};
use crate::replication::live_queue::CompletePutInput;

pub use drain::{DrainClosesOperation, DrainClosesOutcome};
pub use enqueue::EnqueueCloseOperation;
pub use retry::{RetryCloseOperation, RetryCloseOutcome};
pub use store::SettlePublishOperation;
pub(crate) use store::SyncDeleteOperation;
use store::{ClaimCloseOperation, DeleteCloseOperation, InsertCloseOperation, SaveCloseOperation};

/// First and longest pause between durable retries of a transiently failed close.
pub const CLOSE_RETRY_MIN: Duration = Duration::from_millis(50);
pub const CLOSE_RETRY_MAX: Duration = Duration::from_secs(300);
/// Backoff step cap covering 50ms up to 300s.
const CLOSE_BACKOFF_STEPS: u32 = 13;
/// Single-flight lease held while one worker executes a durable pending close retry.
pub const CLOSE_LEASE_MS: u64 = 60_000;

/// Capped exponential backoff delay for pending close retry attempt `attempts`.
pub fn close_retry_delay(attempts: u32) -> Duration {
    capped_backoff(
        CLOSE_RETRY_MIN,
        CLOSE_RETRY_MAX,
        attempts.min(CLOSE_BACKOFF_STEPS),
        0,
    )
}

/// True when the closing open publishes dirty bytes itself: it is the last writer, with no
/// pending delete and a live name left.
pub fn owns_publish(write: bool, delete_on_close: bool, summary: &InstanceSummary) -> bool {
    let deleting = summary.delete_pending || delete_on_close;
    let last = summary.writer_count <= 1 && !deleting && summary.detached.is_none();
    write && summary.dirty && last
}

/// True when a close failure may still pass on a later retry; any other failure ends it.
/// Matches both top-level errors produced by `From<VfsFailure>` and wrapped `VfsError::Vfs`.
pub fn is_transient_close(error: &VfsError) -> bool {
    match error {
        VfsError::Unavailable(_)
        | VfsError::Storage(_)
        | VfsError::NoSpace
        | VfsError::ShareViolation
        | VfsError::LockConflict
        | VfsError::DeletePending
        | VfsError::VaultLocked
        | VfsError::Conflict => true,
        VfsError::Vfs(failure) => match failure {
            VfsFailure::Io(_)
            | VfsFailure::Unconfigured
            | VfsFailure::NoSpace
            | VfsFailure::ShareViolation
            | VfsFailure::LockConflict
            | VfsFailure::DeletePending
            | VfsFailure::VaultFenced(_)
            | VfsFailure::Conflict => true,
            VfsFailure::NotFound
            | VfsFailure::Overflow
            | VfsFailure::CounterExhausted
            | VfsFailure::CorruptStage(_)
            | VfsFailure::LockOrder => false,
        },
        VfsError::Denied
        | VfsError::NotFound
        | VfsError::InvalidName
        | VfsError::NameTooLong
        | VfsError::NotEmpty
        | VfsError::Exists
        | VfsError::IsDirectory
        | VfsError::NotDirectory
        | VfsError::ReadOnly
        | VfsError::Distributed
        | VfsError::KeyRequired
        | VfsError::Quarantined
        | VfsError::QuotaExceeded
        | VfsError::StaleHandle
        | VfsError::ExpiredHandle
        | VfsError::BadCookie
        | VfsError::CorruptStage
        | VfsError::CrossExport => false,
    }
}

/// True once a retry ended the close. Dirty bytes or deferred delete obligations whose row still
/// owns recovery keep retrying, as does a transient failure.
pub fn close_retry_done(result: Result<(CloseOutcome, bool), VfsError>) -> bool {
    match result {
        Ok((
            CloseOutcome::Pending | CloseOutcome::DeleteDeferred | CloseOutcome::RetainedPending(_),
            true,
        )) => false,
        Ok(_) => true,
        Err(error) => !is_transient_close(&error),
    }
}

/// Builds the post-PUT completion input for a publication attempt settled as applied.
pub fn completion_input(
    serving: (NodeId, RealmId),
    record: &PendingCloseRecord,
    prior: &PublishAttempt,
    version_id: Ulid,
) -> CompletePutInput {
    let (node_id, realm_id) = serving;
    CompletePutInput {
        realm_id,
        node_id,
        auth: record.auth.clone(),
        group_id: record.group_id,
        bucket: record.scope.bucket.clone(),
        key: prior.key.clone(),
        version_id,
        size_bytes: prior.logical_size,
    }
}

pub(super) fn smb_context(
    serving: (NodeId, RealmId),
    record: &PendingCloseRecord,
    now_ms: u64,
) -> VfsAccessContext {
    let (node_id, realm_id) = serving;
    VfsAccessContext {
        realm_id,
        node_id,
        access_key: record.access_key.clone(),
        protocol: VfsProtocol::Smb,
        target: NfsMountTarget::Bucket {
            bucket: record.scope.bucket.clone(),
            bucket_incarnation: record.scope.incarnation,
        },
        read_only: false,
        now_ms,
    }
}

pub(super) fn arm_drain_call() -> IoCall {
    IoCall::Effect(Box::new(Effect::Task(TaskEffect::ShortenTimer {
        key: TaskKey::DrainVfsCloses,
        after: CLOSE_RETRY_MIN,
    })))
}

pub(super) fn stage_base_of(
    summary: &InstanceSummary,
    fallback_version: Option<Ulid>,
) -> Result<StageBase, VfsError> {
    match &summary.identity {
        HandleIdentity::File(FileIdentity::Committed { life_id }) => {
            let Some(version_id) = summary.base_version.or(fallback_version) else {
                return Err(VfsError::Unavailable("publish preparation busy".into()));
            };
            Ok(StageBase::Committed {
                version_id,
                life_id: *life_id,
            })
        }
        HandleIdentity::File(FileIdentity::Unpublished { token, predecessor }) => {
            Ok(StageBase::Unpublished {
                token: *token,
                predecessor: *predecessor,
            })
        }
        HandleIdentity::Directory(_) => Err(VfsError::IsDirectory),
    }
}

pub(super) fn abort_draft(draft: &mut Option<(BucketScope, u64, Ulid, u64)>) -> Vec<IoCall> {
    let Some((scope, instance_id, stage_id, generation)) = draft.take() else {
        return Vec::new();
    };
    vec![
        vfs_call(VfsEffect::AbortCheckpoint {
            scope,
            instance_id,
            stage_id,
            generation,
        }),
        vfs_call(VfsEffect::RemoveCheckpoint {
            stage_id,
            generation,
        }),
    ]
}

pub(super) fn log_cleanup(
    result: IoResult,
    allow_conflict: bool,
    label: &str,
) -> Result<(), VfsError> {
    match vfs_event(result) {
        Ok(VfsEvent::Done) | Err(VfsError::Vfs(VfsFailure::NotFound)) => Ok(()),
        Err(VfsError::Conflict) if allow_conflict => Ok(()),
        Ok(other) => Err(super::unexpected(&other)),
        Err(error) => {
            warn!(error = %error, label, "Close checkpoint cleanup failed");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
