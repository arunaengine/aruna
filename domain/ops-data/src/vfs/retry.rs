//! Sans-IO retry of quota-blocked writerless checkpoints and combined file server sweep.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, EnrolledHostRecord, NfsMountBinding, NfsMountTarget, NfsStageRecord,
    StageBase, StageDisposition,
};
use aruna_core::vfs_effects::{InstanceSummary, VfsEffect, VfsEvent, VfsProtocol};
use tracing::{debug, info, warn};

use super::hosts::LookupHostOperation;
use super::io::{CommitInput, InstanceTarget, LookupInstanceOperation, VfsCommitOperation};
use super::mounts::LookupMountOperation;
use super::policy::VfsAccessContext;
use super::publish::{PublishInput, Published, QuotaStageOperation, VfsPublishOperation};
use super::recovery::{SweepOutcome, SweepTombstonesOperation};
use super::stages::LiveStageOperation;
use super::{
    STAGE_RETENTION_MS, TOMBSTONE_RETENTION_MS, VfsError, unexpected, vfs_call, vfs_event,
};
use crate::s3::object::put::prepare::{
    PreparePutError, PreparePutInput, PreparePutOperation, PreparedPut,
};

/// How the live instance stands against the sealed checkpoint a retry streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seal {
    /// The checkpoint holds every edit; publication is fenced at this edit.
    Current(u64),
    /// Edits after the seal live only in the overlay and are sealed before publication.
    Stale,
    /// A writer holds the instance, or it no longer carries this sealed generation.
    Held,
}

/// What one quota-blocked stage retry did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryStageOutcome {
    /// Stage was published as a new committed version.
    Published,
    /// Group quota still refused publication; stage was rescheduled.
    Rescheduled,
    /// Owner admission or name life was lost; stage was retained for recovery.
    Retained,
    /// A writer holds the stage again or moved it on.
    Held,
    /// Newer overlay edits were sealed into the next generation for the next sweep.
    Sealed,
    /// Stage was already cleared or a transient failure deferred retry to the next sweep.
    Deferred,
}

/// The admission the owner wrote under: an SMB successor's bucket share by its access key, or
/// the NFS mount `binding`; `None` when neither still admits this bucket incarnation.
pub(crate) fn owner_access(
    (node_id, realm_id): (NodeId, RealmId),
    scope: &BucketScope,
    stage: &NfsStageRecord,
    binding: Option<&NfsMountBinding>,
    now_ms: u64,
) -> Option<VfsAccessContext> {
    let (protocol, target, read_only) = match binding {
        Some(binding) => (VfsProtocol::Nfs, binding.target.clone(), binding.read_only),
        None if stage.owner.mount_id.is_nil() => {
            let target = NfsMountTarget::for_bucket(&scope.bucket, scope.incarnation).ok()?;
            (VfsProtocol::Smb, target, false)
        }
        None => return None,
    };
    let access = VfsAccessContext {
        realm_id,
        node_id,
        access_key: stage.owner.access_key.clone(),
        protocol,
        target,
        read_only,
        now_ms,
    };
    let admitted = access.bucket_scope() == Some((scope.bucket.as_str(), scope.incarnation));
    admitted.then_some(access)
}

/// Whether the writerless instance still carries `stage` and holds no edit after its seal.
pub(crate) fn seal_state(instance: &InstanceSummary, stage: &NfsStageRecord) -> Seal {
    let bound =
        instance.stage_id == Some(stage.stage_id) && instance.generation == stage.generation;
    match instance.sealed_edit {
        _ if instance.writer_count > 0 || !bound => Seal::Held,
        Some(edit) if edit == instance.edit_generation => Seal::Current(edit),
        Some(_) => Seal::Stale,
        None => Seal::Held,
    }
}

/// True when a quota-blocked checkpoint cannot succeed on a later quota retry and should be
/// retained for administrator recovery (including `VaultLocked`, which requires unlock rather than
/// freed quota).
fn is_lasting_refusal(error: &VfsError) -> bool {
    match error {
        VfsError::Denied
        | VfsError::VaultLocked
        | VfsError::KeyRequired
        | VfsError::Quarantined
        | VfsError::StaleHandle
        | VfsError::ExpiredHandle
        | VfsError::Distributed
        | VfsError::ReadOnly => true,
        VfsError::NotFound
        | VfsError::InvalidName
        | VfsError::IsDirectory
        | VfsError::NotDirectory
        | VfsError::NotEmpty
        | VfsError::Exists
        | VfsError::CrossExport
        | VfsError::QuotaExceeded
        | VfsError::NoSpace
        | VfsError::ShareViolation
        | VfsError::LockConflict
        | VfsError::DeletePending
        | VfsError::BadCookie
        | VfsError::Conflict
        | VfsError::CorruptStage
        | VfsError::Unavailable(_)
        | VfsError::Storage(_)
        | VfsError::Vfs(_) => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryStep {
    ReadStage,
    LookupInstance,
    LookupMount,
    LookupHost,
    Seal,
    Prepare,
    Open,
    Publish,
    Reschedule,
    Retain,
}

type RetryTurn = Result<Next<RetryStageOutcome>, VfsError>;

/// Retries one due writerless quota-blocked checkpoint: re-admits its host and binding, seals
/// newer edits, prepares routing and quota, streams from the adapter, and publishes or retains.
#[derive(Clone, Debug, PartialEq)]
pub struct RetryStageOperation {
    serving: (NodeId, RealmId),
    scope: BucketScope,
    handle_id: u64,
    routing: NodeRouting,
    now_ms: u64,
    ids: IdMint,
    step: RetryStep,
    stage: Option<NfsStageRecord>,
    instance: Option<InstanceSummary>,
    binding: Option<NfsMountBinding>,
    access: Option<VfsAccessContext>,
    sealed_edit: Option<u64>,
    prepared: Option<PreparedPut>,
}

impl RetryStageOperation {
    pub fn new(
        serving: (NodeId, RealmId),
        scope: BucketScope,
        handle_id: u64,
        routing: NodeRouting,
        now_ms: u64,
    ) -> Self {
        Self {
            serving,
            scope,
            handle_id,
            routing,
            now_ms,
            ids: IdMint::default(),
            step: RetryStep::ReadStage,
            stage: None,
            instance: None,
            binding: None,
            access: None,
            sealed_edit: None,
            prepared: None,
        }
    }

    fn call(&mut self, step: RetryStep, call: IoCall) -> RetryTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn reschedule(&mut self) -> RetryTurn {
        let stage = self.stage.clone().ok_or(VfsError::Conflict)?;
        let op = QuotaStageOperation::reschedule(self.scope.clone(), stage);
        self.call(RetryStep::Reschedule, IoCall::child(op))
    }

    fn retain(&mut self, instance_id: Option<u64>) -> RetryTurn {
        let stage = self.stage.clone().ok_or(VfsError::Conflict)?;
        let mut op = QuotaStageOperation::retain(self.scope.clone(), stage, DetachReason::LostLife);
        if let Some(instance_id) = instance_id {
            op = op.with_instance(instance_id);
        }
        self.call(RetryStep::Retain, IoCall::child(op))
    }

    fn after_admission(&mut self) -> RetryTurn {
        let stage = self.stage.clone().ok_or(VfsError::Conflict)?;
        let carried = self.instance.as_ref().map(|found| found.instance_id);
        let Some(access) = owner_access(
            self.serving,
            &self.scope,
            &stage,
            self.binding.as_ref(),
            self.now_ms,
        ) else {
            return self.retain(carried);
        };
        let Some(instance) = self.instance.clone() else {
            warn!(
                bucket = %self.scope.bucket,
                stage_id = %stage.stage_id,
                "No live instance carries a quota-blocked checkpoint"
            );
            return self.reschedule();
        };
        match seal_state(&instance, &stage) {
            Seal::Held => {
                debug!(
                    bucket = %self.scope.bucket,
                    stage_id = %stage.stage_id,
                    "A writer holds the quota-blocked checkpoint"
                );
                Ok(Next::Done(RetryStageOutcome::Held))
            }
            Seal::Stale => {
                let mut record = stage.clone();
                record.generation = stage.generation.saturating_add(1);
                record.updated_at_ms = access.now_ms;
                let commit = VfsCommitOperation::new(CommitInput {
                    context: access,
                    instance_id: instance.instance_id,
                    record,
                    previous: Some(stage),
                });
                self.call(RetryStep::Seal, IoCall::child(commit))
            }
            Seal::Current(edit) => {
                self.access = Some(access);
                self.sealed_edit = Some(edit);
                let (node_id, realm_id) = self.serving;
                let prepare = PreparePutOperation::new(PreparePutInput {
                    realm_id,
                    node_id,
                    user_id: stage.owner.user,
                    bucket: self.scope.bucket.clone(),
                    key: stage.key.clone(),
                    content_length: stage.logical_size,
                    exists: matches!(stage.base, StageBase::Committed { .. }),
                    preassigned_version_id: None,
                    routing: self.routing.clone(),
                });
                self.call(RetryStep::Prepare, IoCall::child(prepare))
            }
        }
    }
}

impl Operation for RetryStageOperation {
    type Output = RetryStageOutcome;
    type Error = VfsError;
    fn first(&mut self) -> RetryTurn { Err(VfsError::Conflict) }
    fn next(&mut self, _: IoResult) -> RetryTurn { Err(VfsError::Conflict) }
}
