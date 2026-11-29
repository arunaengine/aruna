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

    fn first(&mut self) -> RetryTurn {
        let read = LiveStageOperation::new(self.scope.clone(), self.handle_id);
        self.call(RetryStep::ReadStage, IoCall::child(read))
    }

    fn next(&mut self, result: IoResult) -> RetryTurn {
        match self.step {
            RetryStep::ReadStage => {
                let stage = match result.child::<Option<NfsStageRecord>, VfsError>()? {
                    Ok(Some(stage))
                        if stage.disposition == StageDisposition::Live
                            && stage.quota_retry.is_some() =>
                    {
                        stage
                    }
                    Ok(_) => return Ok(Next::Done(RetryStageOutcome::Deferred)),
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            handle_id = self.handle_id,
                            error = %error,
                            "Quota-blocked checkpoint read failed"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                let handle_id = stage.handle_id;
                self.stage = Some(stage);
                let lookup = LookupInstanceOperation::new(
                    self.scope.clone(),
                    InstanceTarget::Handle(handle_id),
                );
                self.call(RetryStep::LookupInstance, IoCall::child(lookup))
            }
            RetryStep::LookupInstance => {
                let found = match result.child::<Option<InstanceSummary>, VfsError>()? {
                    Ok(found) => found,
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            handle_id = self.handle_id,
                            error = %error,
                            "Quota-blocked checkpoint instance lookup failed"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                self.instance = found;
                let mount_id = self
                    .stage
                    .as_ref()
                    .ok_or(VfsError::Conflict)?
                    .owner
                    .mount_id;
                if mount_id.is_nil() {
                    return self.after_admission();
                }
                let lookup = LookupMountOperation::new(mount_id);
                self.call(RetryStep::LookupMount, IoCall::child(lookup))
            }
            RetryStep::LookupMount => {
                let binding = match result.child::<Option<NfsMountBinding>, VfsError>()? {
                    Ok(Some(binding)) => binding,
                    Ok(None) => return self.after_admission(),
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            error = %error,
                            "Quota-blocked checkpoint mount lookup failed"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                let host_id = binding.host_id;
                self.binding = Some(binding);
                let lookup = LookupHostOperation::new(host_id);
                self.call(RetryStep::LookupHost, IoCall::child(lookup))
            }
            RetryStep::LookupHost => {
                let host = match result.child::<Option<EnrolledHostRecord>, VfsError>()? {
                    Ok(host) => host,
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            error = %error,
                            "Quota-blocked checkpoint host lookup failed"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                let admitted = match (host.as_ref(), self.binding.as_ref()) {
                    (Some(host), Some(binding)) => host.admits(binding),
                    _ => false,
                };
                if !admitted {
                    self.binding = None;
                }
                self.after_admission()
            }
            RetryStep::Seal => match result.child::<[u8; 8], VfsError>()? {
                Ok(_) => {
                    debug!(
                        bucket = %self.scope.bucket,
                        handle_id = self.handle_id,
                        "Sealed newer edits of a quota-blocked checkpoint for the next sweep"
                    );
                    Ok(Next::Done(RetryStageOutcome::Sealed))
                }
                Err(VfsError::Denied | VfsError::ReadOnly | VfsError::VaultLocked) => {
                    let carried = self.instance.as_ref().map(|found| found.instance_id);
                    self.retain(carried)
                }
                Err(error) => {
                    warn!(
                        bucket = %self.scope.bucket,
                        error = %error,
                        "Failed to seal newer edits of a quota-blocked checkpoint"
                    );
                    Ok(Next::Done(RetryStageOutcome::Deferred))
                }
            },
            RetryStep::Prepare => {
                let prepared = match result.child::<PreparedPut, PreparePutError>()? {
                    Ok(prepared) => prepared,
                    Err(PreparePutError::BucketNotFound) => {
                        let carried = self.instance.as_ref().map(|found| found.instance_id);
                        return self.retain(carried);
                    }
                    Err(PreparePutError::Unavailable(reason)) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            reason = %reason,
                            "Quota-blocked checkpoint write preparation waits"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                let stage = self.stage.as_ref().ok_or(VfsError::Conflict)?;
                self.prepared = Some(prepared);
                let open = VfsEffect::OpenCheckpoint {
                    stage_id: stage.stage_id,
                    generation: stage.generation,
                    expected_size: stage.logical_size,
                };
                self.call(RetryStep::Open, vfs_call(open))
            }
            RetryStep::Open => {
                let body = match vfs_event(result) {
                    Ok(VfsEvent::CheckpointStream(stream)) => stream,
                    Ok(other) => return Err(unexpected(&other)),
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            error = %error,
                            "Quota-blocked checkpoint could not be opened"
                        );
                        return Ok(Next::Done(RetryStageOutcome::Deferred));
                    }
                };
                let stage = self.stage.clone().ok_or(VfsError::Conflict)?;
                let instance = self.instance.as_ref().ok_or(VfsError::Conflict)?;
                let access = self.access.take().ok_or(VfsError::Conflict)?;
                let sealed_edit = self.sealed_edit.ok_or(VfsError::Conflict)?;
                let put = self
                    .prepared
                    .take()
                    .ok_or(VfsError::Conflict)?
                    .into_config(Some(body));
                let input = PublishInput {
                    context: access,
                    instance_id: instance.instance_id,
                    key: stage.key.clone(),
                    handle_id: Some(stage.handle_id),
                    base: stage.base.clone(),
                    replaces: false,
                    stage: Some(stage),
                    logical_size: put.request.content_length.unwrap_or(0),
                    attempt_id: self.ids.mint(self.now_ms),
                    updates: Vec::new(),
                    expected_edit: Some(sealed_edit),
                    require_writerless: true,
                };
                self.call(
                    RetryStep::Publish,
                    IoCall::child(VfsPublishOperation::new(input, put)),
                )
            }
            RetryStep::Publish => {
                let stage = self.stage.as_ref().ok_or(VfsError::Conflict)?;
                match result.child::<Published, VfsError>()? {
                    Ok(published) => {
                        info!(
                            bucket = %self.scope.bucket,
                            key = %stage.key,
                            version_id = %published.version_id,
                            "Published a quota-blocked file server checkpoint"
                        );
                        Ok(Next::Done(RetryStageOutcome::Published))
                    }
                    Err(VfsError::QuotaExceeded) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            key = %stage.key,
                            stage_id = %stage.stage_id,
                            bytes = stage.logical_size,
                            "Group quota refused an acknowledged file server checkpoint again"
                        );
                        self.reschedule()
                    }
                    Err(VfsError::Conflict) => {
                        debug!(
                            bucket = %self.scope.bucket,
                            stage_id = %stage.stage_id,
                            "A writer returned or edited the quota-blocked checkpoint before publication"
                        );
                        Ok(Next::Done(RetryStageOutcome::Held))
                    }
                    Err(error) if is_lasting_refusal(&error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            key = %stage.key,
                            stage_id = %stage.stage_id,
                            error = %error,
                            "A quota-blocked checkpoint can no longer publish; it is retained"
                        );
                        let carried = self.instance.as_ref().map(|found| found.instance_id);
                        self.retain(carried)
                    }
                    Err(error) => {
                        warn!(
                            bucket = %self.scope.bucket,
                            stage_id = %stage.stage_id,
                            error = %error,
                            "Quota-blocked checkpoint publication failed; the next sweep retries"
                        );
                        Ok(Next::Done(RetryStageOutcome::Deferred))
                    }
                }
            }
            RetryStep::Reschedule => {
                if let Err(error) = result.child::<(), VfsError>()? {
                    warn!(
                        bucket = %self.scope.bucket,
                        handle_id = self.handle_id,
                        error = %error,
                        "Failed to reschedule a quota-blocked checkpoint"
                    );
                }
                Ok(Next::Done(RetryStageOutcome::Rescheduled))
            }
            RetryStep::Retain => {
                if let Err(error) = result.child::<(), VfsError>()? {
                    warn!(
                        bucket = %self.scope.bucket,
                        handle_id = self.handle_id,
                        error = %error,
                        "Failed to retain a quota-blocked checkpoint"
                    );
                }
                Ok(Next::Done(RetryStageOutcome::Retained))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SweepVfsStep {
    Sweep,
    Retry,
}

/// Runs one page of [`SweepTombstonesOperation`] and retries every due writerless quota-blocked
/// checkpoint in place without handing off to the node shell.
#[derive(Clone, Debug, PartialEq)]
pub struct SweepVfsOperation {
    now_ms: u64,
    tombstone_retention_ms: u64,
    stage_retention_ms: u64,
    cursor: Option<Vec<u8>>,
    serving: Option<(NodeId, RealmId)>,
    routing: NodeRouting,
    step: SweepVfsStep,
    outcome: SweepOutcome,
    pending: VecDeque<(BucketScope, u64)>,
}

impl SweepVfsOperation {
    pub fn new(
        now_ms: u64,
        cursor: Option<Vec<u8>>,
        serving: Option<(NodeId, RealmId)>,
        routing: NodeRouting,
    ) -> Self {
        Self {
            now_ms,
            tombstone_retention_ms: TOMBSTONE_RETENTION_MS,
            stage_retention_ms: STAGE_RETENTION_MS,
            cursor,
            serving,
            routing,
            step: SweepVfsStep::Sweep,
            outcome: SweepOutcome::default(),
            pending: VecDeque::new(),
        }
    }

    pub fn with_retention(mut self, tombstone_retention_ms: u64, stage_retention_ms: u64) -> Self {
        self.tombstone_retention_ms = tombstone_retention_ms;
        self.stage_retention_ms = stage_retention_ms;
        self
    }

    fn next_due(&mut self) -> Result<Next<SweepOutcome>, VfsError> {
        let Some(serving) = self.serving else {
            if !self.pending.is_empty() {
                warn!(
                    stages = self.pending.len(),
                    "Quota-blocked checkpoints wait for the network transport"
                );
            }
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        };
        let Some((scope, handle_id)) = self.pending.pop_front() else {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        };
        self.step = SweepVfsStep::Retry;
        let retry =
            RetryStageOperation::new(serving, scope, handle_id, self.routing.clone(), self.now_ms);
        Ok(Next::Call(IoCall::child(retry)))
    }
}

impl Operation for SweepVfsOperation {
    type Output = SweepOutcome;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<SweepOutcome>, VfsError> {
        self.step = SweepVfsStep::Sweep;
        let sweep = SweepTombstonesOperation::new(self.now_ms, self.cursor.clone())
            .with_retention(self.tombstone_retention_ms, self.stage_retention_ms);
        Ok(Next::Call(IoCall::child(sweep)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SweepOutcome>, VfsError> {
        match self.step {
            SweepVfsStep::Sweep => {
                let outcome = result.child::<SweepOutcome, VfsError>()??;
                self.pending = outcome.due.iter().cloned().collect();
                self.outcome = outcome;
                self.next_due()
            }
            SweepVfsStep::Retry => {
                if let Err(error) = result.child::<RetryStageOutcome, VfsError>()? {
                    warn!(error = %error, "Quota-blocked checkpoint retry errored");
                }
                self.next_due()
            }
        }
    }
}

#[cfg(test)]
#[path = "retry_tests.rs"]
mod tests;
