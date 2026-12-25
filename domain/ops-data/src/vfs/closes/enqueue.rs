//! Enqueues a transiently failed SMB close after refreshing live instance metadata, sealing any
//! dirty volatile overlay into a durable checkpoint and syncing the durable row before return.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::vfs::{
    BucketScope, PendingCloseRecord, SealedClose, StageBase, VfsBootState, VfsKey,
};
use aruna_core::vfs_effects::{ByteRange, InstanceSummary, VfsEffect, VfsEvent, VfsFailure};
use ulid::Ulid;

use super::{
    InsertCloseOperation, abort_draft, arm_drain_call, log_cleanup, smb_context, stage_base_of,
};
use crate::vfs::handles::Held;
use crate::vfs::io::{
    InstanceTarget, LookupInstanceOperation, chunked, collect_call, collected, range_read,
};
use crate::vfs::policy::{VfsAccess, VfsGrant, VfsRequest, authorize_call, grant_of};
use crate::vfs::{VfsError, record_of, state_read, unexpected, vfs_call, vfs_event};

/// Durably enqueues a pending SMB close unless one for `(scope, open_id)` already exists,
/// refreshing effective delete disposition and sealing any dirty volatile SMB overlay into an
/// immutable checkpoint first. Always waits for a successful `IoCall::Sync` before returning.
#[derive(Debug, PartialEq)]
pub struct EnqueueCloseOperation {
    serving: (NodeId, RealmId),
    record: PendingCloseRecord,
    now_ms: u64,
    ids: IdMint,
    step: EnqueueStep,
    held: Held,
    summary: Option<InstanceSummary>,
    publish_base: Option<StageBase>,
    pending_base: Vec<ByteRange>,
    base_grant: Option<VfsGrant>,
    draft: Option<(BucketScope, u64, Ulid, u64)>,
    sealed_size: u64,
    inserted: bool,
    /// The file changed during a copy, so the next copy keeps the permit and surely ends.
    changed: bool,
    failure: Option<VfsError>,
}

impl EnqueueCloseOperation {
    pub fn new(serving: (NodeId, RealmId), record: PendingCloseRecord, now_ms: u64) -> Self {
        Self {
            serving,
            record,
            now_ms,
            ids: IdMint::default(),
            step: EnqueueStep::ReadBoot,
            held: Held::default(),
            summary: None,
            publish_base: None,
            pending_base: Vec::new(),
            base_grant: None,
            draft: None,
            sealed_size: 0,
            inserted: false,
            changed: false,
            failure: None,
        }
    }
}

impl Operation for EnqueueCloseOperation {
    type Output = bool;
    type Error = VfsError;

    fn first(&mut self) -> EnqueueTurn {
        let row_key = VfsKey::PendingClose(self.record.scope.clone(), self.record.open_id);
        self.call(EnqueueStep::ReadBoot, state_read(&[row_key, VfsKey::Boot])?)
    }

    fn next(&mut self, result: IoResult) -> EnqueueTurn {
        match self.step {
            EnqueueStep::ReadBoot => self.check_existing(result),
            EnqueueStep::Permit => self.lookup_instance(result),
            EnqueueStep::LookupInstance => self.refresh_record(result),
            EnqueueStep::BeginDraft => self.plan_draft(result),
            EnqueueStep::AuthorizeBase => self.grant_base(result),
            EnqueueStep::Released => {
                vfs_event(result)?;
                self.step_draft()
            }
            EnqueueStep::ReadBase => self.collect_base(result),
            EnqueueStep::CollectBase => self.fill_draft(result),
            EnqueueStep::FillDraft => self.continue_draft(result),
            EnqueueStep::SealDraft => self.promote_draft(result),
            EnqueueStep::PromoteDraft => self.keep_sealed(result),
            EnqueueStep::Insert => {
                self.inserted = result.child::<bool, VfsError>()??;
                // Sync even when Insert saw an existing row so handoff never completes unsynced.
                self.call(EnqueueStep::Sync, IoCall::Sync)
            }
            EnqueueStep::Sync => self.release_permit(result),
            EnqueueStep::CleanupAbort => self.remove_draft(result),
            EnqueueStep::CleanupRemove => {
                log_cleanup(result, false, "enqueue_remove")?;
                self.failure.take().map_or_else(|| self.lookup(), Err)
            }
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        let mut calls = abort_draft(&mut self.draft);
        calls.extend(self.held.release());
        calls
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl EnqueueCloseOperation {
    /// Syncs an existing row, or stamps the boot generation and takes a permit.
    fn check_existing(&mut self, result: IoResult) -> EnqueueTurn {
        let [existing, boot] = aruna_core::rows::values::<2>(result)?;
        if existing.is_some() {
            // Always sync before acknowledging an existing row whose prior sync may have
            // failed, so handoff never releases handle ownership prematurely.
            self.inserted = false;
            return self.call(EnqueueStep::Sync, IoCall::Sync);
        }
        let boot = record_of::<VfsBootState>(boot.as_ref())?.unwrap_or_default();
        self.record.boot_generation = boot.boot_generation;
        if self.record.sealed_checkpoint.is_none() {
            let scope = self.record.scope.clone();
            return self.call(
                EnqueueStep::Permit,
                vfs_call(VfsEffect::AcquirePermit { scope }),
            );
        }
        self.insert_record()
    }

    /// Looks up the live instance once the permit is held.
    fn lookup_instance(&mut self, result: IoResult) -> EnqueueTurn {
        match self.held.permit_taken(result) {
            Ok(()) => self.lookup(),
            Err(VfsError::Vfs(VfsFailure::Unconfigured)) => self.insert_record(),
            Err(error) => Err(error),
        }
    }

    fn lookup(&mut self) -> EnqueueTurn {
        let target = InstanceTarget::Instance(self.record.instance_id);
        let lookup = LookupInstanceOperation::new(self.record.scope.clone(), target);
        self.call(EnqueueStep::LookupInstance, IoCall::child(lookup))
    }

    /// Refreshes the record from the live instance and seals a dirty overlay first.
    fn refresh_record(&mut self, result: IoResult) -> EnqueueTurn {
        match result.child::<Option<InstanceSummary>, VfsError>()? {
            Ok(Some(summary)) => {
                if summary.instance_id != self.record.instance_id {
                    return Err(VfsError::Conflict);
                }
                self.record.key = summary.key.clone();
                self.record.identity = summary.identity.clone();
                self.record.delete_pending = summary.delete_pending;
                self.record.disposition_owner = summary
                    .delete_pending
                    .then(|| summary.disposition_owner.clone())
                    .flatten();
                let seals = should_seal(self.record.write, self.record.delete_on_close, &summary);
                // A copy made without the permit holds only while the file is as it was before.
                if let Some(before) = self.summary.take() {
                    let same = seals
                        && summary.identity == before.identity
                        && summary.base_version == before.base_version
                        && summary.edit_generation == before.edit_generation;
                    if !same {
                        self.changed = true;
                        return self.drop_draft();
                    }
                    self.summary = Some(summary);
                    return self.step_draft();
                }
                if !seals {
                    return self.insert_record();
                }
                let base = stage_base_of(&summary, self.record.version_id)?;
                // Another row may name the checkpoint of the instance, so this close gets its own.
                let (stage_id, generation) = (self.ids.mint(self.now_ms), 1);
                self.publish_base = Some(base);
                self.summary = Some(summary);
                self.draft = Some((
                    self.record.scope.clone(),
                    self.record.instance_id,
                    stage_id,
                    generation,
                ));
                let begin = VfsEffect::BeginCheckpoint {
                    scope: self.record.scope.clone(),
                    instance_id: self.record.instance_id,
                    stage_id,
                    generation,
                    group_id: self.record.group_id,
                };
                self.call(EnqueueStep::BeginDraft, vfs_call(begin))
            }
            Ok(None) if self.draft.is_some() => self.drop_draft(),
            Ok(None) | Err(VfsError::Vfs(VfsFailure::Unconfigured)) => self.insert_record(),
            Err(error) => Err(error),
        }
    }

    /// Plans the base ranges the draft is missing and authorizes reading them.
    fn plan_draft(&mut self, result: IoResult) -> EnqueueTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointPlan { missing_base, .. }) => {
                self.pending_base = chunked(&missing_base);
                if self.pending_base.is_empty() {
                    return self.step_draft();
                }
                let Some(StageBase::Committed { version_id, .. }) = self.publish_base else {
                    return self.fail_or_cleanup(VfsError::CorruptStage);
                };
                let Some(summary) = self.summary.as_ref() else {
                    return self.fail_or_cleanup(VfsError::Conflict);
                };
                let context = smb_context(self.serving, &self.record, self.now_ms);
                let mut request = VfsRequest::new(
                    VfsAccess::Get,
                    &self.record.scope.bucket,
                    Some(&summary.key),
                );
                request.version_id = Some(version_id);
                self.call(
                    EnqueueStep::AuthorizeBase,
                    authorize_call(&context, request),
                )
            }
            Ok(other) => {
                self.draft = None;
                Err(unexpected(&other))
            }
            Err(error) => {
                self.draft = None;
                Err(error)
            }
        }
    }

    /// Keeps the grant to read the committed base and continues the draft.
    fn grant_base(&mut self, result: IoResult) -> EnqueueTurn {
        match grant_of(result) {
            Ok(grant) => {
                self.base_grant = Some(grant);
                // Every open of the bucket waits for the permit, so it goes during the copy.
                let release = match self.changed {
                    true => None,
                    false => self.held.release().pop(),
                };
                match release {
                    Some(release) => self.call(EnqueueStep::Released, release),
                    None => self.step_draft(),
                }
            }
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Collects one base range read for the draft.
    fn collect_base(&mut self, result: IoResult) -> EnqueueTurn {
        let Some(range) = self.pending_base.first().copied() else {
            return self.fail_or_cleanup(VfsError::Conflict);
        };
        match collect_call(result, range.length) {
            Ok(Some(call)) => self.call(EnqueueStep::CollectBase, call),
            Ok(None) => self.fail_or_cleanup(VfsError::StaleHandle),
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Fills the draft with one collected base range.
    fn fill_draft(&mut self, result: IoResult) -> EnqueueTurn {
        match collected(result) {
            Ok(data) => {
                let range = self.pending_base.remove(0);
                if data.len() as u64 != range.length {
                    return self.fail_or_cleanup(VfsError::StaleHandle);
                }
                let Some((_, _, stage_id, generation)) = self.draft else {
                    return Err(VfsError::Conflict);
                };
                let fill = VfsEffect::FillCheckpoint {
                    stage_id,
                    generation,
                    offset: range.offset,
                    data,
                };
                self.call(EnqueueStep::FillDraft, vfs_call(fill))
            }
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Continues the draft once a base range is filled.
    fn continue_draft(&mut self, result: IoResult) -> EnqueueTurn {
        match vfs_event(result) {
            Ok(VfsEvent::Done) => self.step_draft(),
            Ok(other) => self.fail_or_cleanup(unexpected(&other)),
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Promotes the sealed draft to a durable checkpoint.
    fn promote_draft(&mut self, result: IoResult) -> EnqueueTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointWritten { size, .. }) => {
                self.sealed_size = size;
                let Some((scope, instance_id, stage_id, generation)) = self.draft.clone() else {
                    return Err(VfsError::Conflict);
                };
                let promote = VfsEffect::PromoteCheckpoint {
                    scope,
                    instance_id,
                    stage_id,
                    generation,
                    old_generation: None,
                };
                self.call(EnqueueStep::PromoteDraft, vfs_call(promote))
            }
            Ok(other) => self.fail_or_cleanup(unexpected(&other)),
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Records the promoted checkpoint on the close and inserts the row.
    fn keep_sealed(&mut self, result: IoResult) -> EnqueueTurn {
        match vfs_event(result) {
            Ok(VfsEvent::Done) => {
                let Some((_, _, stage_id, generation)) = self.draft.take() else {
                    return Err(VfsError::Conflict);
                };
                let base = self.publish_base.clone().ok_or(VfsError::Conflict)?;
                let handle_id = self.summary.as_ref().and_then(|summary| summary.handle_id);
                self.record.sealed_checkpoint = Some(SealedClose {
                    stage_id,
                    generation,
                    logical_size: self.sealed_size,
                    base,
                    handle_id,
                });
                self.insert_record()
            }
            Ok(other) => self.fail_or_cleanup(unexpected(&other)),
            Err(error) => self.fail_or_cleanup(error),
        }
    }

    /// Releases the held permit and arms the drain once the row is synced.
    fn release_permit(&mut self, result: IoResult) -> EnqueueTurn {
        result.done()?;
        let mut calls = self.held.release();
        calls.push(arm_drain_call());
        Ok(Next::Then {
            output: self.inserted,
            calls,
        })
    }

    /// Removes the aborted draft before returning the failure.
    fn remove_draft(&mut self, result: IoResult) -> EnqueueTurn {
        log_cleanup(result, false, "enqueue_abort")?;
        if let Some((_, _, stage_id, generation)) = self.draft.take() {
            let remove = VfsEffect::RemoveCheckpoint {
                stage_id,
                generation,
            };
            return self.call(EnqueueStep::CleanupRemove, vfs_call(remove));
        }
        Err(self.failure.take().unwrap_or(VfsError::Conflict))
    }

    fn call(&mut self, step: EnqueueStep, call: IoCall) -> EnqueueTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    #[cfg(test)]
    pub(super) fn record_wants_delete(&self) -> bool {
        self.record.wants_delete()
    }

    fn insert_record(&mut self) -> EnqueueTurn {
        let insert = InsertCloseOperation::new(self.record.clone());
        self.call(EnqueueStep::Insert, IoCall::child(insert))
    }

    fn fail_or_cleanup(&mut self, error: VfsError) -> EnqueueTurn {
        if self.draft.is_none() {
            return Err(error);
        }
        self.failure = Some(error);
        self.drop_draft()
    }

    /// Removes the draft, then fails with `failure` or else starts again.
    fn drop_draft(&mut self) -> EnqueueTurn {
        let draft = self.draft.clone().ok_or(VfsError::Conflict)?;
        let (scope, instance_id, stage_id, generation) = draft;
        let abort = VfsEffect::AbortCheckpoint {
            scope,
            instance_id,
            stage_id,
            generation,
        };
        self.call(EnqueueStep::CleanupAbort, vfs_call(abort))
    }

    fn step_draft(&mut self) -> EnqueueTurn {
        if let Some(range) = self.pending_base.first().copied() {
            let Some(StageBase::Committed { version_id, .. }) = self.publish_base else {
                return self.fail_or_cleanup(VfsError::CorruptStage);
            };
            let Some(grant) = self.base_grant.as_ref() else {
                return self.fail_or_cleanup(VfsError::Denied);
            };
            let Some(summary) = self.summary.as_ref() else {
                return self.fail_or_cleanup(VfsError::Conflict);
            };
            let context = smb_context(self.serving, &self.record, self.now_ms);
            let call = range_read(&context, grant, &summary.key, version_id, range);
            return self.call(EnqueueStep::ReadBase, call);
        }
        if self.held.permit.is_none() {
            let scope = self.record.scope.clone();
            let permit = VfsEffect::AcquirePermit { scope };
            return self.call(EnqueueStep::Permit, vfs_call(permit));
        }
        let Some((scope, instance_id, stage_id, generation)) = self.draft.clone() else {
            return Err(VfsError::Conflict);
        };
        let seal = VfsEffect::SealCheckpoint {
            scope,
            instance_id,
            stage_id,
            generation,
        };
        self.call(EnqueueStep::SealDraft, vfs_call(seal))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EnqueueStep {
    ReadBoot,
    Permit,
    LookupInstance,
    BeginDraft,
    AuthorizeBase,
    Released,
    ReadBase,
    CollectBase,
    FillDraft,
    SealDraft,
    PromoteDraft,
    Insert,
    Sync,
    CleanupAbort,
    CleanupRemove,
}

type EnqueueTurn = Result<Next<bool>, VfsError>;

/// True when enqueue must seal dirty volatile bytes so they survive a restart even if another
/// open later cancels a live instance delete disposition.
fn should_seal(write: bool, delete_on_close: bool, summary: &InstanceSummary) -> bool {
    write
        && summary.dirty
        && summary.writer_count <= 1
        && !delete_on_close
        && summary.detached.is_none()
}
