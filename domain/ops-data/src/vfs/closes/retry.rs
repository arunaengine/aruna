//! Durable sans-IO retry of one SMB pending close: live-boot close completion and post-restart
//! recovery from sealed checkpoints or stable object identities without instance-id collisions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::VFS_WATCH_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::stream::{BackendStream, ByteStream};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, EnrolledHostRecord, FileIdentity, HandleIdentity, NfsMountBinding,
    NfsMountTarget, NfsStageRecord, PendingCloseRecord, PublishAttempt, ReceiptChange, SealedClose,
    StageBase, StageDisposition, StageOwner, StageScope, VfsBootState, VfsKey, VfsReceipt,
    encode_token,
};
use aruna_core::types::Value;
use aruna_core::vfs_effects::{ByteRange, InstanceSummary, VfsEffect, VfsEvent, VfsProtocol};
use tracing::{error, warn};
use ulid::Ulid;

use super::{
    ClaimCloseOperation, DeleteCloseOperation, SaveCloseOperation, SettlePublishOperation,
    close_retry_delay, close_retry_done, log_cleanup, owns_publish, smb_context, stage_base_of,
};
use crate::s3::object::put::prepare::{
    PreparePutError, PreparePutInput, PreparePutOperation, PreparedPut,
};
use crate::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectOperation, PutObjectResult, RowFence,
};
use crate::vfs::handles::Held;
use crate::vfs::io::{
    InstanceTarget, LookupInstanceOperation, chunked, collect_call, collected, range_read,
};
use crate::vfs::mutate::{RemoveInput, VfsRemoveOperation};
use crate::vfs::path::{export_holds, marker_key, split_parent};
use crate::vfs::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use crate::vfs::publish::{
    CloseInput, CloseOutcome, PublishInput, VfsCloseOperation, refusal, scope_matches,
};
use crate::vfs::stages::LiveStageOperation;
use crate::vfs::{
    VfsError, head_of, live_life, name_reads, record_of, state_read, state_row, token_of,
    unexpected, vfs_call, vfs_event, watch_key,
};

/// Outcome of one retry pass over a single pending SMB close record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryCloseOutcome {
    /// The close finished or hit a permanent refusal; its durable record was removed.
    Ended,
    /// The close remains pending or failed transiently; `next_at_ms` is the planned next retry
    /// (if saving the updated record fails, the existing lease still triggers a later retry).
    Pending { next_at_ms: u64 },
    /// Another worker already owns or finished this pending close row.
    Skipped,
}

/// Retries one durable [`PendingCloseRecord`] without buffering files: settles any prior receipt,
/// verifies boot generation and stable identity, streams sealed or temporary checkpoints on the
/// live boot, or recovers sealed checkpoints and pending deletes after restart.
#[derive(Debug, PartialEq)]
pub struct RetryCloseOperation {
    serving: (NodeId, RealmId),
    routing: NodeRouting,
    record: PendingCloseRecord,
    now_ms: u64,
    ids: IdMint,
    step: RetryCloseStep,
    restarted: bool,
    summary: Option<InstanceSummary>,
    owner: bool,
    live_stage: Option<NfsStageRecord>,
    marker: Option<PutObjectConfig>,
    publish_base: Option<StageBase>,
    prepared_publish: Option<PreparedPut>,
    publish_stream: Option<ByteStream>,
    pending_base: Vec<ByteRange>,
    base_grant: Option<VfsGrant>,
    sealed_grant: Option<VfsGrant>,
    temp_draft: Option<(BucketScope, u64, Ulid, u64)>,
    pending_publish: Option<PublishInput>,
    owner_binding: Option<NfsMountBinding>,
    delete_target: Option<(NfsMountTarget, VfsProtocol)>,
    reclaim_sealed: Option<(Ulid, u64)>,
    outcome: Option<Result<CloseOutcome, VfsError>>,
    next_at_ms: u64,
    lost_lease: bool,
    /// Same-boot publication refusal transfers an unchanged sealed checkpoint straight to recovery.
    retain_refusal: bool,
    /// The permit under which a live instance whose base is gone leaves its name.
    held: Held,
}

impl RetryCloseOperation {
    pub fn new(
        serving: (NodeId, RealmId),
        routing: NodeRouting,
        record: PendingCloseRecord,
        now_ms: u64,
    ) -> Self {
        Self {
            serving,
            routing,
            record,
            now_ms,
            ids: IdMint::default(),
            step: RetryCloseStep::Claim,
            restarted: false,
            summary: None,
            owner: false,
            live_stage: None,
            marker: None,
            publish_base: None,
            prepared_publish: None,
            publish_stream: None,
            pending_base: Vec::new(),
            base_grant: None,
            sealed_grant: None,
            temp_draft: None,
            pending_publish: None,
            owner_binding: None,
            delete_target: None,
            reclaim_sealed: None,
            outcome: None,
            next_at_ms: now_ms,
            lost_lease: false,
            retain_refusal: false,
            held: Held::default(),
        }
    }
}

impl Operation for RetryCloseOperation {
    type Output = RetryCloseOutcome;
    type Error = VfsError;

    /// The claim and its generation guard each change; a kept stage has a key of its own.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> RetryCloseTurn {
        let claim = ClaimCloseOperation::new(
            self.record.scope.clone(),
            self.record.open_id,
            self.record.generation,
            self.now_ms,
        );
        self.call(RetryCloseStep::Claim, IoCall::child(claim))
    }

    fn next(&mut self, result: IoResult) -> RetryCloseTurn {
        match self.step {
            RetryCloseStep::Claim => self.read_boot(result),
            RetryCloseStep::ReadBoot => self.settle_prior(result),
            RetryCloseStep::SettlePrior => self.clear_prior(result),
            RetryCloseStep::ClearPrior => self.confirm_clear(result),
            RetryCloseStep::LookupInstance => self.check_instance(result),
            RetryCloseStep::ReadLiveStage => self.keep_stage(result),
            RetryCloseStep::PrepareMarker => self.keep_marker(result),
            RetryCloseStep::PreparePublish => self.keep_prepared(result),
            RetryCloseStep::BeginDraft => self.plan_draft(result),
            RetryCloseStep::AuthorizeBase => self.grant_base(result),
            RetryCloseStep::ReadBase => self.collect_base(result),
            RetryCloseStep::CollectBase => self.fill_draft(result),
            RetryCloseStep::FillDraft => self.continue_draft(result),
            RetryCloseStep::SealDraft => self.open_draft(result),
            RetryCloseStep::OpenCheckpoint => self.keep_stream(result),
            RetryCloseStep::SavePrior => self.run_publish(result),
            RetryCloseStep::Close => self.end_close(result),
            RetryCloseStep::Permit => self.recheck_instance(result),
            RetryCloseStep::Recheck => self.recheck_sealed(result),
            RetryCloseStep::CheckStage => self.read_head(result),
            RetryCloseStep::ReadHead => self.authorize_sealed(result),
            RetryCloseStep::AuthorizeSealed => self.prepare_sealed(result),
            RetryCloseStep::PrepareSealed => self.open_sealed(result),
            RetryCloseStep::OpenSealed => self.save_sealed(result),
            RetryCloseStep::SaveSealedPrior => self.put_sealed(result),
            RetryCloseStep::PutSealed => self.sync_sealed(result),
            RetryCloseStep::SyncSealed => self.settle_sealed(result),
            RetryCloseStep::SettleSealed => self.close_sealed(result),
            RetryCloseStep::RetainStage => {
                result.done()?;
                self.call(RetryCloseStep::SyncRetained, IoCall::Sync)
            }
            RetryCloseStep::SyncRetained => {
                result.done()?;
                // Keep the checkpoint file intact on disk for the durable retained stage row.
                match self.record.sealed_checkpoint.take() {
                    Some(sealed) if self.held.permit.is_some() => self.detach_instance(&sealed),
                    _ => self.end_or_cleanup(Ok(CloseOutcome::Closed)),
                }
            }
            RetryCloseStep::Detached => {
                vfs_event(result)?;
                self.end_or_cleanup(Ok(CloseOutcome::Closed))
            }
            RetryCloseStep::Released => {
                vfs_event(result)?;
                self.finish_attempt()
            }
            RetryCloseStep::OwnerMount => self.check_mount(result),
            RetryCloseStep::OwnerHost => self.check_host(result),
            RetryCloseStep::PrepareDeleteMarker => self.remove_restored(result),
            RetryCloseStep::RemoveRestored => self.end_remove(result),
            RetryCloseStep::SyncDeleted => self.remove_sealed(result),
            RetryCloseStep::RemoveSealed => {
                log_cleanup(result, true, "retry_remove_sealed")?;
                Ok(Next::Done(RetryCloseOutcome::Ended))
            }
            RetryCloseStep::CleanupAbort => self.remove_draft(result),
            RetryCloseStep::CleanupRemove => {
                log_cleanup(result, false, "retry_cleanup_remove")?;
                self.finish_attempt()
            }
            RetryCloseStep::PersistRetry => self.end_retry(result),
            RetryCloseStep::DeleteRow => self.sync_deleted(result),
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        let mut calls = super::abort_draft(&mut self.temp_draft);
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

impl RetryCloseOperation {
    /// Keeps the claimed close record and reads the boot generation.
    fn read_boot(&mut self, result: IoResult) -> RetryCloseTurn {
        let Some(claimed) = result.child::<Option<PendingCloseRecord>, VfsError>()?? else {
            return Ok(Next::Done(RetryCloseOutcome::Skipped));
        };
        self.record = claimed;
        self.call(RetryCloseStep::ReadBoot, state_read(&[VfsKey::Boot])?)
    }

    /// Notes a restart and settles any prior publish attempt before new work.
    fn settle_prior(&mut self, result: IoResult) -> RetryCloseTurn {
        let [boot] = aruna_core::rows::values::<1>(result)?;
        let current_boot =
            record_of::<VfsBootState>(boot.as_ref())?.map_or(0, |state| state.boot_generation);
        self.restarted = current_boot != self.record.boot_generation;
        if let Some(prior) = self.record.prior_publish.clone() {
            let settle = match self.restarted {
                true => SettlePublishOperation::detached(self.serving, self.record.clone(), prior),
                false => SettlePublishOperation::new(self.serving, self.record.clone(), prior),
            };
            return self.call(RetryCloseStep::SettlePrior, IoCall::child(settle));
        }
        self.start_work()
    }

    /// Clears a settled prior attempt, or ends a restarted close it already published.
    fn clear_prior(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<Option<Ulid>, VfsError>()? {
            Ok(applied) => {
                self.record.prior_publish = None;
                if self.restarted && applied.is_some() {
                    return self.finish_sealed(CloseOutcome::Closed);
                }
                let save = SaveCloseOperation::new(self.record.clone(), self.record.generation);
                self.call(RetryCloseStep::ClearPrior, IoCall::child(save))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the generation saved by clearing the prior attempt and starts work.
    fn confirm_clear(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<u64, VfsError>()? {
            Ok(generation) => {
                self.record.generation = generation;
                self.start_work()
            }
            Err(VfsError::Conflict) => {
                self.lost_lease = true;
                self.end_or_cleanup(Err(VfsError::Conflict))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Matches the live instance and records its delete and ownership state.
    fn check_instance(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<Option<InstanceSummary>, VfsError>()? {
            Ok(found) => {
                let saved = saved_identity(&self.record).filter(|_| self.record.wants_delete());
                let found = found.filter(|summary| {
                    summary.instance_id == self.record.instance_id
                        && (summary.identity == self.record.identity
                            || Some(&summary.identity) == saved.as_ref())
                });
                if let Some(summary) = found {
                    self.record.identity = summary.identity.clone();
                    self.record.delete_pending = summary.delete_pending;
                    self.record.disposition_owner = summary
                        .delete_pending
                        .then(|| summary.disposition_owner.clone())
                        .flatten();
                    self.owner = (self.record.write && summary.detached.is_none())
                        || self.record.delete_on_close
                        || (self.record.delete_pending && summary.delete_pending);
                    // Keep a dirty writer queued while surviving opens hold cancellable
                    // delete disposition so a later clear still has this obligation.
                    let waiting_disposition = self.record.write
                        && !self.record.delete_on_close
                        && summary.dirty
                        && summary.delete_pending
                        && summary.detached.is_none()
                        && summary.writer_count == 0
                        && summary.open_count > 0;
                    if waiting_disposition {
                        return self.end_or_cleanup(Ok(CloseOutcome::Pending));
                    }
                    let handle_stage = summary.handle_id.zip(summary.stage_id);
                    self.summary = Some(summary);
                    if let Some((handle_id, _)) = handle_stage {
                        let read = LiveStageOperation::new(self.record.scope.clone(), handle_id);
                        return self.call(RetryCloseStep::ReadLiveStage, IoCall::child(read));
                    }
                    return self.prepare_marker();
                }
                if self.record.sealed_checkpoint.is_some() {
                    return self.recover_after_restart();
                }
                self.prepare_marker()
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the live stage and prepares the parent marker.
    fn keep_stage(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<Option<NfsStageRecord>, VfsError>()? {
            Ok(stage) => {
                self.live_stage = stage;
                self.prepare_marker()
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the prepared parent marker and prepares the publish this close owns.
    fn keep_marker(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<PreparedPut, PreparePutError>()? {
            Ok(prepared) => {
                self.marker = Some(prepared.into_config(Some(BackendStream::empty())));
                self.maybe_prepare_publish()
            }
            Err(PreparePutError::BucketNotFound) => self.end_or_cleanup(Err(VfsError::NotFound)),
            Err(PreparePutError::Unavailable(reason)) => {
                self.end_or_cleanup(Err(VfsError::Unavailable(reason)))
            }
        }
    }

    /// Keeps the prepared publish and obtains the stream to publish.
    fn keep_prepared(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<PreparedPut, PreparePutError>()? {
            Ok(prepared) => {
                self.prepared_publish = Some(prepared);
                self.obtain_stream()
            }
            Err(PreparePutError::BucketNotFound) => self.end_or_cleanup(Err(VfsError::NotFound)),
            Err(PreparePutError::Unavailable(reason)) => {
                self.end_or_cleanup(Err(VfsError::Unavailable(reason)))
            }
        }
    }

    /// Plans the base ranges a temporary draft is missing and authorizes reading them.
    fn plan_draft(&mut self, result: IoResult) -> RetryCloseTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointPlan { missing_base, .. }) => {
                self.pending_base = chunked(&missing_base);
                if self.pending_base.is_empty() {
                    return self.step_draft_checkpoint();
                }
                let Some(StageBase::Committed { version_id, .. }) = self.publish_base else {
                    return self.end_or_cleanup(Err(VfsError::CorruptStage));
                };
                let summary = self.summary.as_ref().ok_or(VfsError::Conflict)?;
                let context = smb_context(self.serving, &self.record, self.now_ms);
                let mut request = VfsRequest::new(
                    VfsAccess::Get,
                    &self.record.scope.bucket,
                    Some(&summary.key),
                );
                request.version_id = Some(version_id);
                self.call(
                    RetryCloseStep::AuthorizeBase,
                    authorize_call(&context, request),
                )
            }
            Ok(other) => {
                self.temp_draft = None;
                self.end_or_cleanup(Err(unexpected(&other)))
            }
            Err(VfsError::Conflict | VfsError::NoSpace) => {
                self.temp_draft = None;
                self.end_or_cleanup(Err(VfsError::Unavailable(
                    "temporary close draft busy".into(),
                )))
            }
            Err(error) => {
                self.temp_draft = None;
                self.end_or_cleanup(Err(error))
            }
        }
    }

    /// Keeps the grant to read the committed base and continues the draft.
    fn grant_base(&mut self, result: IoResult) -> RetryCloseTurn {
        match grant_of(result) {
            Ok(grant) => {
                self.base_grant = Some(grant);
                self.step_draft_checkpoint()
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Collects one base range read for the draft.
    fn collect_base(&mut self, result: IoResult) -> RetryCloseTurn {
        let range = self
            .pending_base
            .first()
            .copied()
            .ok_or(VfsError::Conflict)?;
        match collect_call(result, range.length) {
            Ok(Some(call)) => self.call(RetryCloseStep::CollectBase, call),
            Ok(None) => self.end_or_cleanup(Err(VfsError::StaleHandle)),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Fills the draft with one collected base range.
    fn fill_draft(&mut self, result: IoResult) -> RetryCloseTurn {
        match collected(result) {
            Ok(data) => {
                let range = self.pending_base.remove(0);
                if data.len() as u64 != range.length {
                    return self.end_or_cleanup(Err(VfsError::StaleHandle));
                }
                let Some((_, _, stage_id, generation)) = self.temp_draft else {
                    return self.end_or_cleanup(Err(VfsError::Conflict));
                };
                let fill = VfsEffect::FillCheckpoint {
                    stage_id,
                    generation,
                    offset: range.offset,
                    data,
                };
                self.call(RetryCloseStep::FillDraft, vfs_call(fill))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Continues the draft once a base range is filled.
    fn continue_draft(&mut self, result: IoResult) -> RetryCloseTurn {
        match vfs_event(result) {
            Ok(VfsEvent::Done) => self.step_draft_checkpoint(),
            Ok(other) => self.end_or_cleanup(Err(unexpected(&other))),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Opens the sealed draft as the publish stream.
    fn open_draft(&mut self, result: IoResult) -> RetryCloseTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointWritten { size, .. }) => {
                let Some((_, _, stage_id, generation)) = self.temp_draft else {
                    return self.end_or_cleanup(Err(VfsError::Conflict));
                };
                let open = VfsEffect::OpenCheckpoint {
                    stage_id,
                    generation,
                    expected_size: size,
                };
                self.call(RetryCloseStep::OpenCheckpoint, vfs_call(open))
            }
            Ok(other) => self.end_or_cleanup(Err(unexpected(&other))),
            Err(VfsError::NoSpace) => self.end_or_cleanup(Err(VfsError::Unavailable(
                "temporary close draft out of space".into(),
            ))),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the checkpoint stream and saves the publish attempt before closing.
    fn keep_stream(&mut self, result: IoResult) -> RetryCloseTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointStream(stream)) => {
                self.publish_stream = Some(stream);
                self.save_and_close()
            }
            Ok(other) => self.end_or_cleanup(Err(unexpected(&other))),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Runs the close with its publish once the attempt is saved.
    fn run_publish(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<u64, VfsError>()? {
            Ok(generation) => {
                self.record.generation = generation;
                let input = self.pending_publish.take().ok_or(VfsError::Conflict)?;
                let prepared = self.prepared_publish.take().ok_or(VfsError::Conflict)?;
                let stream = self.publish_stream.take().ok_or(VfsError::Conflict)?;
                let put = prepared.into_config(Some(stream));
                self.run_close(Some((input, put)))
            }
            Err(VfsError::Conflict) => {
                self.lost_lease = true;
                self.end_or_cleanup(Err(VfsError::Conflict))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Ends the close and clears the prior attempt when it succeeded. A refusal that may be for
    /// good, as another version replaced the base, is checked first.
    fn end_close(&mut self, result: IoResult) -> RetryCloseTurn {
        let close_result = result.child::<CloseOutcome, VfsError>()?;
        if close_result.is_ok() {
            self.record.prior_publish = None;
        }
        let sealed = self.record.sealed_checkpoint.is_some() && self.live_stage.is_none();
        let conflict = matches!(close_result, Err(VfsError::Conflict));
        let refused = matches!(&close_result, Err(error) if is_sealed_refusal(error));
        if sealed && (conflict || refused) {
            self.retain_refusal = refused;
            let scope = self.record.scope.clone();
            let permit = VfsEffect::AcquirePermit { scope };
            return self.call(RetryCloseStep::Permit, vfs_call(permit));
        }
        self.end_or_cleanup(close_result)
    }

    /// Looks the instance up again under the permit, which keeps new writers from joining it.
    fn recheck_instance(&mut self, result: IoResult) -> RetryCloseTurn {
        self.held.permit_taken(result)?;
        let lookup = VfsEffect::LookupById {
            scope: self.record.scope.clone(),
            instance_id: self.record.instance_id,
        };
        self.call(RetryCloseStep::Recheck, vfs_call(lookup))
    }

    /// Reads the head only while the sealed bytes are all the instance holds: a writer or newer
    /// edits end with a close of their own.
    fn recheck_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        let found = match vfs_event(result)? {
            VfsEvent::Instance(found) => found,
            other => return Err(unexpected(&other)),
        };
        let sealed = self.record.sealed_checkpoint.as_ref();
        let sealed = sealed.ok_or(VfsError::Conflict)?;
        let whole = found.filter(|found| {
            found.writer_count == 0
                && found.detached.is_none()
                && found.identity == self.record.identity
                && found.stage_id == Some(sealed.stage_id)
                && found.generation == sealed.generation
                && found.sealed_edit == Some(found.edit_generation)
        });
        let Some(found) = whole else {
            self.retain_refusal = false;
            return self.end_or_cleanup(Err(VfsError::Conflict));
        };
        self.record.key = found.key;
        if std::mem::take(&mut self.retain_refusal) {
            return self.retain_sealed();
        }
        self.read_name()
    }

    /// Reads the name head once the sealed checkpoint is intact on disk.
    fn read_head(&mut self, result: IoResult) -> RetryCloseTurn {
        if self.record.wants_delete() {
            // Without its file a refused delete has nothing to keep, and no row may name it.
            if let Ok(VfsEvent::StageChecked { valid: false, .. }) = vfs_event(result) {
                self.record.sealed_checkpoint = None;
            }
            return self.start_restored_delete();
        }
        match vfs_event(result) {
            Ok(VfsEvent::StageChecked { valid: true, .. }) => self.read_name(),
            Ok(VfsEvent::StageChecked { valid: false, size }) => {
                error!(
                    bucket = %self.record.scope.bucket,
                    key = %self.record.key,
                    open_id = %self.record.open_id,
                    size,
                    "Pending SMB close checkpoint missing or truncated; retaining obligation"
                );
                self.end_or_cleanup(Err(VfsError::Unavailable(
                    "pending SMB close checkpoint missing on disk; retaining obligation".into(),
                )))
            }
            Ok(other) => self.end_or_cleanup(Err(unexpected(&other))),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Reads the head and token of the name.
    fn read_name(&mut self) -> RetryCloseTurn {
        let reads = name_reads(&self.record.scope.bucket, &self.record.key)?;
        self.call(RetryCloseStep::ReadHead, IoCall::Read(reads))
    }

    /// Authorizes publishing the sealed checkpoint while its base holds, or retains it.
    fn authorize_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        let [head, watch] = aruna_core::rows::values::<2>(result)?;
        let (head, watch) = (head_of(head.as_ref())?, token_of(watch.as_ref())?);
        let sealed = self
            .record
            .sealed_checkpoint
            .as_ref()
            .ok_or(VfsError::Conflict)?;
        let holds = match sealed.base {
            StageBase::Committed {
                life_id,
                version_id,
            } => {
                live_life(head.as_ref()) == Some(life_id)
                    && head.as_ref().map(|item| item.version_id) == Some(version_id)
            }
            StageBase::Unpublished { token, .. } => {
                live_life(head.as_ref()).is_none() && watch == Some(token)
            }
        };
        if !holds {
            return self.retain_sealed();
        }
        // The refusal had another cause, so the live instance publishes on a later try.
        if self.held.permit.is_some() {
            return self.end_or_cleanup(Err(VfsError::Conflict));
        }
        let context = smb_context(self.serving, &self.record, self.now_ms);
        let mut request = VfsRequest::new(
            VfsAccess::Put,
            &self.record.scope.bucket,
            Some(&self.record.key),
        );
        request.length = Some(sealed.logical_size);
        self.call(
            RetryCloseStep::AuthorizeSealed,
            authorize_call(&context, request),
        )
    }

    /// Keeps the publish grant and prepares the sealed write.
    fn prepare_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match grant_of(result) {
            Ok(grant) => {
                let sealed = self
                    .record
                    .sealed_checkpoint
                    .as_ref()
                    .ok_or(VfsError::Conflict)?;
                let exists = matches!(sealed.base, StageBase::Committed { .. });
                let (node_id, realm_id) = self.serving;
                let prepare = PreparePutOperation::new(PreparePutInput {
                    realm_id,
                    node_id,
                    user_id: self.record.owner_user,
                    bucket: self.record.scope.bucket.clone(),
                    key: self.record.key.clone(),
                    content_length: sealed.logical_size,
                    exists,
                    preassigned_version_id: None,
                    routing: self.routing.clone(),
                });
                self.sealed_grant = Some(grant);
                self.call(RetryCloseStep::PrepareSealed, IoCall::child(prepare))
            }
            Err(VfsError::Denied | VfsError::ReadOnly) => self.retain_sealed(),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the prepared sealed write and opens the sealed checkpoint.
    fn open_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<PreparedPut, PreparePutError>()? {
            Ok(prepared) => {
                self.prepared_publish = Some(prepared);
                let sealed = self
                    .record
                    .sealed_checkpoint
                    .as_ref()
                    .ok_or(VfsError::Conflict)?;
                let open = VfsEffect::OpenCheckpoint {
                    stage_id: sealed.stage_id,
                    generation: sealed.generation,
                    expected_size: sealed.logical_size,
                };
                self.call(RetryCloseStep::OpenSealed, vfs_call(open))
            }
            Err(PreparePutError::BucketNotFound) => self.retain_sealed(),
            Err(PreparePutError::Unavailable(reason)) => {
                self.end_or_cleanup(Err(VfsError::Unavailable(reason)))
            }
        }
    }

    /// Keeps the sealed stream and saves the publish attempt before writing.
    fn save_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match vfs_event(result) {
            Ok(VfsEvent::CheckpointStream(stream)) => {
                let sealed = self
                    .record
                    .sealed_checkpoint
                    .as_ref()
                    .ok_or(VfsError::Conflict)?;
                self.publish_stream = Some(stream);
                let attempt_id = self.ids.mint(self.now_ms);
                self.record.prior_publish = Some(PublishAttempt {
                    attempt_id,
                    key: self.record.key.clone(),
                    logical_size: sealed.logical_size,
                    expected_edit: None,
                });
                let save = SaveCloseOperation::new(self.record.clone(), self.record.generation);
                self.call(RetryCloseStep::SaveSealedPrior, IoCall::child(save))
            }
            Ok(other) => self.end_or_cleanup(Err(unexpected(&other))),
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Keeps the saved generation and writes the sealed checkpoint.
    fn put_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<u64, VfsError>()? {
            Ok(generation) => {
                self.record.generation = generation;
                self.dispatch_sealed_put()
            }
            Err(VfsError::Conflict) => {
                self.lost_lease = true;
                self.end_or_cleanup(Err(VfsError::Conflict))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Syncs the written sealed checkpoint; some refusals retain it instead.
    fn sync_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<PutObjectResult, PutObjectError>()? {
            Ok(_) => self.call(RetryCloseStep::SyncSealed, IoCall::Sync),
            Err(error) => match refusal(&error) {
                Some(
                    VfsError::Conflict
                    | VfsError::Exists
                    | VfsError::StaleHandle
                    | VfsError::Denied
                    | VfsError::ReadOnly
                    | VfsError::NameTooLong,
                ) => self.retain_sealed(),
                Some(refused) => self.end_or_cleanup(Err(refused)),
                None => self.end_or_cleanup(Err(VfsError::Unavailable(error.to_string()))),
            },
        }
    }

    /// Settles the synced sealed publish attempt.
    fn settle_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        result.done()?;
        let prior = self
            .record
            .prior_publish
            .clone()
            .ok_or(VfsError::Conflict)?;
        let settle = SettlePublishOperation::detached(self.serving, self.record.clone(), prior);
        self.call(RetryCloseStep::SettleSealed, IoCall::child(settle))
    }

    /// Ends the restarted close once its sealed publish is settled.
    fn close_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<Option<Ulid>, VfsError>()? {
            Ok(_) => {
                self.record.prior_publish = None;
                self.finish_sealed(CloseOutcome::Closed)
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Checks that the delete owner's mount still admits this key, then reads its host.
    fn check_mount(&mut self, result: IoResult) -> RetryCloseTurn {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let binding = record_of::<NfsMountBinding>(row.as_ref())?;
        let owner = self
            .record
            .disposition_owner
            .as_ref()
            .ok_or(VfsError::Conflict)?;
        let held = binding.filter(|binding| {
            binding.revoked_at_ms.is_none()
                && !binding.read_only
                && binding.access_key == owner.access_key
                && binding.owner == owner.user
                && scope_matches(&binding.target, &self.record.scope)
                && export_holds(&binding.target, &self.record.scope.bucket, &self.record.key)
        });
        let Some(binding) = held else {
            return self.end_or_cleanup(Err(VfsError::Denied));
        };
        let read = state_read(&[VfsKey::Host(binding.host_id)])?;
        self.owner_binding = Some(binding);
        self.call(RetryCloseStep::OwnerHost, read)
    }

    /// Checks that the host still admits the owner's mount, then prepares the delete.
    fn check_host(&mut self, result: IoResult) -> RetryCloseTurn {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let host = record_of::<EnrolledHostRecord>(row.as_ref())?;
        let binding = self.owner_binding.take().ok_or(VfsError::Conflict)?;
        if !host.is_some_and(|host| host.admits(&binding)) {
            return self.end_or_cleanup(Err(VfsError::Denied));
        }
        self.delete_target = Some((binding.target, VfsProtocol::Nfs));
        self.prepare_delete_marker()
    }

    /// Keeps the prepared parent marker and removes the restored name.
    fn remove_restored(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<PreparedPut, PreparePutError>()? {
            Ok(prepared) => {
                self.marker = Some(prepared.into_config(Some(BackendStream::empty())));
                self.run_restored_remove()
            }
            Err(PreparePutError::BucketNotFound) => self.end_or_cleanup(Ok(CloseOutcome::Deleted)),
            Err(PreparePutError::Unavailable(reason)) => {
                self.end_or_cleanup(Err(VfsError::Unavailable(reason)))
            }
        }
    }

    /// Ends the restored delete; a name that is already gone counts as deleted.
    fn end_remove(&mut self, result: IoResult) -> RetryCloseTurn {
        let removed = result.child::<(), VfsError>()?;
        if matches!(removed, Err(VfsError::NotFound | VfsError::StaleHandle))
            && let Some(saved) = saved_identity(&self.record)
        {
            self.record.identity = saved;
            return self.start_restored_delete();
        }
        match removed {
            Ok(()) | Err(VfsError::NotFound | VfsError::StaleHandle) => {
                self.end_or_cleanup(Ok(CloseOutcome::Deleted))
            }
            Err(error) => self.end_or_cleanup(Err(error)),
        }
    }

    /// Removes the reclaimed sealed checkpoint once the row deletion is synced.
    fn remove_sealed(&mut self, result: IoResult) -> RetryCloseTurn {
        result.done()?;
        if let Some((stage_id, generation)) = self.reclaim_sealed.take() {
            let remove = VfsEffect::RemoveCheckpoint {
                stage_id,
                generation,
            };
            return self.call(RetryCloseStep::RemoveSealed, vfs_call(remove));
        }
        Ok(Next::Done(RetryCloseOutcome::Ended))
    }

    /// Removes the aborted temporary draft before finishing the attempt.
    fn remove_draft(&mut self, result: IoResult) -> RetryCloseTurn {
        log_cleanup(result, false, "retry_cleanup_abort")?;
        if let Some((_, _, stage_id, generation)) = self.temp_draft.take() {
            let remove = VfsEffect::RemoveCheckpoint {
                stage_id,
                generation,
            };
            return self.call(RetryCloseStep::CleanupRemove, vfs_call(remove));
        }
        self.finish_attempt()
    }

    /// Reports the planned next retry once the updated record is saved.
    fn end_retry(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<u64, VfsError>()? {
            Ok(generation) => {
                self.record.generation = generation;
                Ok(Next::Done(RetryCloseOutcome::Pending {
                    next_at_ms: self.next_at_ms,
                }))
            }
            Err(VfsError::Conflict) => Ok(Next::Done(RetryCloseOutcome::Skipped)),
            Err(error) => {
                warn!(error = %error, "Failed to update pending SMB close retry state");
                Ok(Next::Done(RetryCloseOutcome::Pending {
                    next_at_ms: self.next_at_ms,
                }))
            }
        }
    }

    /// Syncs the row deletion before reclaiming its sealed checkpoint, or ends.
    fn sync_deleted(&mut self, result: IoResult) -> RetryCloseTurn {
        match result.child::<(), VfsError>()? {
            Ok(()) => {
                if self.reclaim_sealed.is_some() {
                    return self.call(RetryCloseStep::SyncDeleted, IoCall::Sync);
                }
                Ok(Next::Done(RetryCloseOutcome::Ended))
            }
            Err(VfsError::Conflict) => Ok(Next::Done(RetryCloseOutcome::Skipped)),
            Err(error) => Err(error),
        }
    }

    fn call(&mut self, step: RetryCloseStep, call: IoCall) -> RetryCloseTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn start_work(&mut self) -> RetryCloseTurn {
        if self.restarted {
            return self.recover_after_restart();
        }
        self.lookup_instance()
    }

    fn lookup_instance(&mut self) -> RetryCloseTurn {
        let lookup = LookupInstanceOperation::new(
            self.record.scope.clone(),
            InstanceTarget::Instance(self.record.instance_id),
        );
        self.call(RetryCloseStep::LookupInstance, IoCall::child(lookup))
    }

    fn recover_after_restart(&mut self) -> RetryCloseTurn {
        if self.record.wants_delete() && self.record.sealed_checkpoint.is_none() {
            return self.start_restored_delete();
        }
        if let Some(sealed) = &self.record.sealed_checkpoint {
            let check = VfsEffect::CheckStage {
                stage_id: sealed.stage_id,
                generation: sealed.generation,
                expected_size: sealed.logical_size,
            };
            return self.call(RetryCloseStep::CheckStage, vfs_call(check));
        }
        self.end_or_cleanup(Ok(CloseOutcome::Closed))
    }

    fn start_restored_delete(&mut self) -> RetryCloseTurn {
        if let Some(owner) = &self.record.disposition_owner
            && !owner.mount_id.is_nil()
        {
            let read = state_read(&[VfsKey::Mount(owner.mount_id)])?;
            return self.call(RetryCloseStep::OwnerMount, read);
        }
        let target =
            NfsMountTarget::for_bucket(&self.record.scope.bucket, self.record.scope.incarnation)?;
        self.delete_target = Some((target, VfsProtocol::Smb));
        self.prepare_delete_marker()
    }

    fn prepare_delete_marker(&mut self) -> RetryCloseTurn {
        let Some((parent, _)) = split_parent(&self.record.key) else {
            return self.end_or_cleanup(Ok(CloseOutcome::Deleted));
        };
        if parent.is_empty() {
            return self.run_restored_remove();
        }
        let (node_id, realm_id) = self.serving;
        let user_id = self
            .record
            .disposition_owner
            .as_ref()
            .map_or(self.record.owner_user, |owner| owner.user);
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id,
            node_id,
            user_id,
            bucket: self.record.scope.bucket.clone(),
            key: marker_key(parent),
            content_length: 0,
            exists: false,
            preassigned_version_id: None,
            routing: self.routing.clone(),
        });
        self.call(RetryCloseStep::PrepareDeleteMarker, IoCall::child(prepare))
    }

    fn run_restored_remove(&mut self) -> RetryCloseTurn {
        let (target, protocol) = match self.delete_target.take() {
            Some(pair) => pair,
            None => (
                NfsMountTarget::for_bucket(
                    &self.record.scope.bucket,
                    self.record.scope.incarnation,
                )?,
                VfsProtocol::Smb,
            ),
        };
        let access_key = self
            .record
            .disposition_owner
            .as_ref()
            .map_or_else(|| self.record.access_key.clone(), |o| o.access_key.clone());
        let (node_id, realm_id) = self.serving;
        let context = VfsAccessContext {
            realm_id,
            node_id,
            access_key,
            protocol,
            target,
            read_only: false,
            now_ms: self.now_ms,
        };
        let input = RemoveInput {
            context,
            key: self.record.key.clone(),
            kind: self.record.kind,
            handle_id: None,
            identity: self.record.identity.clone(),
            instance_id: None,
            attempt_id: self.ids.mint(self.now_ms),
        };
        let mut remove = VfsRemoveOperation::new(input);
        if let Some(marker) = self.marker.take() {
            remove = remove.with_parent_marker(marker);
        }
        self.call(RetryCloseStep::RemoveRestored, IoCall::child(remove))
    }

    fn retain_sealed(&mut self) -> RetryCloseTurn {
        let Some(sealed) = self.record.sealed_checkpoint.clone() else {
            return self.end_or_cleanup(Ok(CloseOutcome::Closed));
        };
        let stage = NfsStageRecord {
            stage_id: sealed.stage_id,
            handle_id: sealed.handle_id.unwrap_or_default(),
            owner: StageOwner {
                user: self.record.owner_user,
                access_key: self.record.access_key.clone(),
                mount_id: Ulid::nil(),
                scope: StageScope::User,
            },
            key: self.record.key.clone(),
            generation: sealed.generation,
            checkpoint: format!("chk-{}-{}.bin", sealed.stage_id, sealed.generation),
            logical_size: sealed.logical_size,
            base: sealed.base,
            source_copies: Vec::new(),
            source_policies: Vec::new(),
            destination_copies: Vec::new(),
            destination_policies: Vec::new(),
            disposition: StageDisposition::Retained {
                reason: DetachReason::LostLife,
            },
            quota_retry: None,
            foreign_life: None,
            updated_at_ms: self.now_ms,
        };
        let row = state_row(
            &VfsKey::RetainedStage(self.record.scope.clone(), sealed.stage_id),
            &stage,
        )?;
        self.call(RetryCloseStep::RetainStage, IoCall::Write(vec![row]))
    }

    /// Takes the instance off its name once recovery keeps its bytes; its readers stay served.
    fn detach_instance(&mut self, sealed: &SealedClose) -> RetryCloseTurn {
        let retain = VfsEffect::RetainInstance {
            scope: self.record.scope.clone(),
            instance_id: self.record.instance_id,
            stage_id: sealed.stage_id,
            generation: sealed.generation,
            reason: DetachReason::LostLife,
        };
        self.call(RetryCloseStep::Detached, vfs_call(retain))
    }

    fn finish_sealed(&mut self, outcome: CloseOutcome) -> RetryCloseTurn {
        self.end_or_cleanup(Ok(outcome))
    }

    fn prepare_marker(&mut self) -> RetryCloseTurn {
        let (node_id, realm_id) = self.serving;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id,
            node_id,
            user_id: self.record.owner_user,
            bucket: self.record.scope.bucket.clone(),
            key: String::new(),
            content_length: 0,
            exists: false,
            preassigned_version_id: None,
            routing: self.routing.clone(),
        });
        self.call(RetryCloseStep::PrepareMarker, IoCall::child(prepare))
    }

    fn maybe_prepare_publish(&mut self) -> RetryCloseTurn {
        let Some(summary) = self.summary.clone() else {
            return self.run_close(None);
        };
        if !owns_publish(self.record.write, self.record.wants_delete(), &summary) {
            return self.run_close(None);
        }
        let base = match stage_base_of(&summary, self.record.version_id) {
            Ok(base) => base,
            Err(error) => return self.end_or_cleanup(Err(error)),
        };
        let exists = matches!(base, StageBase::Committed { .. });
        self.publish_base = Some(base);
        let (node_id, realm_id) = self.serving;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id,
            node_id,
            user_id: self.record.owner_user,
            bucket: self.record.scope.bucket.clone(),
            key: summary.key,
            content_length: summary.logical_size,
            exists,
            preassigned_version_id: None,
            routing: self.routing.clone(),
        });
        self.call(RetryCloseStep::PreparePublish, IoCall::child(prepare))
    }

    fn obtain_stream(&mut self) -> RetryCloseTurn {
        let summary = self.summary.as_ref().ok_or(VfsError::Conflict)?;
        if summary.logical_size == 0 {
            self.publish_stream = Some(BackendStream::empty());
            return self.save_and_close();
        }
        if let Some(stage_id) = summary.stage_id
            && summary.sealed_edit == Some(summary.edit_generation)
        {
            let open = VfsEffect::OpenCheckpoint {
                stage_id,
                generation: summary.generation,
                expected_size: summary.logical_size,
            };
            return self.call(RetryCloseStep::OpenCheckpoint, vfs_call(open));
        }
        // Seal a temporary draft checkpoint so the volatile overlay streams straight from disk.
        let draft_id = self.ids.mint(self.now_ms);
        let begin = VfsEffect::BeginCheckpoint {
            scope: self.record.scope.clone(),
            instance_id: self.record.instance_id,
            stage_id: draft_id,
            generation: 1,
            group_id: self.record.group_id,
        };
        self.temp_draft = Some((
            self.record.scope.clone(),
            self.record.instance_id,
            draft_id,
            1,
        ));
        self.call(RetryCloseStep::BeginDraft, vfs_call(begin))
    }

    fn step_draft_checkpoint(&mut self) -> RetryCloseTurn {
        if let Some(range) = self.pending_base.first().copied() {
            let Some(StageBase::Committed { version_id, .. }) = self.publish_base else {
                return self.end_or_cleanup(Err(VfsError::CorruptStage));
            };
            let grant = self.base_grant.as_ref().ok_or(VfsError::Denied)?;
            let summary = self.summary.as_ref().ok_or(VfsError::Conflict)?;
            let context = smb_context(self.serving, &self.record, self.now_ms);
            let call = range_read(&context, grant, &summary.key, version_id, range);
            return self.call(RetryCloseStep::ReadBase, call);
        }
        let Some((scope, instance_id, stage_id, generation)) = self.temp_draft.clone() else {
            return self.end_or_cleanup(Err(VfsError::Conflict));
        };
        let seal = VfsEffect::SealCheckpoint {
            scope,
            instance_id,
            stage_id,
            generation,
        };
        self.call(RetryCloseStep::SealDraft, vfs_call(seal))
    }

    fn save_and_close(&mut self) -> RetryCloseTurn {
        let summary = self.summary.as_ref().ok_or(VfsError::Conflict)?;
        let base = self.publish_base.clone().ok_or(VfsError::Conflict)?;
        let attempt_id = self.ids.mint(self.now_ms);
        let input = PublishInput {
            context: smb_context(self.serving, &self.record, self.now_ms),
            instance_id: self.record.instance_id,
            key: summary.key.clone(),
            handle_id: summary.handle_id,
            base,
            replaces: false,
            stage: self.live_stage.clone(),
            logical_size: summary.logical_size,
            attempt_id,
            updates: Vec::new(),
            expected_edit: Some(summary.edit_generation),
            require_writerless: false,
        };
        self.record.prior_publish = Some(PublishAttempt {
            attempt_id,
            key: input.key.clone(),
            logical_size: input.logical_size,
            expected_edit: input.expected_edit,
        });
        self.pending_publish = Some(input);
        let save = SaveCloseOperation::new(self.record.clone(), self.record.generation);
        self.call(RetryCloseStep::SavePrior, IoCall::child(save))
    }

    fn run_close(&mut self, publish: Option<(PublishInput, PutObjectConfig)>) -> RetryCloseTurn {
        let input = CloseInput {
            context: smb_context(self.serving, &self.record, self.now_ms),
            scope: self.record.scope.clone(),
            open_id: self.record.open_id,
            publish,
            stage: self.live_stage.clone(),
        };
        let mut close = VfsCloseOperation::new(input).with_instance(self.record.instance_id);
        if self.record.write
            && !self.record.delete_on_close
            && self.record.sealed_checkpoint.is_some()
        {
            close = close.with_keep_dirty();
        }
        if self.record.wants_delete() {
            close = close.with_keep_delete();
        }
        if let Some(marker) = self.marker.take() {
            close = close.with_parent_marker(marker);
        }
        self.call(RetryCloseStep::Close, IoCall::child(close))
    }

    fn dispatch_sealed_put(&mut self) -> RetryCloseTurn {
        let sealed = self
            .record
            .sealed_checkpoint
            .clone()
            .ok_or(VfsError::Conflict)?;
        let prior = self
            .record
            .prior_publish
            .clone()
            .ok_or(VfsError::Conflict)?;
        let grant = self.sealed_grant.as_ref().ok_or(VfsError::Denied)?;
        let prepared = self.prepared_publish.take().ok_or(VfsError::Conflict)?;
        let stream = self.publish_stream.take().ok_or(VfsError::Conflict)?;
        let mut config = prepared.into_config(Some(stream));
        let version_id = *config
            .preassigned_version_id
            .get_or_insert(prior.attempt_id);
        let fresh = match sealed.base {
            StageBase::Unpublished { token, .. } => Some(token),
            StageBase::Committed { .. } => None,
        };
        let life_id = match sealed.base {
            StageBase::Committed { life_id, .. } => life_id,
            StageBase::Unpublished { .. } => fresh.unwrap_or_default(),
        };
        let receipt = VfsReceipt {
            attempt_id: prior.attempt_id,
            scope: self.record.scope.clone(),
            created_at_ms: self.now_ms,
            change: ReceiptChange::FilePublish {
                key: self.record.key.clone(),
                version_id,
                life_id,
                handle_id: sealed.handle_id,
                stage_id: Some(sealed.stage_id),
            },
        };
        let mut guards = Vec::new();
        if let StageBase::Unpublished { token, .. } = sealed.base {
            let watch = watch_key(&self.record.scope.bucket, &self.record.key)?;
            let value = Value::from(encode_token(token).to_vec());
            guards.push((VFS_WATCH_KEYSPACE, watch, Some(value)));
        }
        let writes = vec![state_row(&VfsKey::Receipt(prior.attempt_id), &receipt)?];
        let fence = RowFence::new(guards, Vec::new()).with_writes(writes);
        let mut put = PutObjectOperation::new(config)
            .with_bucket_guard(grant.bucket.clone())
            .with_preserve_envelope(true)
            .with_row_fence(fence);
        put = match sealed.base {
            StageBase::Committed {
                version_id,
                life_id,
            } => put
                .with_expected_life(Some(life_id))
                .with_expected_head(Some(version_id)),
            StageBase::Unpublished { predecessor, .. } => put
                .with_expected_life(None)
                .with_expected_head(predecessor)
                .with_life(fresh.ok_or(VfsError::Conflict)?),
        };
        self.call(RetryCloseStep::PutSealed, IoCall::child(put))
    }

    fn end_or_cleanup(&mut self, outcome: Result<CloseOutcome, VfsError>) -> RetryCloseTurn {
        self.outcome = Some(outcome);
        if let Some((scope, instance_id, stage_id, generation)) = self.temp_draft.clone() {
            let abort = VfsEffect::AbortCheckpoint {
                scope,
                instance_id,
                stage_id,
                generation,
            };
            return self.call(RetryCloseStep::CleanupAbort, vfs_call(abort));
        }
        self.finish_attempt()
    }

    fn finish_attempt(&mut self) -> RetryCloseTurn {
        if let Some(release) = self.held.release().pop() {
            return self.call(RetryCloseStep::Released, release);
        }
        if self.lost_lease {
            return Ok(Next::Done(RetryCloseOutcome::Skipped));
        }
        let outcome = self.outcome.take().ok_or(VfsError::Conflict)?;
        // Keep sealed bytes queued on quota refusal so freeing quota publishes them later.
        let retain_quota = self.record.sealed_checkpoint.is_some()
            && matches!(outcome, Err(VfsError::QuotaExceeded));
        let done = !retain_quota
            && close_retry_done(
                outcome
                    .as_ref()
                    .map(|out| (out.clone(), self.owner))
                    .map_err(Clone::clone),
            );
        if done {
            if self.restarted && outcome.is_err() && self.record.sealed_checkpoint.is_some() {
                return self.retain_sealed();
            }
            let own_sealed = self
                .record
                .sealed_checkpoint
                .as_ref()
                .is_some_and(|sealed| {
                    self.live_stage.as_ref().is_none_or(|stage| {
                        stage.stage_id != sealed.stage_id || stage.generation != sealed.generation
                    })
                });
            if own_sealed && let Some(sealed) = self.record.sealed_checkpoint.take() {
                self.reclaim_sealed = Some((sealed.stage_id, sealed.generation));
            }
            // Retire and sync the durable row before removing its checkpoint file on disk.
            let delete = DeleteCloseOperation::new(
                self.record.scope.clone(),
                self.record.open_id,
                self.record.generation,
            );
            return self.call(RetryCloseStep::DeleteRow, IoCall::child(delete));
        }
        if matches!(
            outcome,
            Ok(CloseOutcome::Pending
                | CloseOutcome::DeleteDeferred
                | CloseOutcome::RetainedPending(_))
        ) {
            self.record.prior_publish = None;
        }
        let delay = close_retry_delay(self.record.attempts);
        self.record.attempts = self.record.attempts.saturating_add(1);
        let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.next_at_ms = self.now_ms.saturating_add(delay_ms);
        self.record.next_at_ms = self.next_at_ms;
        self.record.lease_until_ms = 0;
        let save = SaveCloseOperation::new(self.record.clone(), self.record.generation);
        self.call(RetryCloseStep::PersistRetry, IoCall::child(save))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryCloseStep {
    Claim,
    ReadBoot,
    SettlePrior,
    ClearPrior,
    LookupInstance,
    ReadLiveStage,
    PrepareMarker,
    PreparePublish,
    BeginDraft,
    AuthorizeBase,
    ReadBase,
    CollectBase,
    FillDraft,
    SealDraft,
    OpenCheckpoint,
    SavePrior,
    Close,
    Permit,
    Recheck,
    CheckStage,
    ReadHead,
    AuthorizeSealed,
    PrepareSealed,
    OpenSealed,
    SaveSealedPrior,
    PutSealed,
    SyncSealed,
    SettleSealed,
    RetainStage,
    SyncRetained,
    Detached,
    Released,
    OwnerMount,
    OwnerHost,
    PrepareDeleteMarker,
    RemoveRestored,
    SyncDeleted,
    RemoveSealed,
    CleanupAbort,
    CleanupRemove,
    PersistRetry,
    DeleteRow,
}

type RetryCloseTurn = Result<Next<RetryCloseOutcome>, VfsError>;

/// The identity of a new file once it is saved, which happens also after its close was queued.
fn saved_identity(record: &PendingCloseRecord) -> Option<HandleIdentity> {
    match record.identity {
        HandleIdentity::File(FileIdentity::Unpublished { token, .. }) => {
            let life_id = token;
            Some(HandleIdentity::File(FileIdentity::Committed { life_id }))
        }
        _ => None,
    }
}

/// True when a same-boot publication refusal is lasting and its sealed checkpoint must move to
/// retained recovery instead of being reclaimed.
fn is_sealed_refusal(error: &VfsError) -> bool {
    matches!(
        error,
        VfsError::Denied
            | VfsError::ReadOnly
            | VfsError::Quarantined
            | VfsError::KeyRequired
            | VfsError::StaleHandle
            | VfsError::ExpiredHandle
            | VfsError::Distributed
            | VfsError::NameTooLong
    )
}
