//! Durable sans-IO retry of one SMB pending close: live-boot close completion and post-restart
//! recovery from sealed checkpoints or stable object identities without instance-id collisions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::VFS_WATCH_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::stream::{BackendStream, ByteStream};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, EnrolledHostRecord, NfsMountBinding, NfsMountTarget, NfsStageRecord,
    PendingCloseRecord, PublishAttempt, ReceiptChange, StageBase, StageDisposition, StageOwner,
    StageScope, VfsBootState, VfsKey, VfsReceipt, encode_token,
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
        if self.record.wants_delete() {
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
            StageBase::Unpublished { .. } => Some(self.ids.mint(self.now_ms)),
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
            guards.push((VFS_WATCH_KEYSPACE.to_string(), watch, Some(value)));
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

