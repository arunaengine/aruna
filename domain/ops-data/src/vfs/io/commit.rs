//! Durable NFS checkpoint commit and guarded stage-row updates.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::Held;
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{
    VfsError, record_of, stage_key, state_key, state_read, state_row, unexpected, vfs_call,
    vfs_event,
};
use super::{chunked, collect_call, collected, range_read};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, HandleIdentity, NfsStageRecord, StageBase, VfsKey,
};
use aruna_core::vfs_effects::{ByteRange, InstanceSummary, VfsEffect, VfsEvent};
use ulid::Ulid;

/// One durable checkpoint of an instance's stage.
#[derive(Clone, Debug, PartialEq)]
pub struct CommitInput {
    pub context: VfsAccessContext,
    pub instance_id: u64,
    /// The stage row as it stands with the new generation filled in; its `base` names the
    /// exact version untouched ranges are copied from.
    pub record: NfsStageRecord,
    /// The generation the row named before, which stays until the new one is synced.
    pub previous: Option<NfsStageRecord>,
}

/// NFS `COMMIT` under the instance guard, held from the live stage read through promotion: a
/// fresh `s3.PutObject` admission at the guarded size, the next generation with missing base
/// ranges copied after an exact-version GET, sealed and synced, its `06` row written, promoted.
#[derive(Debug, PartialEq)]
pub struct VfsCommitOperation {
    pub(super) input: CommitInput,
    step: CommitStep,
    grant: Option<VfsGrant>,
    held: Held,
    pending: Vec<ByteRange>,
    dirty: bool,
    has_stage: bool,
    begun: bool,
    written: bool,
    /// The row write may have committed, so its sealed file may be named and stays.
    row_uncertain: bool,
    failure: Option<VfsError>,
    /// An earlier request's leftover claim and the promoted generation it would replace.
    draft: Option<(Ulid, u64, Option<u64>)>,
    /// The leftover claim already settled once, which must not come back.
    reconciled: Option<(Ulid, u64)>,
    /// The node keeps the staged bytes for recovery, also when their writer lost its rights.
    recovery: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommitStep {
    Guard,
    Wait,
    Instance,
    ReconcileSync,
    Reconcile,
    Reconciled,
    Authorize,
    Stage,
    Begin,
    Access,
    Base,
    Collect,
    Fill,
    Seal,
    Row,
    Synced,
    Settle,
    Check,
    Released,
    Promoted,
    Verifier,
}

type CommitTurn = Result<Next<[u8; 8]>, VfsError>;

impl Operation for VfsCommitOperation {
    type Output = [u8; 8];
    type Error = VfsError;

    fn first(&mut self) -> CommitTurn {
        self.guard()
    }

    fn next(&mut self, result: IoResult) -> CommitTurn {
        match self.step {
            CommitStep::Guard => self.guarded(result),
            CommitStep::Wait => {
                vfs_event(result)?;
                self.guard()
            }
            CommitStep::Instance => self.instance_read(result),
            CommitStep::ReconcileSync => self.reconcile_synced(result),
            CommitStep::Reconcile => self.reconcile_read(result),
            CommitStep::Reconciled => {
                vfs_event(result)?;
                let (scope, handle_id) = (self.scope()?, self.input.record.handle_id);
                let effect = VfsEffect::LookupHandle { scope, handle_id };
                self.call(CommitStep::Instance, vfs_call(effect))
            }
            CommitStep::Authorize => self.authorized(result),
            CommitStep::Stage => self.stage_read(result),
            CommitStep::Begin => self.planned(result),
            CommitStep::Access => {
                grant_of(result)?;
                self.next_base()
            }
            CommitStep::Base => self.base_read(result),
            CommitStep::Collect => self.base_collected(result),
            CommitStep::Fill => {
                vfs_event(result)?;
                self.next_base()
            }
            CommitStep::Seal => self.sealed(result),
            CommitStep::Row => self.row_done(result),
            CommitStep::Synced => {
                result.done()?;
                self.promote()
            }
            CommitStep::Settle => {
                result.done()?;
                let scope = self.scope()?;
                let live = stage_key(&scope, &self.input.record);
                let retained = VfsKey::RetainedStage(scope, self.input.record.stage_id);
                self.call(CommitStep::Check, state_read(&[live, retained])?)
            }
            CommitStep::Check => self.row_checked(result),
            CommitStep::Released => match vfs_event(result)? {
                VfsEvent::Done => Err(self.failure.take().unwrap_or(VfsError::Conflict)),
                other => Err(unexpected(&other)),
            },
            CommitStep::Promoted => {
                vfs_event(result)?;
                self.call(CommitStep::Verifier, vfs_call(VfsEffect::WriteVerifier))
            }
            CommitStep::Verifier => match vfs_event(result)? {
                VfsEvent::Verifier { verifier } => Ok(Next::Then {
                    output: verifier,
                    calls: self.held.release(),
                }),
                other => Err(unexpected(&other)),
            },
        }
    }

    /// Drops only the generation this request claimed and no row names; another request's
    /// sealed or promoted file, or one a row write of unknown outcome may name, is never
    /// touched. The guard goes last.
    fn abort(&mut self) -> Vec<IoCall> {
        let mut calls = Vec::new();
        if self.begun
            && !self.written
            && !self.row_uncertain
            && let Ok(scope) = self.scope()
        {
            let record = &self.input.record;
            calls.push(vfs_call(VfsEffect::AbortCheckpoint {
                scope,
                instance_id: self.input.instance_id,
                stage_id: record.stage_id,
                generation: record.generation,
            }));
        }
        calls.extend(self.held.release());
        calls
    }
}

impl VfsCommitOperation {
    pub fn new(input: CommitInput) -> Self {
        Self {
            input,
            step: CommitStep::Guard,
            grant: None,
            held: Held::default(),
            pending: Vec::new(),
            dirty: false,
            has_stage: false,
            begun: false,
            written: false,
            row_uncertain: false,
            failure: None,
            draft: None,
            reconciled: None,
            recovery: false,
        }
    }

    /// Seals bytes a refused close leaves: they only reach recovery, and nothing else is read.
    pub(crate) fn with_recovery(mut self) -> Self {
        self.recovery = true;
        self
    }

    fn call(&mut self, step: CommitStep, call: IoCall) -> CommitTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// The export's bucket incarnation, which every admission checks against the live one.
    fn scope(&self) -> Result<BucketScope, VfsError> {
        let (bucket, incarnation) = (self.input.context.bucket_scope()).ok_or(VfsError::Denied)?;
        Ok(BucketScope::new(bucket, incarnation))
    }

    fn bucket(&self) -> Result<String, VfsError> {
        Ok(self.scope()?.bucket)
    }

    fn guard(&mut self) -> CommitTurn {
        let scope = self.scope()?;
        let instances = vec![self.input.instance_id];
        let effect = VfsEffect::AcquireGuards { scope, instances };
        self.call(CommitStep::Guard, vfs_call(effect))
    }

    fn guarded(&mut self, result: IoResult) -> CommitTurn {
        if let Some(attempt_id) = self.held.guard_taken(result)? {
            let effect = VfsEffect::WaitAttempt { attempt_id };
            return self.call(CommitStep::Wait, vfs_call(effect));
        }
        let (scope, handle_id) = (self.scope()?, self.input.record.handle_id);
        let effect = VfsEffect::LookupHandle { scope, handle_id };
        self.call(CommitStep::Instance, vfs_call(effect))
    }

    /// The guarded size is the content length a fresh PUT admission checks, every time. The
    /// key and base come from the guarded instance too, so a flush or rename in between counts.
    fn instance_read(&mut self, result: IoResult) -> CommitTurn {
        let summary = match vfs_event(result)? {
            VfsEvent::Instance(Some(summary)) if summary.instance_id == self.input.instance_id => {
                summary
            }
            VfsEvent::Instance(_) => return Err(VfsError::StaleHandle),
            other => return Err(unexpected(&other)),
        };
        if let Some((stage_id, generation)) = summary.draft {
            return self.reconcile(&summary, stage_id, generation);
        }
        if summary.detached.is_some() {
            return Err(VfsError::StaleHandle);
        }
        self.input.record.base = match &summary.identity {
            HandleIdentity::File(FileIdentity::Committed { life_id }) => {
                let version_id = summary.base_version.ok_or(VfsError::Conflict)?;
                StageBase::Committed {
                    version_id,
                    life_id: *life_id,
                }
            }
            HandleIdentity::File(FileIdentity::Unpublished { token, predecessor }) => {
                StageBase::Unpublished {
                    token: *token,
                    predecessor: *predecessor,
                }
            }
            HandleIdentity::Directory(_) => return Err(VfsError::IsDirectory),
        };
        self.input.record.key = summary.key.clone();
        self.dirty = summary.dirty;
        self.has_stage = summary.stage_id.is_some();
        self.input.record.logical_size = summary.logical_size;
        let bucket = self.bucket()?;
        let mut request = VfsRequest::new(VfsAccess::Put, &bucket, Some(&self.input.record.key));
        request.length = Some(summary.logical_size);
        let call = authorize_call(&self.input.context, request);
        self.call(CommitStep::Authorize, call)
    }

    /// A claim left by an earlier request whose row write had an unknown outcome is settled
    /// against both durable rows, synced first, before a new generation starts.
    fn reconcile(
        &mut self,
        summary: &InstanceSummary,
        stage_id: Ulid,
        generation: u64,
    ) -> CommitTurn {
        if self.reconciled == Some((stage_id, generation)) {
            return Err(VfsError::Conflict);
        }
        let old = (summary.stage_id).filter(|id| *id == stage_id);
        self.draft = Some((stage_id, generation, old.map(|_| summary.generation)));
        self.call(CommitStep::ReconcileSync, IoCall::Sync)
    }

    /// Reads both rows only after the sync, so an unsynced row write is never promoted.
    fn reconcile_synced(&mut self, result: IoResult) -> CommitTurn {
        result.done()?;
        let stage_id = self.draft.as_ref().ok_or(VfsError::Conflict)?.0;
        let scope = self.scope()?;
        let live = VfsKey::LiveStage(scope.clone(), self.input.record.handle_id);
        let retained = VfsKey::RetainedStage(scope, stage_id);
        self.call(CommitStep::Reconcile, state_read(&[live, retained])?)
    }

    /// A live row naming the claim promotes it, a retained one keeps its file and only drops
    /// the claim, and a claim no row names is aborted; the handle is then looked up again.
    fn reconcile_read(&mut self, result: IoResult) -> CommitTurn {
        let [live, retained] = aruna_core::rows::values::<2>(result)?;
        let live = record_of::<NfsStageRecord>(live.as_ref())?;
        let retained = record_of::<NfsStageRecord>(retained.as_ref())?;
        let (stage_id, generation, old_generation) = self.draft.take().ok_or(VfsError::Conflict)?;
        let names = |row: &Option<NfsStageRecord>| {
            (row.as_ref())
                .is_some_and(|row| (row.stage_id, row.generation) == (stage_id, generation))
        };
        let (scope, instance_id) = (self.scope()?, self.input.instance_id);
        let effect = if names(&live) {
            VfsEffect::PromoteCheckpoint {
                scope,
                instance_id,
                stage_id,
                generation,
                old_generation,
            }
        } else if names(&retained) {
            VfsEffect::ReleaseDraft {
                scope,
                instance_id,
                stage_id,
                generation,
            }
        } else {
            VfsEffect::AbortCheckpoint {
                scope,
                instance_id,
                stage_id,
                generation,
            }
        };
        self.reconciled = Some((stage_id, generation));
        self.call(CommitStep::Reconciled, vfs_call(effect))
    }

    /// A clean instance has nothing to make durable except a new unpublished file's initial
    /// checkpoint; otherwise a dirty instance reads its live stage row.
    fn authorized(&mut self, result: IoResult) -> CommitTurn {
        self.grant = match grant_of(result) {
            Err(VfsError::Denied) if self.recovery => None,
            grant => Some(grant?),
        };
        let initial_create =
            matches!(self.input.record.base, StageBase::Unpublished { .. }) && !self.has_stage;
        if !self.dirty && !initial_create {
            return self.call(CommitStep::Verifier, vfs_call(VfsEffect::WriteVerifier));
        }
        let key = stage_key(&self.scope()?, &self.input.record);
        self.call(CommitStep::Stage, state_read(&[key])?)
    }

    /// The row as it stands under the guard is the previous generation and the new one follows
    /// it, so two requests never pick the same generation.
    fn stage_read(&mut self, result: IoResult) -> CommitTurn {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let current = record_of::<NfsStageRecord>(row.as_ref())?;
        if let Some(current) = &current {
            let overflow = VfsError::Vfs(aruna_core::vfs_effects::VfsFailure::Overflow);
            self.input.record.stage_id = current.stage_id;
            self.input.record.generation = current.generation.checked_add(1).ok_or(overflow)?;
        }
        self.input.previous = current;
        self.begin()
    }

    fn begin(&mut self) -> CommitTurn {
        let record = &self.input.record;
        let effect = VfsEffect::BeginCheckpoint {
            scope: self.scope()?,
            instance_id: self.input.instance_id,
            stage_id: record.stage_id,
            generation: record.generation,
            // The file server charges the group of the instance itself.
            group_id: (self.grant.as_ref()).map_or(Ulid::nil(), |grant| grant.bucket.group_id),
        };
        self.call(CommitStep::Begin, vfs_call(effect))
    }

    /// Only an accepted claim makes the generation this request's own to abort.
    fn planned(&mut self, result: IoResult) -> CommitTurn {
        let (missing_base, logical_size) = match vfs_event(result)? {
            VfsEvent::CheckpointPlan {
                missing_base,
                logical_size,
            } => (missing_base, logical_size),
            other => return Err(unexpected(&other)),
        };
        self.begun = true;
        self.input.record.logical_size = logical_size;
        self.pending = chunked(&missing_base);
        if self.pending.is_empty() {
            return self.next_base();
        }
        let StageBase::Committed { version_id, .. } = self.input.record.base else {
            return Err(VfsError::CorruptStage);
        };
        let bucket = self.bucket()?;
        let mut request = VfsRequest::new(VfsAccess::Get, &bucket, Some(&self.input.record.key));
        request.version_id = Some(version_id);
        let call = authorize_call(&self.input.context, request);
        self.call(CommitStep::Access, call)
    }

    fn next_base(&mut self) -> CommitTurn {
        let Some(range) = self.pending.first().copied() else {
            let record = &self.input.record;
            let effect = VfsEffect::SealCheckpoint {
                scope: self.scope()?,
                instance_id: self.input.instance_id,
                stage_id: record.stage_id,
                generation: record.generation,
            };
            return self.call(CommitStep::Seal, vfs_call(effect));
        };
        let StageBase::Committed { version_id, .. } = self.input.record.base else {
            return Err(VfsError::CorruptStage);
        };
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let call = range_read(
            &self.input.context,
            grant,
            &self.input.record.key,
            version_id,
            range,
        );
        self.call(CommitStep::Base, call)
    }

    fn base_read(&mut self, result: IoResult) -> CommitTurn {
        let range = self.pending.first().copied().ok_or(VfsError::Conflict)?;
        match collect_call(result, range.length)? {
            Some(call) => self.call(CommitStep::Collect, call),
            None => Err(VfsError::StaleHandle),
        }
    }

    fn base_collected(&mut self, result: IoResult) -> CommitTurn {
        let data = collected(result)?;
        let range = self.pending.remove(0);
        if data.len() as u64 != range.length {
            return Err(VfsError::StaleHandle);
        }
        let record = &self.input.record;
        let fill = VfsEffect::FillCheckpoint {
            stage_id: record.stage_id,
            generation: record.generation,
            offset: range.offset,
            data,
        };
        self.call(CommitStep::Fill, vfs_call(fill))
    }

    fn sealed(&mut self, result: IoResult) -> CommitTurn {
        let (filename, size) = match vfs_event(result)? {
            VfsEvent::CheckpointWritten { filename, size } => (filename, size),
            other => return Err(unexpected(&other)),
        };
        self.input.record.checkpoint = filename;
        self.input.record.logical_size = size;
        let (record, previous) = (self.input.record.clone(), self.input.previous.clone());
        let write = StageWriteOperation::new(self.scope()?, record, previous);
        let seed = self.input.record.stage_id.to_bytes();
        self.row_uncertain = true;
        self.call(CommitStep::Row, IoCall::retry(write, &seed))
    }

    /// A refused row write ends the commit; an unknown outcome is read back after a sync.
    fn row_done(&mut self, result: IoResult) -> CommitTurn {
        let outcome = result.child::<(), VfsError>().map_err(VfsError::from);
        match outcome.and_then(|outcome| outcome) {
            Ok(()) => {
                (self.written, self.row_uncertain) = (true, false);
                self.call(CommitStep::Synced, IoCall::Sync)
            }
            // A refused write committed nothing.
            Err(VfsError::Conflict) => {
                self.row_uncertain = false;
                Err(VfsError::Conflict)
            }
            Err(error) => {
                self.failure = Some(error);
                self.call(CommitStep::Settle, IoCall::Sync)
            }
        }
    }

    /// The live row names this generation only if the uncertain write committed; a retained
    /// row naming it means the write committed and the stage moved on, so its file stays.
    /// Rows match by stage and generation, since a writer handoff rewrites the owner.
    fn row_checked(&mut self, result: IoResult) -> CommitTurn {
        let [live, retained] = aruna_core::rows::values::<2>(result)?;
        let live = record_of::<NfsStageRecord>(live.as_ref())?;
        let retained = record_of::<NfsStageRecord>(retained.as_ref())?;
        // The synced rows are read back, so the outcome is known either way.
        self.row_uncertain = false;
        let record = &self.input.record;
        let referenced = live.as_ref().is_some_and(|row| {
            row.stage_id == record.stage_id && row.generation == record.generation
        });
        if referenced {
            self.written = true;
            return self.promote();
        }
        let moved = (retained.as_ref()).is_some_and(|row| {
            (row.stage_id, row.generation) == (record.stage_id, record.generation)
        });
        if !moved {
            return Err(self.failure.take().unwrap_or(VfsError::Conflict));
        }
        self.written = true;
        let effect = VfsEffect::ReleaseDraft {
            scope: self.scope()?,
            instance_id: self.input.instance_id,
            stage_id: record.stage_id,
            generation: record.generation,
        };
        self.call(CommitStep::Released, vfs_call(effect))
    }

    fn promote(&mut self) -> CommitTurn {
        let record = &self.input.record;
        let effect = VfsEffect::PromoteCheckpoint {
            scope: self.scope()?,
            instance_id: self.input.instance_id,
            stage_id: record.stage_id,
            generation: record.generation,
            old_generation: self
                .input
                .previous
                .as_ref()
                .map(|previous| previous.generation),
        };
        self.call(CommitStep::Promoted, vfs_call(effect))
    }
}

/// Points the `06` row at a new generation only while it still names the previous one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StageWriteOperation {
    pub scope: BucketScope,
    pub record: NfsStageRecord,
    pub previous: Option<NfsStageRecord>,
    written: bool,
}

impl Operation for StageWriteOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        let space = NFS_STATE_KEYSPACE;
        Ok(Next::Call(IoCall::Read(vec![(
            space,
            state_key(&self.key())?,
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        if self.written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let [row] = aruna_core::rows::values::<1>(result)?;
        let current = record_of::<NfsStageRecord>(row.as_ref())?;
        if current != self.previous {
            return Err(VfsError::Conflict);
        }
        self.written = true;
        let row = state_row(&self.key(), &self.record)?;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl StageWriteOperation {
    pub(crate) fn new(
        scope: BucketScope,
        record: NfsStageRecord,
        previous: Option<NfsStageRecord>,
    ) -> Self {
        Self {
            scope,
            record,
            previous,
            written: false,
        }
    }

    fn key(&self) -> VfsKey {
        stage_key(&self.scope, &self.record)
    }
}
