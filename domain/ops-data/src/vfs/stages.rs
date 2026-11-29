//! Bucket-admin recovery of retained NFS stages: listing, reading, deletion and publication
//! directly from the sealed checkpoint file.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::vfs::{BucketScope, NfsStageRecord, RETAINED_STAGE, VfsKey};
use aruna_core::types::Value;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent};
use ulid::Ulid;

use super::hosts::AdminPage;
use super::policy::{VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of};
use super::publish::refusal;
use super::{
    STATE_PAGE, VfsError, record_of, stage_key, state_delete, state_key, state_page, state_read,
    unexpected, vfs_call, vfs_event,
};
use crate::replication::live_queue::{CompletePutInput, CompletePutOperation};
use crate::s3::bucket::key::rows::{authority_keys, parse_authority};
use crate::s3::object::put::abe::keyed;
use crate::s3::object::put::prepare::{
    PreparePutError, PreparePutInput, PreparePutOperation, PreparedPut,
};
use crate::s3::object::put::{PutObjectError, PutObjectOperation, PutObjectResult, RowFence};

/// A bucket admin's request on the retained stages of the current bucket incarnation.
#[derive(Clone, Debug, PartialEq)]
pub struct StageAdmin {
    /// The admin's live credential on the bucket, with the bucket export as its target.
    pub context: VfsAccessContext,
    pub bucket: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdminStep {
    Authorize,
    Authority,
    Work,
    Done,
}

/// Admits a bucket admin with permitted copy access on the bucket, then reads its authority.
#[derive(Debug, PartialEq)]
struct AdminGate {
    step: AdminStep,
    grant: Option<VfsGrant>,
}

impl AdminGate {
    fn new() -> Self {
        Self {
            step: AdminStep::Authorize,
            grant: None,
        }
    }

    fn first(admin: &StageAdmin) -> IoCall {
        let request = VfsRequest::new(VfsAccess::Copy, &admin.bucket, None);
        authorize_call(&admin.context, request)
    }

    /// The grant, then the bucket and authority rows that name its admins.
    fn authorized(&mut self, admin: &StageAdmin, result: IoResult) -> Result<IoCall, VfsError> {
        let grant = grant_of(result)?;
        let reads = authority_keys(&admin.bucket, admin.context.realm_id, grant.bucket.group_id);
        self.grant = Some(grant);
        self.step = AdminStep::Authority;
        Ok(IoCall::Read(reads))
    }

    fn admitted(&mut self, admin: &StageAdmin, result: IoResult) -> Result<BucketScope, VfsError> {
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let values = result.values()?;
        let state = parse_authority(
            keyed(&values),
            admin.context.realm_id,
            grant.bucket.group_id,
        )
        .map_err(|_| VfsError::Denied)?;
        if !state.admins.contains(&grant.owner) {
            return Err(VfsError::Denied);
        }
        self.step = AdminStep::Work;
        Ok(BucketScope::new(&admin.bucket, grant.incarnation))
    }
}

/// Lists the retained stages of the current bucket incarnation, a page at a time.
#[derive(Debug, PartialEq)]
pub struct ListStagesOperation {
    admin: StageAdmin,
    gate: AdminGate,
    after: Option<Ulid>,
    limit: usize,
}

impl ListStagesOperation {
    pub fn new(admin: StageAdmin, after: Option<Ulid>, limit: usize) -> Self {
        Self {
            admin,
            gate: AdminGate::new(),
            after,
            limit: limit.clamp(1, STATE_PAGE),
        }
    }
}

impl Operation for ListStagesOperation {
    type Output = AdminPage<NfsStageRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Self::Output>, VfsError> {
        Ok(Next::Call(AdminGate::first(&self.admin)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, VfsError> {
        match self.gate.step {
            AdminStep::Authorize => Ok(Next::Call(self.gate.authorized(&self.admin, result)?)),
            AdminStep::Authority => {
                let scope = self.gate.admitted(&self.admin, result)?;
                let prefix = VfsKey::stage_prefix(&scope, RETAINED_STAGE)?;
                let after = self
                    .after
                    .map(|id| VfsKey::RetainedStage(scope.clone(), id));
                let after = after.map(|key| state_key(&key)).transpose()?;
                Ok(Next::Call(state_page(prefix, after, self.limit)))
            }
            AdminStep::Work | AdminStep::Done => {
                let (rows, next) = result.page()?;
                let items = rows
                    .iter()
                    .map(|(_, value)| record_of::<NfsStageRecord>(Some(value)))
                    .collect::<Result<Vec<_>, _>>()?;
                let items: Vec<NfsStageRecord> = items.into_iter().flatten().collect();
                let next = next.and(items.last().map(|stage| stage.stage_id));
                Ok(Next::Done(AdminPage { items, next }))
            }
        }
    }
}

/// Deletes one retained stage the admin saw at `generation`, then its checkpoint file.
#[derive(Debug, PartialEq)]
pub struct DeleteStageOperation {
    admin: StageAdmin,
    gate: AdminGate,
    stage_id: Ulid,
    generation: u64,
    scope: Option<BucketScope>,
    deleted: bool,
}

impl DeleteStageOperation {
    pub fn new(admin: StageAdmin, stage_id: Ulid, generation: u64) -> Self {
        Self {
            admin,
            gate: AdminGate::new(),
            stage_id,
            generation,
            scope: None,
            deleted: false,
        }
    }
}

impl Operation for DeleteStageOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        Ok(Next::Call(AdminGate::first(&self.admin)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        match self.gate.step {
            AdminStep::Authorize => Ok(Next::Call(self.gate.authorized(&self.admin, result)?)),
            AdminStep::Authority => {
                let scope = self.gate.admitted(&self.admin, result)?;
                let key = VfsKey::RetainedStage(scope.clone(), self.stage_id);
                self.scope = Some(scope);
                Ok(Next::Call(state_read(&[key])?))
            }
            AdminStep::Work => {
                let [row] = aruna_core::rows::values::<1>(result)?;
                let stage = record_of::<NfsStageRecord>(row.as_ref())?.ok_or(VfsError::NotFound)?;
                // The explicit conflict fence: the generation the admin saw.
                if stage.generation != self.generation {
                    return Err(VfsError::Conflict);
                }
                let scope = self.scope.clone().ok_or(VfsError::Denied)?;
                self.gate.step = AdminStep::Done;
                let delete = state_delete(&stage_key(&scope, &stage))?;
                self.deleted = true;
                Ok(Next::Call(IoCall::Delete(vec![delete])))
            }
            AdminStep::Done => {
                result.done()?;
                let (stage_id, generation) = (self.stage_id, self.generation);
                let remove = vfs_call(VfsEffect::RemoveCheckpoint {
                    stage_id,
                    generation,
                });
                Ok(Next::Then {
                    output: (),
                    calls: vec![remove],
                })
            }
        }
    }

    /// The authorization reads run on their own; the stage read and delete share one
    /// transaction that opens at the stage read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Publishes one retained stage at its name or at a separate recovery destination.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishStageInput {
    pub admin: StageAdmin,
    pub stage_id: Ulid,
    /// The generation the admin saw; another one refuses the publication.
    pub generation: u64,
    /// The head the admin saw at the destination: the explicit conflict fence.
    pub expected_head: Option<Ulid>,
    /// The object life the admin saw at the destination, when fencing against a newer life.
    pub expected_life: Option<Ulid>,
    /// A recovery key used instead of the stage's own name, so no newer life is overwritten.
    pub destination: Option<String>,
    /// Node-local routing rules and backend catalog for the prepared object write.
    pub routing: NodeRouting,
}

/// The version id and destination key of a published retained stage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedStage {
    pub version_id: Ulid,
    pub key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StagePublishStep {
    Gate,
    Stage,
    Target,
    Prepare,
    Open,
    Put,
    Done,
}

/// Publishes a retained stage as an admin: admits the target write, prepares quota and routing,
/// streams the sealed checkpoint directly from the file server adapter, writes the object and
/// deletes the retained row in one transaction, then queues live replication and drops the file.
#[derive(Debug, PartialEq)]
pub struct PublishStageOperation {
    input: PublishStageInput,
    gate: AdminGate,
    step: StagePublishStep,
    scope: Option<BucketScope>,
    stage: Option<(NfsStageRecord, Value)>,
    target_grant: Option<VfsGrant>,
    prepared: Option<PreparedPut>,
}

impl PublishStageOperation {
    pub fn new(input: PublishStageInput) -> Self {
        Self {
            input,
            gate: AdminGate::new(),
            step: StagePublishStep::Gate,
            scope: None,
            stage: None,
            target_grant: None,
            prepared: None,
        }
    }

    fn destination(&self, stage: &NfsStageRecord) -> String {
        self.input
            .destination
            .clone()
            .unwrap_or_else(|| stage.key.clone())
    }

    fn stage_read(&mut self, result: IoResult) -> Result<Next<PublishedStage>, VfsError> {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let value = row.ok_or(VfsError::NotFound)?;
        let stage = record_of::<NfsStageRecord>(Some(&value))?.ok_or(VfsError::NotFound)?;
        if stage.generation != self.input.generation {
            return Err(VfsError::Conflict);
        }
        let destination = self.destination(&stage);
        let mut request =
            VfsRequest::new(VfsAccess::Put, &self.input.admin.bucket, Some(&destination));
        request.length = Some(stage.logical_size);
        self.stage = Some((stage, value));
        self.step = StagePublishStep::Target;
        Ok(Next::Call(authorize_call(
            &self.input.admin.context,
            request,
        )))
    }

    fn target_admitted(&mut self, result: IoResult) -> Result<Next<PublishedStage>, VfsError> {
        let grant = grant_of(result)?;
        let (stage, _) = self.stage.as_ref().ok_or(VfsError::Conflict)?;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id: self.input.admin.context.realm_id,
            node_id: self.input.admin.context.node_id,
            user_id: grant.owner,
            bucket: self.input.admin.bucket.clone(),
            key: self.destination(stage),
            content_length: stage.logical_size,
            exists: self.input.expected_head.is_some(),
            preassigned_version_id: Some(stage.stage_id),
            routing: self.input.routing.clone(),
        })
        .with_bucket(grant.bucket.clone());
        self.target_grant = Some(grant);
        self.step = StagePublishStep::Prepare;
        Ok(Next::Call(IoCall::child(prepare)))
    }

    fn prepared(&mut self, result: IoResult) -> Result<Next<PublishedStage>, VfsError> {
        let prepared = match result.child::<PreparedPut, PreparePutError>()? {
            Ok(prepared) => prepared,
            Err(PreparePutError::BucketNotFound) => return Err(VfsError::NotFound),
            Err(PreparePutError::Unavailable(reason)) => return Err(VfsError::Unavailable(reason)),
        };
        let (stage, _) = self.stage.as_ref().ok_or(VfsError::Conflict)?;
        self.prepared = Some(prepared);
        self.step = StagePublishStep::Open;
        let open = VfsEffect::OpenCheckpoint {
            stage_id: stage.stage_id,
            generation: stage.generation,
            expected_size: stage.logical_size,
        };
        Ok(Next::Call(vfs_call(open)))
    }

    fn opened(&mut self, result: IoResult) -> Result<Next<PublishedStage>, VfsError> {
        let body = match vfs_event(result)? {
            VfsEvent::CheckpointStream(stream) => stream,
            other => return Err(unexpected(&other)),
        };
        let grant = self.target_grant.as_ref().ok_or(VfsError::Conflict)?;
        let (stage, value) = self.stage.clone().ok_or(VfsError::Conflict)?;
        let scope = self.scope.clone().ok_or(VfsError::Denied)?;
        let config = self
            .prepared
            .take()
            .ok_or(VfsError::Conflict)?
            .into_config(Some(body));
        let key = stage_key(&scope, &stage);
        let guard = (
            NFS_STATE_KEYSPACE.to_string(),
            state_key(&key)?,
            Some(value),
        );
        let fence = RowFence::new(vec![guard], Vec::new()).with_deletes(vec![state_delete(&key)?]);
        let mut put = PutObjectOperation::new(config)
            .with_bucket_guard(grant.bucket.clone())
            .with_preserve_envelope(true)
            .with_expected_head(self.input.expected_head)
            .with_row_fence(fence);
        if let Some(expected_life) = self.input.expected_life {
            put = put.with_expected_life(Some(expected_life));
        }
        self.step = StagePublishStep::Put;
        Ok(Next::Call(IoCall::child(put)))
    }
}

impl Operation for PublishStageOperation {
    type Output = PublishedStage;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<PublishedStage>, VfsError> {
        Ok(Next::Call(AdminGate::first(&self.input.admin)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PublishedStage>, VfsError> {
        match (self.step, self.gate.step) {
            (StagePublishStep::Gate, AdminStep::Authorize) => {
                Ok(Next::Call(self.gate.authorized(&self.input.admin, result)?))
            }
            (StagePublishStep::Gate, _) => {
                let scope = self.gate.admitted(&self.input.admin, result)?;
                let key = VfsKey::RetainedStage(scope.clone(), self.input.stage_id);
                self.scope = Some(scope);
                self.step = StagePublishStep::Stage;
                Ok(Next::Call(state_read(&[key])?))
            }
            (StagePublishStep::Stage, _) => self.stage_read(result),
            (StagePublishStep::Target, _) => self.target_admitted(result),
            (StagePublishStep::Prepare, _) => self.prepared(result),
            (StagePublishStep::Open, _) => self.opened(result),
            (StagePublishStep::Put, _) => {
                match result.child::<PutObjectResult, PutObjectError>()? {
                    Ok(written) => {
                        self.step = StagePublishStep::Done;
                        let (stage, _) = self.stage.as_ref().ok_or(VfsError::Conflict)?;
                        let grant = self.target_grant.as_ref().ok_or(VfsError::Conflict)?;
                        let key = self.destination(stage);
                        let remove = vfs_call(VfsEffect::RemoveCheckpoint {
                            stage_id: stage.stage_id,
                            generation: stage.generation,
                        });
                        let complete = CompletePutOperation::new(CompletePutInput {
                            realm_id: self.input.admin.context.realm_id,
                            node_id: self.input.admin.context.node_id,
                            auth: grant.context.clone(),
                            group_id: grant.bucket.group_id,
                            bucket: self.input.admin.bucket.clone(),
                            key: key.clone(),
                            version_id: written.version_id,
                            size_bytes: stage.logical_size,
                        });
                        Ok(Next::Then {
                            output: PublishedStage {
                                version_id: written.version_id,
                                key,
                            },
                            calls: vec![IoCall::Sync, remove, IoCall::child(complete)],
                        })
                    }
                    Err(error) => {
                        Err(refusal(&error).unwrap_or(VfsError::Unavailable(error.to_string())))
                    }
                }
            }
            (StagePublishStep::Done, _) => Err(VfsError::Conflict),
        }
    }
}

/// One bounded slice of a sealed checkpoint file returned by [`ReadCheckpointOperation`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointChunk {
    pub data: Vec<u8>,
    pub eof: bool,
}

/// Reads one bounded byte slice from a sealed live or retained checkpoint file through the file
/// server adapter so frontends can stream bodies without issuing raw VFS effects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadCheckpointOperation {
    stage_id: Ulid,
    generation: u64,
    offset: u64,
    length: u32,
}

impl ReadCheckpointOperation {
    pub fn new(stage_id: Ulid, generation: u64, offset: u64, length: u32) -> Self {
        Self {
            stage_id,
            generation,
            offset,
            length,
        }
    }
}

impl Operation for ReadCheckpointOperation {
    type Output = CheckpointChunk;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<CheckpointChunk>, VfsError> {
        Ok(Next::Call(vfs_call(VfsEffect::ReadCheckpoint {
            stage_id: self.stage_id,
            generation: self.generation,
            offset: self.offset,
            length: self.length,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<CheckpointChunk>, VfsError> {
        match vfs_event(result)? {
            VfsEvent::CheckpointData { data, eof } => Ok(Next::Done(CheckpointChunk { data, eof })),
            other => Err(super::unexpected(&other)),
        }
    }
}


/// Reads one retained stage record for the current bucket incarnation as a bucket admin.
#[derive(Debug, PartialEq)]
pub struct GetStageOperation {
    admin: StageAdmin,
    stage_id: Ulid,
    gate: AdminGate,
    reading: bool,
}

impl GetStageOperation {
    pub fn new(admin: StageAdmin, stage_id: Ulid) -> Self {
        Self {
            admin,
            stage_id,
            gate: AdminGate::new(),
            reading: false,
        }
    }
}

impl Operation for GetStageOperation {
    type Output = NfsStageRecord;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<NfsStageRecord>, VfsError> {
        Ok(Next::Call(AdminGate::first(&self.admin)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<NfsStageRecord>, VfsError> {
        if self.reading {
            let [row] = aruna_core::rows::values::<1>(result)?;
            let stage = record_of::<NfsStageRecord>(row.as_ref())?.ok_or(VfsError::NotFound)?;
            return Ok(Next::Done(stage));
        }
        match self.gate.step {
            AdminStep::Authorize => Ok(Next::Call(self.gate.authorized(&self.admin, result)?)),
            AdminStep::Authority => {
                let scope = self.gate.admitted(&self.admin, result)?;
                let key = VfsKey::RetainedStage(scope, self.stage_id);
                self.reading = true;
                Ok(Next::Call(state_read(&[key])?))
            }
            AdminStep::Work | AdminStep::Done => Err(VfsError::Conflict),
        }
    }
}

/// Reads one live NFS stage row for `(scope, handle_id)` without raw storage effects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveStageOperation {
    scope: BucketScope,
    handle_id: u64,
}

impl LiveStageOperation {
    pub fn new(scope: BucketScope, handle_id: u64) -> Self {
        Self { scope, handle_id }
    }
}

impl Operation for LiveStageOperation {
    type Output = Option<NfsStageRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<NfsStageRecord>>, VfsError> {
        let key = VfsKey::LiveStage(self.scope.clone(), self.handle_id);
        Ok(Next::Call(state_read(&[key])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<NfsStageRecord>>, VfsError> {
        let [row] = aruna_core::rows::values::<1>(result)?;
        Ok(Next::Done(record_of::<NfsStageRecord>(row.as_ref())?))
    }
}

#[cfg(test)]
#[path = "stages_tests.rs"]
mod tests;
