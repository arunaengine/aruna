//! Byte-range locks across SMB and NFS and delete-pending disposition changes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::{HandleUse, Held, detached_allows};
use super::super::path::marker_key;
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{
    STATE_PAGE, VfsError, head_of, live_life, unexpected,
    vfs_call, vfs_event,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, HandleKind, StageOwner,
};
use aruna_core::types::Key;
use aruna_core::vfs_effects::{ByteLock, InstanceSummary, ShareMode, VfsEffect, VfsEvent, VfsFailure};
use ulid::Ulid;

/// A byte-range lock request of one open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockRequest {
    Lock { locks: Vec<ByteLock>, atomic: bool },
    Unlock { locks: Vec<ByteLock> },
    Test { lock: ByteLock },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockOutcome {
    Done,
    Free,
    Conflict(ByteLock),
}

#[derive(Clone, Debug, PartialEq)]
pub struct LockInput {
    pub context: VfsAccessContext,
    pub key: String,
    pub instance_id: u64,
    /// The durable handle of a detached instance; its holder must still have an open.
    pub detached: Option<u64>,
    pub request: LockRequest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockStep {
    Authorize,
    Detached,
    Lock,
}

/// Byte-range locks across both protocols, after live admission of the path; a detached
/// instance serves only the holders of its existing opens.
#[derive(Debug, PartialEq)]
pub struct VfsLockOperation {
    input: LockInput,
    step: LockStep,
    scope: Option<BucketScope>,
}

impl VfsLockOperation {
    pub fn new(input: LockInput) -> Self {
        Self {
            input,
            step: LockStep::Authorize,
            scope: None,
        }
    }

    fn lock_call(&mut self) -> Result<Next<LockOutcome>, VfsError> {
        let scope = self.scope.clone().ok_or(VfsError::Denied)?;
        let instance_id = self.input.instance_id;
        let effect = match self.input.request.clone() {
            LockRequest::Lock { locks, atomic } => VfsEffect::LockRanges {
                scope,
                instance_id,
                locks,
                atomic,
            },
            LockRequest::Unlock { locks } => VfsEffect::UnlockRanges {
                scope,
                instance_id,
                locks,
            },
            LockRequest::Test { lock } => VfsEffect::TestLock {
                scope,
                instance_id,
                lock,
            },
        };
        self.step = LockStep::Lock;
        Ok(Next::Call(vfs_call(effect)))
    }
}

impl Operation for VfsLockOperation {
    type Output = LockOutcome;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<LockOutcome>, VfsError> {
        // Releasing a held lock must succeed even after the credential or mount is revoked.
        if matches!(self.input.request, LockRequest::Unlock { .. }) {
            let (bucket, incarnation) =
                (self.input.context.bucket_scope()).ok_or(VfsError::Denied)?;
            self.scope = Some(BucketScope::new(bucket.to_string(), incarnation));
            return self.lock_call();
        }
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let request = VfsRequest::new(VfsAccess::Head, bucket, Some(&self.input.key));
        Ok(Next::Call(authorize_call(&self.input.context, request)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LockOutcome>, VfsError> {
        match self.step {
            LockStep::Authorize => {
                let grant = grant_of(result)?;
                let bucket = (self.input.context.bucket_scope())
                    .ok_or(VfsError::Denied)?
                    .0;
                let scope = BucketScope::new(bucket, grant.incarnation);
                self.scope = Some(scope.clone());
                let Some(handle_id) = self.input.detached else {
                    return self.lock_call();
                };
                self.step = LockStep::Detached;
                let lookup = VfsEffect::LookupHandle { scope, handle_id };
                Ok(Next::Call(vfs_call(lookup)))
            }
            LockStep::Detached => match vfs_event(result)? {
                VfsEvent::Instance(Some(summary))
                    if summary.instance_id == self.input.instance_id
                        && detached_allows(&summary, HandleUse::ExistingOpen) =>
                {
                    self.lock_call()
                }
                VfsEvent::Instance(_) => Err(VfsError::StaleHandle),
                other => Err(unexpected(&other)),
            },
            LockStep::Lock => match vfs_event(result)? {
                VfsEvent::Done => Ok(Next::Done(LockOutcome::Done)),
                VfsEvent::LockFree => Ok(Next::Done(LockOutcome::Free)),
                VfsEvent::LockConflict { holder } => Ok(Next::Done(LockOutcome::Conflict(holder))),
                other => Err(unexpected(&other)),
            },
        }
    }
}

/// Inputs for setting or clearing SMB delete-pending disposition on an open link.
#[derive(Clone, Debug, PartialEq)]
pub struct DispositionInput {
    pub context: VfsAccessContext,
    pub key: String,
    pub kind: HandleKind,
    pub instance_id: u64,
    pub open_id: Ulid,
    pub pending: bool,
    pub owner: Option<StageOwner>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DispositionStep {
    Authorize,
    Permit,
    Staged,
    Probe,
    Apply,
}

/// Sets or clears delete-pending disposition after live delete authorization and, for directory
/// dispositions, an emptiness check over both staged names and raw heads.
#[derive(Debug, PartialEq)]
pub struct VfsDispositionOperation {
    input: DispositionInput,
    step: DispositionStep,
    grant: Option<VfsGrant>,
    held: Held,
    probe_after: Option<Key>,
}

impl VfsDispositionOperation {
    pub fn new(input: DispositionInput) -> Self {
        Self {
            input,
            step: DispositionStep::Authorize,
            grant: None,
            held: Held::default(),
            probe_after: None,
        }
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        Ok(BucketScope::new(bucket, grant.incarnation))
    }

    fn apply_call(&mut self) -> Result<Next<()>, VfsError> {
        let scope = self.scope()?;
        self.step = DispositionStep::Apply;
        Ok(Next::Call(vfs_call(VfsEffect::SetDisposition {
            scope,
            instance_id: self.input.instance_id,
            open_id: self.input.open_id,
            pending: self.input.pending,
            owner: self.input.owner.clone(),
        })))
    }

    fn probe_call(&mut self) -> Result<Next<()>, VfsError> {
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let below = marker_key(&self.input.key);
        let prefix = BlobHeadKey::object_prefix(bucket, &below)
            .map_err(|error| VfsError::Storage(error.to_string()))?;
        self.step = DispositionStep::Probe;
        Ok(Next::Call(IoCall::Page {
            space: BLOB_HEAD_KEYSPACE.to_string(),
            prefix: prefix.into(),
            after: self.probe_after.clone(),
            limit: STATE_PAGE,
        }))
    }
}

impl Operation for VfsDispositionOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let request = VfsRequest::new(VfsAccess::Delete, bucket, Some(&self.input.key));
        Ok(Next::Call(authorize_call(&self.input.context, request)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        match self.step {
            DispositionStep::Authorize => {
                self.grant = Some(grant_of(result)?);
                let scope = self.scope()?;
                self.step = DispositionStep::Permit;
                Ok(Next::Call(vfs_call(VfsEffect::AcquirePermit { scope })))
            }
            DispositionStep::Permit => {
                self.held.permit_taken(result)?;
                if !self.input.pending || self.input.kind != HandleKind::Directory {
                    return self.apply_call();
                }
                let scope = self.scope()?;
                let prefix = marker_key(&self.input.key);
                self.step = DispositionStep::Staged;
                // The directory's own key and one child below it are enough to decide.
                Ok(Next::Call(vfs_call(VfsEffect::ListStaged {
                    scope,
                    prefix,
                    after: None,
                    limit: Some(2),
                })))
            }
            DispositionStep::Staged => {
                let entries = match vfs_event(result)? {
                    VfsEvent::StagedList { entries, .. } => entries,
                    other => return Err(unexpected(&other)),
                };
                let below = marker_key(&self.input.key);
                if entries
                    .iter()
                    .any(|entry| entry.key != below && entry.key.starts_with(&below))
                {
                    return Err(VfsError::NotEmpty);
                }
                self.probe_call()
            }
            DispositionStep::Probe => {
                let (rows, next) = result.page()?;
                let full = rows.len() >= STATE_PAGE;
                let mut last = None;
                let below = marker_key(&self.input.key);
                let bucket = (self.input.context.bucket_scope())
                    .ok_or(VfsError::Denied)?
                    .0;
                let marker_bytes = BlobHeadKey::new(bucket, &below)
                    .to_bytes()
                    .map_err(|error| VfsError::Storage(error.to_string()))?;
                for (key, value) in rows {
                    last = Some(key.clone());
                    if key.as_ref() == marker_bytes.as_slice() {
                        continue;
                    }
                    let head = head_of(Some(&value))?;
                    if live_life(head.as_ref()).is_some() {
                        return Err(VfsError::NotEmpty);
                    }
                }
                if next.is_some() && full {
                    self.probe_after = last;
                    return self.probe_call();
                }
                self.apply_call()
            }
            DispositionStep::Apply => match vfs_event(result)? {
                VfsEvent::Instance(Some(_)) => Ok(Next::Then {
                    output: (),
                    calls: self.held.release(),
                }),
                other => Err(unexpected(&other)),
            },
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.held.release()
    }
}

