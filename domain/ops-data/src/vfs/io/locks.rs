//! Byte-range locks across SMB and NFS and delete-pending disposition changes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::closes::SyncDeleteOperation;
use super::super::handles::{HandleUse, Held, detached_allows};
use super::super::path::marker_key;
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{
    STATE_PAGE, VfsError, head_of, live_life, record_of, state_page, state_read, unexpected,
    vfs_call, vfs_event,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::vfs::{
    BucketScope, CLOSE_TAG, HandleKind, PendingCloseRecord, StageOwner, VfsBootState, VfsKey,
};
use aruna_core::types::Key;
use aruna_core::vfs_effects::{ByteLock, VfsEffect, VfsEvent};
use std::collections::VecDeque;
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
    ReadBoot,
    ScanCloses,
    ClearClose,
    SyncClear,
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
    boot_generation: u64,
    delete_pending: bool,
    disposition_owner: Option<StageOwner>,
    clear_after: Option<Key>,
    clear_more: bool,
    clear_opens: VecDeque<Ulid>,
}

impl VfsDispositionOperation {
    pub fn new(input: DispositionInput) -> Self {
        Self {
            input,
            step: DispositionStep::Authorize,
            grant: None,
            held: Held::default(),
            probe_after: None,
            boot_generation: 0,
            delete_pending: false,
            disposition_owner: None,
            clear_after: None,
            clear_more: false,
            clear_opens: VecDeque::new(),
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

    fn scan_closes(&mut self) -> Result<Next<()>, VfsError> {
        let scope = self.scope()?;
        let prefix = VfsKey::scope_prefix(CLOSE_TAG, &scope)?;
        self.step = DispositionStep::ScanCloses;
        Ok(Next::Call(state_page(
            prefix,
            self.clear_after.clone(),
            STATE_PAGE,
        )))
    }

    fn next_clear(&mut self) -> Result<Next<()>, VfsError> {
        if let Some(open_id) = self.clear_opens.pop_front() {
            let scope = self.scope()?;
            self.step = DispositionStep::ClearClose;
            let sync = SyncDeleteOperation::new(
                scope,
                open_id,
                self.boot_generation,
                self.delete_pending,
                self.disposition_owner.clone(),
            );
            let seed = open_id.to_bytes();
            return Ok(Next::Call(IoCall::retry(sync, &seed)));
        }
        if self.clear_more {
            return self.scan_closes();
        }
        // Always sync before returning so an idempotent retry after a failed sync is durable.
        self.step = DispositionStep::SyncClear;
        Ok(Next::Call(IoCall::Sync))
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
            space: BLOB_HEAD_KEYSPACE,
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
        let key = match self.input.kind {
            HandleKind::File => self.input.key.clone(),
            HandleKind::Directory => marker_key(&self.input.key),
        };
        let request = VfsRequest::new(VfsAccess::Delete, bucket, Some(&key));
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
                VfsEvent::Instance(Some(summary)) => {
                    if !self.input.pending {
                        self.delete_pending = summary.delete_pending;
                        self.disposition_owner = summary
                            .delete_pending
                            .then_some(summary.disposition_owner)
                            .flatten();
                        self.step = DispositionStep::ReadBoot;
                        return Ok(Next::Call(state_read(&[VfsKey::Boot])?));
                    }
                    Ok(Next::Then {
                        output: (),
                        calls: self.held.release(),
                    })
                }
                other => Err(unexpected(&other)),
            },
            DispositionStep::ReadBoot => {
                let [boot] = aruna_core::rows::values::<1>(result)?;
                self.boot_generation =
                    record_of::<VfsBootState>(boot.as_ref())?.map_or(0, |b| b.boot_generation);
                self.scan_closes()
            }
            DispositionStep::ScanCloses => {
                let (rows, next) = result.page()?;
                self.clear_more = next.is_some();
                self.clear_after = next;
                for (_, value) in rows {
                    if let Ok(Some(record)) = record_of::<PendingCloseRecord>(Some(&value))
                        && record.instance_id == self.input.instance_id
                        && record.boot_generation == self.boot_generation
                        // A running retry may save the state it read, unless its attempt did already.
                        && ((record.lease_until_ms != 0 && record.prior_publish.is_none())
                            || record.delete_pending != self.delete_pending
                            || record.disposition_owner != self.disposition_owner)
                    {
                        self.clear_opens.push_back(record.open_id);
                    }
                }
                self.next_clear()
            }
            DispositionStep::ClearClose => {
                let _ = result.child::<bool, VfsError>()??;
                self.next_clear()
            }
            DispositionStep::SyncClear => {
                result.done()?;
                Ok(Next::Then {
                    output: (),
                    calls: self.held.release(),
                })
            }
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.held.release()
    }
}
