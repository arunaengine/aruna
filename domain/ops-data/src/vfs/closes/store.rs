//! Durable storage CAS operations and receipt settlement for pending SMB closes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::vfs::{
    BucketScope, PendingCloseRecord, PublishAttempt, StageOwner, VfsKey,
};
use ulid::Ulid;

use super::{CLOSE_LEASE_MS, completion_input};
use crate::replication::live_queue::CompletePutOperation;
use crate::vfs::recovery::{ReceiptInput, ReceiptOutcome, VfsReceiptOperation};
use crate::vfs::{VfsError, record_of, state_delete, state_read, state_row};

/// Settles one uncertain publication attempt left by an earlier SMB close retry, running best
/// effort post-PUT completion when the receipt proves the version committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettlePublishOperation {
    serving: (NodeId, RealmId),
    record: PendingCloseRecord,
    prior: PublishAttempt,
    bind_instance: bool,
}

impl SettlePublishOperation {
    pub fn new(
        serving: (NodeId, RealmId),
        record: PendingCloseRecord,
        prior: PublishAttempt,
    ) -> Self {
        Self {
            serving,
            record,
            prior,
            bind_instance: true,
        }
    }

    /// Settles a prior receipt without referencing a process-local `instance_id` after restart.
    pub fn detached(
        serving: (NodeId, RealmId),
        record: PendingCloseRecord,
        prior: PublishAttempt,
    ) -> Self {
        Self {
            serving,
            record,
            prior,
            bind_instance: false,
        }
    }
}

impl Operation for SettlePublishOperation {
    type Output = Option<Ulid>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<Ulid>>, VfsError> {
        let instance_id = self.bind_instance.then_some(self.record.instance_id);
        let receipt = ReceiptInput {
            scope: self.record.scope.clone(),
            attempt_id: self.prior.attempt_id,
            instance_id,
            updates: Vec::new(),
            logical_size: Some(self.prior.logical_size),
            expected_edit: self.prior.expected_edit,
        };
        Ok(Next::Call(IoCall::child(VfsReceiptOperation::new(receipt))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<Ulid>>, VfsError> {
        match result.child::<ReceiptOutcome, VfsError>()?? {
            ReceiptOutcome::Applied {
                version_id: Some(version_id),
                ..
            } => {
                let complete = CompletePutOperation::new(completion_input(
                    self.serving,
                    &self.record,
                    &self.prior,
                    version_id,
                ));
                Ok(Next::Then {
                    output: Some(version_id),
                    calls: vec![IoCall::child(complete)],
                })
            }
            ReceiptOutcome::Applied {
                version_id: None, ..
            }
            | ReceiptOutcome::RolledBack => Ok(Next::Done(None)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CloseTxStep {
    Read,
    Write,
}

/// Inserts a new pending close row inside a write transaction only if absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct InsertCloseOperation {
    record: PendingCloseRecord,
    step: CloseTxStep,
}

impl InsertCloseOperation {
    pub(super) fn new(record: PendingCloseRecord) -> Self {
        Self {
            record,
            step: CloseTxStep::Read,
        }
    }

    fn row_key(&self) -> VfsKey {
        VfsKey::PendingClose(self.record.scope.clone(), self.record.open_id)
    }
}

impl Operation for InsertCloseOperation {
    type Output = bool;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<bool>, VfsError> {
        Ok(Next::Call(state_read(&[self.row_key()])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, VfsError> {
        match self.step {
            CloseTxStep::Read => {
                let [existing] = aruna_core::rows::values::<1>(result)?;
                if existing.is_some() {
                    return Ok(Next::Done(false));
                }
                self.step = CloseTxStep::Write;
                let row = state_row(&self.row_key(), &self.record)?;
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            CloseTxStep::Write => {
                result.done()?;
                Ok(Next::Done(true))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Acquires a single-flight lease on one pending close row if its generation matches and no
/// other worker holds an active lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ClaimCloseOperation {
    scope: BucketScope,
    open_id: Ulid,
    expected_generation: u64,
    now_ms: u64,
    step: CloseTxStep,
    claimed: Option<PendingCloseRecord>,
}

impl ClaimCloseOperation {
    pub(super) fn new(
        scope: BucketScope,
        open_id: Ulid,
        expected_generation: u64,
        now_ms: u64,
    ) -> Self {
        Self {
            scope,
            open_id,
            expected_generation,
            now_ms,
            step: CloseTxStep::Read,
            claimed: None,
        }
    }

    fn row_key(&self) -> VfsKey {
        VfsKey::PendingClose(self.scope.clone(), self.open_id)
    }
}

impl Operation for ClaimCloseOperation {
    type Output = Option<PendingCloseRecord>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<PendingCloseRecord>>, VfsError> {
        Ok(Next::Call(state_read(&[self.row_key()])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<PendingCloseRecord>>, VfsError> {
        match self.step {
            CloseTxStep::Read => {
                let [existing] = aruna_core::rows::values::<1>(result)?;
                let Some(mut record) = record_of::<PendingCloseRecord>(existing.as_ref())? else {
                    return Ok(Next::Done(None));
                };
                if record.generation != self.expected_generation
                    || record.lease_until_ms > self.now_ms
                {
                    return Ok(Next::Done(None));
                }
                record.generation = record.generation.saturating_add(1);
                record.lease_until_ms = self.now_ms.saturating_add(CLOSE_LEASE_MS);
                let row = state_row(&self.row_key(), &record)?;
                self.claimed = Some(record);
                self.step = CloseTxStep::Write;
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            CloseTxStep::Write => {
                result.done()?;
                Ok(Next::Done(self.claimed.take()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Updates an existing pending close row only if it still exists at `expected_generation`,
/// returning the bumped generation so a stale worker can never resurrect or overwrite a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SaveCloseOperation {
    record: PendingCloseRecord,
    expected_generation: u64,
    step: CloseTxStep,
}

impl SaveCloseOperation {
    pub(super) fn new(record: PendingCloseRecord, expected_generation: u64) -> Self {
        Self {
            record,
            expected_generation,
            step: CloseTxStep::Read,
        }
    }

    fn row_key(&self) -> VfsKey {
        VfsKey::PendingClose(self.record.scope.clone(), self.record.open_id)
    }
}

impl Operation for SaveCloseOperation {
    type Output = u64;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<u64>, VfsError> {
        Ok(Next::Call(state_read(&[self.row_key()])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<u64>, VfsError> {
        match self.step {
            CloseTxStep::Read => {
                let [existing] = aruna_core::rows::values::<1>(result)?;
                let Some(stored) = record_of::<PendingCloseRecord>(existing.as_ref())? else {
                    return Err(VfsError::Conflict);
                };
                if stored.generation != self.expected_generation {
                    return Err(VfsError::Conflict);
                }
                self.record.generation = self.expected_generation.saturating_add(1);
                let row = state_row(&self.row_key(), &self.record)?;
                self.step = CloseTxStep::Write;
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            CloseTxStep::Write => {
                result.done()?;
                Ok(Next::Done(self.record.generation))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Deletes a pending close row only if it is absent or still matches `expected_generation`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DeleteCloseOperation {
    scope: BucketScope,
    open_id: Ulid,
    expected_generation: u64,
    step: CloseTxStep,
}

impl DeleteCloseOperation {
    pub(super) fn new(scope: BucketScope, open_id: Ulid, expected_generation: u64) -> Self {
        Self {
            scope,
            open_id,
            expected_generation,
            step: CloseTxStep::Read,
        }
    }

    fn row_key(&self) -> VfsKey {
        VfsKey::PendingClose(self.scope.clone(), self.open_id)
    }
}

impl Operation for DeleteCloseOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        Ok(Next::Call(state_read(&[self.row_key()])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        match self.step {
            CloseTxStep::Read => {
                let [existing] = aruna_core::rows::values::<1>(result)?;
                let Some(stored) = record_of::<PendingCloseRecord>(existing.as_ref())? else {
                    return Ok(Next::Done(()));
                };
                if stored.generation != self.expected_generation {
                    return Err(VfsError::Conflict);
                }
                self.step = CloseTxStep::Write;
                Ok(Next::Call(IoCall::Delete(vec![state_delete(
                    &self.row_key(),
                )?])))
            }
            CloseTxStep::Write => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Syncs effective delete disposition and owner on one pending close row from `expected_boot`
/// inside a write transaction, preserving per-open `delete_on_close` and bumping generation. A row
/// whose running retry did not save what it read with a publish attempt always gets a new one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SyncDeleteOperation {
    scope: BucketScope,
    open_id: Ulid,
    expected_boot: u64,
    delete_pending: bool,
    disposition_owner: Option<StageOwner>,
    step: CloseTxStep,
    updated: bool,
}

impl SyncDeleteOperation {
    pub(crate) fn new(
        scope: BucketScope,
        open_id: Ulid,
        expected_boot: u64,
        delete_pending: bool,
        disposition_owner: Option<StageOwner>,
    ) -> Self {
        Self {
            scope,
            open_id,
            expected_boot,
            delete_pending,
            disposition_owner,
            step: CloseTxStep::Read,
            updated: false,
        }
    }

    fn row_key(&self) -> VfsKey {
        VfsKey::PendingClose(self.scope.clone(), self.open_id)
    }
}

impl Operation for SyncDeleteOperation {
    type Output = bool;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<bool>, VfsError> {
        Ok(Next::Call(state_read(&[self.row_key()])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, VfsError> {
        match self.step {
            CloseTxStep::Read => {
                let [existing] = aruna_core::rows::values::<1>(result)?;
                let Some(mut record) = record_of::<PendingCloseRecord>(existing.as_ref())? else {
                    return Ok(Next::Done(false));
                };
                if record.boot_generation != self.expected_boot
                    || ((record.lease_until_ms == 0 || record.prior_publish.is_some())
                        && record.delete_pending == self.delete_pending
                        && record.disposition_owner == self.disposition_owner)
                {
                    return Ok(Next::Done(false));
                }
                record.delete_pending = self.delete_pending;
                record.disposition_owner = self.disposition_owner.clone();
                record.generation = record.generation.saturating_add(1);
                let row = state_row(&self.row_key(), &record)?;
                self.updated = true;
                self.step = CloseTxStep::Write;
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            CloseTxStep::Write => {
                result.done()?;
                Ok(Next::Done(self.updated))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}
