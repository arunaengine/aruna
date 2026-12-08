//! The exact rows one namespace transaction guards, writes and deletes, and the write of those
//! rows without an S3 version.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{VfsError, state_key};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::vfs::VfsKey;
use aruna_core::types::{Key, Value};

/// The exact rows one namespace transaction guards, writes and deletes.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct MovePlan {
    pub guards: Vec<(&'static str, Key, Option<Value>)>,
    pub writes: Vec<(&'static str, Key, Value)>,
    pub deletes: Vec<(&'static str, Key)>,
}

impl MovePlan {
    pub(crate) fn guard(&mut self, key: &VfsKey, value: Option<Value>) -> Result<(), VfsError> {
        self.guards
            .push((NFS_STATE_KEYSPACE, state_key(key)?, value));
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GuardStep {
    Read,
    Written,
    Deleted,
}

/// One namespace transaction without an S3 version: every guard must still read as it was
/// read before, then the rows are written and deleted together.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GuardedWriteOperation {
    plan: MovePlan,
    step: GuardStep,
}

impl GuardedWriteOperation {
    pub(crate) fn new(plan: MovePlan) -> Self {
        Self {
            plan,
            step: GuardStep::Read,
        }
    }
}

impl Operation for GuardedWriteOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        let reads = self.plan.guards.iter();
        let reads = reads.map(|(space, key, _)| (*space, key.clone()));
        Ok(Next::Call(IoCall::Read(reads.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        match self.step {
            GuardStep::Read => {
                let values = result.values()?;
                let expected = self.plan.guards.iter().map(|(_, _, value)| value);
                if values.len() != self.plan.guards.len() || !values.iter().eq(expected) {
                    return Err(VfsError::Conflict);
                }
                self.step = GuardStep::Written;
                Ok(Next::Call(IoCall::Write(self.plan.writes.clone())))
            }
            GuardStep::Written => {
                result.done()?;
                self.step = GuardStep::Deleted;
                Ok(Next::Call(IoCall::Delete(self.plan.deletes.clone())))
            }
            GuardStep::Deleted => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}
