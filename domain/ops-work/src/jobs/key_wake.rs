//! Runs the work that waits for a bucket key once that key is installed on this node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use thiserror::Error;

use crate::jobs::remote_key::RemoteWakesOperation;
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::store::row_calls;
use aruna_ops_data::blob::migration::queue::ResumeTransitionsOperation;
use aruna_ops_data::blob::migration::shared::MigrationError;
use aruna_ops_data::blob::promote::PromoteError;
use aruna_ops_data::blob::unlocked::PromoteUnlockedOperation;
use aruna_ops_data::replication::parking::WakeParkedOperation;
use aruna_ops_data::replication::queue::BlobQueueError;
use aruna_ops_data::s3::abe_copies::{CompleteCopiesError, CompleteCopiesOperation};

#[derive(Debug, Error, PartialEq)]
pub enum KeyWakeError {
    #[error(transparent)]
    Jobs(#[from] JobMutationError),
    #[error(transparent)]
    Promote(#[from] PromoteError),
    #[error("could not resume encryption transitions: {0}")]
    Transition(String),
    #[error("could not wake copies waiting for the key: {0}")]
    Copies(String),
    #[error("could not write envelopes of pending copies: {0}")]
    Envelopes(String),
}

impl From<IoError> for KeyWakeError {
    fn from(error: IoError) -> Self {
        Self::Jobs(error.into())
    }
}

#[derive(Debug, PartialEq)]
enum WakeStep {
    Jobs,
    Remote,
    Resume,
    Promote,
    ResumeAgain,
    Copies,
    Envelopes,
}

/// Resumes jobs, remote wakes, transitions, pending promotion, waiting copies and pending copy
/// envelopes whenever a key becomes usable. Every step runs even after another failed, so one
/// corrupt archive holds nothing back; the first failure in report order is the answer.
#[derive(Debug, PartialEq)]
pub struct WakeUnlockedOperation {
    key: BucketKeyRef,
    now_ms: u64,
    origin: (RealmId, NodeId),
    limits: RoCrateLimits,
    step: WakeStep,
    woken: Result<usize, JobMutationError>,
    queued: Result<(), JobMutationError>,
    resumed: Result<(), String>,
    promoted: Result<usize, PromoteError>,
    copies: Result<(), String>,
}

type WakeNext = Result<Next<(usize, usize)>, KeyWakeError>;

impl WakeUnlockedOperation {
    pub fn new(
        key: BucketKeyRef,
        now_ms: u64,
        origin: (RealmId, NodeId),
        limits: &RoCrateLimits,
    ) -> Self {
        Self {
            key,
            now_ms,
            origin,
            limits: limits.clone(),
            step: WakeStep::Jobs,
            woken: Ok(0),
            queued: Ok(()),
            resumed: Ok(()),
            promoted: Ok(0),
            copies: Ok(()),
        }
    }

    fn call(&mut self, step: WakeStep, call: IoCall) -> WakeNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn resume(&mut self, step: WakeStep) -> WakeNext {
        let resume = ResumeTransitionsOperation::new(self.key);
        self.call(step, IoCall::child(resume))
    }

    /// A failed earlier resume stays the answer.
    fn note_resume(&mut self, result: IoResult) -> Result<(), IoError> {
        let resumed = result.child::<(), MigrationError>()?;
        if self.resumed.is_ok() {
            self.resumed = resumed.map_err(|error| error.to_string());
        }
        Ok(())
    }

    /// Copies waiting for this source key run after promotion, so pending sources are hashed.
    fn wake_copies(&mut self) -> WakeNext {
        let wake = WakeParkedOperation::new(self.key, self.now_ms);
        self.call(WakeStep::Copies, IoCall::child(wake))
    }

    fn finish(&mut self, envelopes: Result<(), String>) -> WakeNext {
        std::mem::replace(&mut self.queued, Ok(()))?;
        std::mem::replace(&mut self.resumed, Ok(())).map_err(KeyWakeError::Transition)?;
        std::mem::replace(&mut self.copies, Ok(())).map_err(KeyWakeError::Copies)?;
        envelopes.map_err(KeyWakeError::Envelopes)?;
        let woken = std::mem::replace(&mut self.woken, Ok(0))?;
        let promoted = std::mem::replace(&mut self.promoted, Ok(0))?;
        Ok(Next::Done((woken, promoted)))
    }
}

impl Operation for WakeUnlockedOperation {
    type Output = (usize, usize);
    type Error = KeyWakeError;

    fn first(&mut self) -> WakeNext {
        let wake = row_calls::wake_key_waits(self.key, self.now_ms);
        Ok(Next::Call(IoCall::child(wake)))
    }

    fn next(&mut self, result: IoResult) -> WakeNext {
        match self.step {
            // Remote waiters get owed wakes before promotion, so a corrupt archive never
            // holds them back.
            WakeStep::Jobs => {
                self.woken = result.child::<usize, JobMutationError>()?;
                let remote = RemoteWakesOperation::new(self.key);
                self.call(WakeStep::Remote, IoCall::child(remote))
            }
            WakeStep::Remote => {
                self.queued = result.child::<(), JobMutationError>()?;
                self.resume(WakeStep::Resume)
            }
            WakeStep::Resume => {
                self.note_resume(result)?;
                let promote = PromoteUnlockedOperation::new(self.key, self.origin, &self.limits);
                self.call(WakeStep::Promote, IoCall::child(promote))
            }
            WakeStep::Promote => {
                self.promoted = result.child::<usize, PromoteError>()?;
                match self.promoted {
                    Ok(0) => self.wake_copies(),
                    _ => self.resume(WakeStep::ResumeAgain),
                }
            }
            WakeStep::ResumeAgain => {
                self.note_resume(result)?;
                self.wake_copies()
            }
            WakeStep::Copies => {
                let copies = result.child::<usize, BlobQueueError>()?;
                self.copies = copies.map(|_| ()).map_err(|error| error.to_string());
                let walk = CompleteCopiesOperation::new(self.key, self.origin);
                self.call(WakeStep::Envelopes, IoCall::child(walk))
            }
            WakeStep::Envelopes => {
                let envelopes = result.child::<usize, CompleteCopiesError>()?;
                self.finish(envelopes.map(|_| ()).map_err(|error| error.to_string()))
            }
        }
    }
}

#[cfg(test)]
#[path = "unlock_tests.rs"]
mod unlock_tests;

#[cfg(test)]
#[path = "installed_key_tests.rs"]
mod tests;
