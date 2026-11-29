//! Settles a lost table job from its commit receipt alone, before any executor or backend is
//! needed: a committed job succeeds and is never committed again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::LogTails;
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{JOB_COMMIT_KEYSPACE, JOB_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, JobResultPayload, job_record_key};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::table_job::{FinishError, TableReceipt, claimed_row};
use aruna_core::types::{Key, Value};
use tracing::info;
use ulid::Ulid;

use super::prepare::job_bucket;
use super::settle::{AnnounceTerminalOperation, SettleScope, execution_result};
use crate::jobs::store::job_calls::{
    AdoptOutcome, RunSuccess, adopt_external_attempt, complete_cancelled,
};
use crate::jobs::store::mutation_error::JobMutationError;

/// The read of the commit receipt of table job `job_id`, the same across all its attempts.
pub fn receipt_call(job_id: JobId) -> IoCall {
    IoCall::Read(vec![(
        JOB_COMMIT_KEYSPACE.to_string(),
        TableReceipt::key(job_id),
    )])
}

/// Whether a receipt read found the receipt: one slot, empty or a receipt row that decodes.
pub(super) fn receipt_found(result: IoResult) -> Result<bool, IoError> {
    let read = <[Option<Value>; 1]>::try_from(result.values()?);
    let [row] = read.map_err(|_| settle_error("a receipt read", "answered another shape"))?;
    receipt_row(row.as_ref()).map_err(|error| settle_error("a receipt row", error))
}

/// Whether `row` is a receipt; a row that does not decode is never taken for one.
fn receipt_row(row: Option<&Value>) -> Result<bool, aruna_core::errors::ConversionError> {
    row.map_or(Ok(false), |row| TableReceipt::from_row(row).map(|_| true))
}

/// The stored job row of a table job and its commit receipt row, as they are, so a commit can
/// guard on both.
#[derive(Clone, Debug, PartialEq)]
pub struct ReceiptRows {
    pub job: Option<Value>,
    pub receipt: Option<Value>,
}

impl ReceiptRows {
    /// The job row a commit fences on, while the attempt holding `token` still owns the job
    /// and no cancel came first.
    pub fn fenced(&self, token: Ulid) -> Result<Value, FinishError> {
        claimed_row(self.job.clone(), token)
    }

    /// Whether the job committed already; a receipt row that does not decode is a fault.
    pub fn committed(&self) -> Result<bool, FinishError> {
        receipt_row(self.receipt.as_ref()).map_err(|error| FinishError::Retry(error.to_string()))
    }
}

/// Reads the job row and the commit receipt row of `job_id` in one read.
#[derive(Debug, PartialEq)]
pub struct ReceiptRowsOperation {
    key: Key,
}

impl ReceiptRowsOperation {
    pub fn new(job_id: JobId) -> Self {
        Self {
            key: job_record_key(job_id),
        }
    }
}

impl Operation for ReceiptRowsOperation {
    type Output = ReceiptRows;
    type Error = FinishError;

    fn first(&mut self) -> Result<Next<ReceiptRows>, FinishError> {
        let rows = [JOB_KEYSPACE, JOB_COMMIT_KEYSPACE];
        let rows = rows.map(|space| (space.to_string(), self.key.clone()));
        Ok(Next::Call(IoCall::Read(rows.to_vec())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ReceiptRows>, FinishError> {
        let read = <[Option<Value>; 2]>::try_from(result.values()?);
        let [job, receipt] = read
            .map_err(|_| FinishError::Retry("the job rows read answered another shape".into()))?;
        Ok(Next::Done(ReceiptRows { job, receipt }))
    }
}

/// How receipt settlement left a lost job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptSettlement {
    /// Settled from its receipt, or terminal or held elsewhere: recovery leaves it alone.
    Settled,
    /// No receipt, or no table job: recovery goes on to the backend.
    Absent,
}

#[derive(Debug, PartialEq)]
enum ReceiptStep {
    Receipt,
    Adopt,
    Complete,
    Announce,
}

type ReceiptNext = Result<Next<ReceiptSettlement>, IoError>;

fn settle_error(what: &str, error: impl std::fmt::Display) -> IoError {
    IoError::Storage(StorageError::WriteError(format!("{what}: {error}")))
}

/// Settles `record` as succeeded when its table commit receipt exists, naming the output record
/// its run stored before the commit. Any failed read or write is an error, never an absence.
#[derive(Debug, PartialEq)]
pub struct SettleReceiptOperation {
    record: JobRecord,
    holder: NodeId,
    serving: Option<(NodeId, RealmId)>,
    now_ms: u64,
    step: ReceiptStep,
}

impl SettleReceiptOperation {
    pub fn new(record: JobRecord, holder: NodeId, serving: Option<(NodeId, RealmId)>) -> Self {
        Self {
            record,
            holder,
            serving,
            now_ms: 0,
            step: ReceiptStep::Receipt,
        }
    }

    fn call(&mut self, step: ReceiptStep, call: IoCall) -> ReceiptNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn adopted(&mut self, record: JobRecord, output: Option<[u8; 32]>) -> ReceiptNext {
        let job_id = self.record.job_id;
        let token = record.claim.as_ref().map(|claim| claim.claim_token);
        // A commit follows the stored output record, so both exist here.
        let (Some(token), Some(digest)) = (token, output) else {
            return Err(settle_error(
                "a committed table job",
                "has no output record",
            ));
        };
        let bucket = job_bucket(&record);
        let mut result = execution_result(&bucket, Some(0), Vec::new(), LogTails::default());
        if let JobResultPayload::Execution { output_digest, .. } = &mut result {
            *output_digest = Some(digest);
        }
        let success = RunSuccess {
            result,
            progress: record.progress.clone(),
            now_ms: self.now_ms,
        };
        let complete = complete_cancelled(job_id, token, success);
        self.call(ReceiptStep::Complete, IoCall::child(complete))
    }
}

impl Operation for SettleReceiptOperation {
    type Output = ReceiptSettlement;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> ReceiptNext {
        let JobPayload::Execution(spec) = &self.record.payload else {
            return Ok(Next::Done(ReceiptSettlement::Absent));
        };
        if spec.table_job.is_none() || self.record.state.is_terminal() {
            return Ok(Next::Done(ReceiptSettlement::Absent));
        }
        self.call(ReceiptStep::Receipt, receipt_call(self.record.job_id))
    }

    fn next(&mut self, result: IoResult) -> ReceiptNext {
        let job_id = self.record.job_id;
        match std::mem::replace(&mut self.step, ReceiptStep::Complete) {
            ReceiptStep::Receipt => match receipt_found(result)? {
                false => Ok(Next::Done(ReceiptSettlement::Absent)),
                true => {
                    let adopt = adopt_external_attempt(job_id, self.holder, self.now_ms);
                    self.call(ReceiptStep::Adopt, IoCall::child(adopt))
                }
            },
            ReceiptStep::Adopt => match result.child::<AdoptOutcome, JobMutationError>()? {
                Ok(AdoptOutcome::Adopted(record, control)) => {
                    self.adopted(record, control.output_record)
                }
                Ok(AdoptOutcome::Skipped) => Ok(Next::Done(ReceiptSettlement::Settled)),
                Err(error) => Err(settle_error("receipt settlement could not adopt", error)),
            },
            // The success is announced like any other, so its family and reservation settle.
            ReceiptStep::Complete => match result.child::<JobRecord, JobMutationError>()? {
                Ok(record) => {
                    info!(job_id = %job_id, "Settled a committed table job from its receipt");
                    let scope = SettleScope {
                        serving: self.serving,
                        now_ms: self.now_ms,
                    };
                    let announce = AnnounceTerminalOperation::new(record, scope);
                    self.call(ReceiptStep::Announce, IoCall::child(announce))
                }
                Err(error) => Err(settle_error("receipt settlement failed", error)),
            },
            // An unannounced success leaves its family and reservation open, so it is a fault.
            ReceiptStep::Announce => match result.child::<(), IoError>()? {
                Ok(()) => Ok(Next::Done(ReceiptSettlement::Settled)),
                Err(error) => Err(settle_error("a settled table job was not announced", error)),
            },
        }
    }
}

#[cfg(test)]
#[path = "receipt_tests.rs"]
mod tests;
