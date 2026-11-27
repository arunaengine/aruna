//! Settles a lost table job from its commit receipt alone, before any executor or backend is
//! needed: a committed job succeeds and is never committed again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::LogTails;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::JOB_COMMIT_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, JobResultPayload};
use aruna_core::structs::storage::table_job::{TABLE_JOB_TAG, TableReceipt};
use tracing::{info, warn};

use super::prepare::job_bucket;
use super::settle::execution_result;
use crate::jobs::store::job_calls::{
    AdoptOutcome, RunSuccess, adopt_external_attempt, complete_cancelled,
};
use crate::jobs::store::mutation_error::JobMutationError;

#[derive(Debug, PartialEq)]
enum ReceiptStep {
    Receipt,
    Adopt,
    Complete,
}

type ReceiptNext = Result<Next<bool>, IoError>;

/// Settles `record` as succeeded when its table commit receipt exists, naming the output record
/// its run stored before the commit. Answers whether recovery may leave the job alone: settled
/// here, or terminal or held elsewhere.
#[derive(Debug, PartialEq)]
pub struct SettleReceiptOperation {
    record: JobRecord,
    holder: NodeId,
    now_ms: u64,
    step: ReceiptStep,
}

impl SettleReceiptOperation {
    pub fn new(record: JobRecord, holder: NodeId) -> Self {
        Self {
            record,
            holder,
            now_ms: 0,
            step: ReceiptStep::Receipt,
        }
    }

    fn call(&mut self, step: ReceiptStep, call: IoCall) -> ReceiptNext {
        self.step = step;
        Ok(Next::Call(call))
    }
}

impl Operation for SettleReceiptOperation {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> ReceiptNext {
        let JobPayload::Execution(spec) = &self.record.payload else {
            return Ok(Next::Done(false));
        };
        if !spec.tags.contains_key(TABLE_JOB_TAG) || self.record.state.is_terminal() {
            return Ok(Next::Done(false));
        }
        let key = TableReceipt::key(self.record.job_id);
        let read = IoCall::Read(vec![(JOB_COMMIT_KEYSPACE.to_string(), key)]);
        self.call(ReceiptStep::Receipt, read)
    }

    fn next(&mut self, result: IoResult) -> ReceiptNext {
        let job_id = self.record.job_id;
        match std::mem::replace(&mut self.step, ReceiptStep::Complete) {
            ReceiptStep::Receipt => {
                if result.values()?.into_iter().flatten().next().is_none() {
                    return Ok(Next::Done(false));
                }
                let adopt = adopt_external_attempt(job_id, self.holder, self.now_ms);
                self.call(ReceiptStep::Adopt, IoCall::child(adopt))
            }
            ReceiptStep::Adopt => match result.child::<AdoptOutcome, JobMutationError>()? {
                Ok(AdoptOutcome::Adopted(record, control)) => {
                    let token = record.claim.as_ref().map(|claim| claim.claim_token);
                    // A commit follows the stored output record, so both exist here.
                    let (Some(token), Some(digest)) = (token, control.output_record) else {
                        warn!(job_id = %job_id, "A committed table job has no output record");
                        return Ok(Next::Done(false));
                    };
                    let bucket = job_bucket(&record);
                    let mut result =
                        execution_result(&bucket, Some(0), Vec::new(), LogTails::default());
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
                Ok(AdoptOutcome::Skipped) => Ok(Next::Done(true)),
                Err(error) => {
                    warn!(job_id = %job_id, %error, "Receipt settlement could not adopt the job");
                    Ok(Next::Done(false))
                }
            },
            ReceiptStep::Complete => match result.child::<JobRecord, JobMutationError>()? {
                Ok(_) => {
                    info!(job_id = %job_id, "Settled a committed table job from its receipt");
                    Ok(Next::Done(true))
                }
                Err(error) => {
                    warn!(job_id = %job_id, %error, "Receipt settlement failed");
                    Ok(Next::Done(false))
                }
            },
        }
    }
}
