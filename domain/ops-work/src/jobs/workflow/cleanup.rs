//! Runs the terminal cleanup job that revokes the run credential and tombstones the attempt.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::effect::{ComputeAnswer, ComputeEffect, ComputeRequest};
use aruna_core::compute::{BackendError, FenceContext, TombstoneSpec};
use aruna_core::id::NodeId;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::family::StopEvidence;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::{
    AttemptControl, AttemptIntent, JobError, JobErrorKind, JobResultPayload,
};
use aruna_core::structs::execution::job::rows::JobWrites;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::UserAccess;
use ulid::Ulid;

use super::super::lifecycle::outbox::schedule_outbox_drain;
use super::super::store::job_calls::{authorize_cleanup, record_stop_tombstone};
use super::super::store::mutation_error::JobMutationError;
use super::compute::{attempt_call, compute_answer, compute_call};
use super::stop_record::StopRecordOperation;
use aruna_core::jobs::JobRunOutcome;
use aruna_ops_data::s3::access::revoke::{RevokeUserError, RevokeUserOperation};
use aruna_ops_data::vfs::{RevokeMountsOperation, VfsError};

/// Removes a finished attempt from its backend and revokes the run's credential and NFS bindings.
/// The revokes run even when the backend work failed, so one failure cannot strand a live key. On
/// a node with a network the stop record of the execution lands with the attempt tombstone.
#[derive(Debug, PartialEq)]
pub struct TerminalCleanupOperation {
    for_job: JobId,
    token: Ulid,
    intent: Option<AttemptIntent>,
    access_key: String,
    serving: Option<(NodeId, RealmId)>,
    /// The stop record rows; `stopped` once they are stored.
    stop: JobWrites,
    stopped: bool,
    backend_error: Option<JobError>,
    step: CleanupStep,
}

#[derive(Debug, PartialEq)]
enum CleanupStep {
    Stop,
    StopWrite,
    Authorize,
    Home(FenceContext),
    Fence(FenceContext),
    Cleanup(FenceContext),
    Tombstone(FenceContext),
    Record,
    Revoke,
    /// The NFS bindings of the run's key go after it, keeping the revoke's failure.
    Mounts(Option<JobError>),
}

impl Operation for TerminalCleanupOperation {
    type Output = ();
    type Error = JobError;

    /// The stop rows are new, and the claim of the job lets one cleanup run at a time.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, JobError> {
        let Some(serving) = self.serving else {
            return Ok(self.stop_built(Vec::new()));
        };
        let evidence = match self.intent {
            Some(_) => StopEvidence::Tombstoned,
            None => StopEvidence::NothingSubmitted,
        };
        self.step = CleanupStep::Stop;
        let stop = StopRecordOperation::new(self.for_job, evidence, serving);
        Ok(Next::Call(IoCall::child(stop)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, JobError> {
        match std::mem::replace(&mut self.step, CleanupStep::Revoke) {
            CleanupStep::Stop => match result.child::<JobWrites, JobError>()? {
                Ok(stop) => Ok(self.stop_built(stop)),
                Err(error) => Ok(self.failed(error)),
            },
            CleanupStep::StopWrite => match result.done() {
                Ok(()) => {
                    self.stopped = true;
                    Ok(self.revoke())
                }
                Err(error) => {
                    let message = format!("stop record write failed: {error}");
                    Ok(self.failed(JobError::retryable(message)))
                }
            },
            CleanupStep::Authorize => {
                let fence = result.child::<FenceContext, JobMutationError>()?;
                Ok(self.authorized(fence))
            }
            CleanupStep::Home(fence) => {
                let answer = compute_answer(result)?;
                Ok(self.homed(fence, answer))
            }
            CleanupStep::Fence(fence) => {
                let answer = compute_answer(result)?;
                Ok(self.fenced(fence, answer))
            }
            CleanupStep::Cleanup(fence) => {
                let answer = compute_answer(result)?;
                Ok(self.cleaned(fence, answer))
            }
            CleanupStep::Tombstone(fence) => {
                let answer = compute_answer(result)?;
                Ok(self.tombstoned(fence, answer))
            }
            CleanupStep::Record => match result.child::<AttemptControl, JobMutationError>()? {
                Ok(_) => {
                    self.stopped = !self.stop.is_empty();
                    Ok(self.revoke())
                }
                Err(error) => Ok(self.failed(JobError::retryable(format!(
                    "tombstone record failed: {error}"
                )))),
            },
            CleanupStep::Revoke => {
                let revoke_error = match result.child::<UserAccess, RevokeUserError>()? {
                    Ok(_) | Err(RevokeUserError::NotFound) => None,
                    Err(error) => Some(revoke_error(error)),
                };
                if self.access_key.is_empty() {
                    return self.finished(revoke_error, None);
                }
                self.step = CleanupStep::Mounts(revoke_error);
                let mounts = RevokeMountsOperation::new(self.access_key.clone());
                Ok(Next::Call(IoCall::child(mounts)))
            }
            CleanupStep::Mounts(revoke_error) => {
                let mounts_error = match result.child::<usize, VfsError>()? {
                    Ok(_) => None,
                    Err(error) => Some(JobError::retryable(format!(
                        "NFS mount bindings revoke failed: {error}"
                    ))),
                };
                self.finished(revoke_error, mounts_error)
            }
        }
    }
}

impl TerminalCleanupOperation {
    pub fn new(
        for_job: JobId,
        token: Ulid,
        (intent, access_key): (Option<AttemptIntent>, &str),
        serving: Option<(NodeId, RealmId)>,
    ) -> Self {
        Self {
            for_job,
            token,
            intent,
            access_key: access_key.to_string(),
            serving,
            stop: Vec::new(),
            stopped: false,
            backend_error: None,
            step: CleanupStep::Authorize,
        }
    }

    /// Goes on to the backend work with the stop rows, or writes them alone without an attempt.
    fn stop_built(&mut self, stop: JobWrites) -> Next<()> {
        self.stop = stop;
        let Some(intent) = self.intent.clone() else {
            if self.stop.is_empty() {
                return self.revoke();
            }
            self.step = CleanupStep::StopWrite;
            return Next::Call(IoCall::Write(self.stop.clone()));
        };
        self.step = CleanupStep::Authorize;
        Next::Call(IoCall::child(authorize_cleanup(
            self.for_job,
            intent,
            self.token,
        )))
    }

    fn revoke(&mut self) -> Next<()> {
        self.step = CleanupStep::Revoke;
        let revoke = RevokeUserOperation::new(self.access_key.clone());
        Next::Call(IoCall::child(revoke))
    }

    /// Keeps the failure of the backend work and goes on to the revoke.
    fn failed(&mut self, error: JobError) -> Next<()> {
        self.backend_error = Some(error);
        self.revoke()
    }

    /// Ends the cleanup with every failure joined, or offers a stored stop record at once.
    fn finished(
        &mut self,
        revoke_error: Option<JobError>,
        mounts_error: Option<JobError>,
    ) -> Result<Next<()>, JobError> {
        let errors = [revoke_error, mounts_error, self.backend_error.take()];
        match cleanup_error(errors) {
            Some(error) => Err(error),
            // A stored stop record is offered to the holders at once.
            None if self.stopped => Ok(Next::Then {
                output: (),
                calls: vec![IoCall::Effect(Box::new(schedule_outbox_drain(
                    Duration::ZERO,
                )))],
            }),
            None => Ok(Next::Done(())),
        }
    }

    fn backend_name(&self) -> &str {
        self.intent.as_ref().map_or("", |intent| &intent.backend)
    }

    fn backend_call(&self, fence: &FenceContext, request: ComputeRequest) -> Next<()> {
        Next::Call(attempt_call(self.backend_name(), fence, request))
    }

    /// The error of an answer that names no usable backend.
    fn no_backend(&self, answer: &ComputeAnswer) -> Option<JobError> {
        let kind = self.backend_name();
        match answer {
            ComputeAnswer::NoCompute => {
                Some(JobError::retryable("cleanup needs a compute backend"))
            }
            ComputeAnswer::NoBackend => Some(JobError::retryable(format!(
                "cleanup backend {kind} is unavailable"
            ))),
            _ => None,
        }
    }

    fn authorized(&mut self, fence: Result<FenceContext, JobMutationError>) -> Next<()> {
        let fence = match fence {
            Ok(fence) => fence,
            Err(JobMutationError::NotFound) => {
                return self.failed(JobError::permanent("cleanup parent no longer exists"));
            }
            Err(error) => {
                let message = format!("cleanup fence claim failed: {error}");
                return self.failed(JobError::retryable(message));
            }
        };
        let expected = self
            .intent
            .as_ref()
            .map(|intent| intent.external_name.as_str());
        if expected != Some(fence.attempt.external_name().as_str()) {
            return self.failed(JobError::permanent("cleanup attempt identity mismatch"));
        }
        let backend = self.backend_name().to_string();
        self.step = CleanupStep::Home(fence);
        Next::Call(compute_call(ComputeEffect::Facts { backend }))
    }

    /// The attempt lives where the backend kept its home; one that moved cannot remove it.
    fn homed(&mut self, fence: FenceContext, answer: ComputeAnswer) -> Next<()> {
        if let Some(error) = self.no_backend(&answer) {
            return self.failed(error);
        }
        let home = self.intent.as_ref().map(|intent| intent.home_digest);
        match answer {
            ComputeAnswer::Facts(facts) if Some(facts.home_digest) == home => {
                let call = self.backend_call(&fence, ComputeRequest::Fence);
                self.step = CleanupStep::Fence(fence);
                call
            }
            ComputeAnswer::Facts(_) => self.failed(JobError::retryable(format!(
                "cleanup backend {} moved to another home since the attempt",
                self.backend_name()
            ))),
            _ => self.failed(unexpected_answer()),
        }
    }

    fn fenced(&mut self, fence: FenceContext, answer: ComputeAnswer) -> Next<()> {
        if let Some(error) = self.no_backend(&answer) {
            return self.failed(error);
        }
        match answer {
            ComputeAnswer::Done(Ok(())) => {
                let call = self.backend_call(&fence, ComputeRequest::Cleanup);
                self.step = CleanupStep::Cleanup(fence);
                call
            }
            ComputeAnswer::Done(Err(error)) => self.failed(JobError::retryable(format!(
                "backend fence failed: {error}"
            ))),
            _ => self.failed(unexpected_answer()),
        }
    }

    fn cleaned(&mut self, fence: FenceContext, answer: ComputeAnswer) -> Next<()> {
        if let Some(error) = self.no_backend(&answer) {
            return self.failed(error);
        }
        match answer {
            ComputeAnswer::Done(Ok(())) | ComputeAnswer::Done(Err(BackendError::NotFound(_))) => {
                let spec = TombstoneSpec { terminal_ref: None };
                let call = self.backend_call(&fence, ComputeRequest::Tombstone(spec));
                self.step = CleanupStep::Tombstone(fence);
                call
            }
            ComputeAnswer::Done(Err(error)) if error.retryable() => self.failed(
                JobError::retryable(format!("backend cleanup failed: {error}")),
            ),
            ComputeAnswer::Done(Err(error)) => self.failed(JobError::permanent(format!(
                "backend cleanup failed: {error}"
            ))),
            _ => self.failed(unexpected_answer()),
        }
    }

    fn tombstoned(&mut self, fence: FenceContext, answer: ComputeAnswer) -> Next<()> {
        if let Some(error) = self.no_backend(&answer) {
            return self.failed(error);
        }
        match answer {
            ComputeAnswer::Tombstone(Ok(tombstone)) => {
                self.step = CleanupStep::Record;
                let tombstone = (fence.attempt_epoch, tombstone.backend_ref);
                let stop = self.stop.clone();
                let record = record_stop_tombstone(self.for_job, self.token, tombstone, stop);
                Next::Call(IoCall::child(record))
            }
            ComputeAnswer::Tombstone(Err(error)) => self.failed(JobError::retryable(format!(
                "backend tombstone failed: {error}"
            ))),
            _ => self.failed(unexpected_answer()),
        }
    }
}

/// How the job runtime takes the end of a cleanup run.
pub fn cleanup_outcome(result: Result<(), JobError>) -> JobRunOutcome {
    match result {
        Ok(()) => JobRunOutcome::Succeeded(JobResultPayload::Cleanup),
        Err(error) => JobRunOutcome::Failed(error),
    }
}

fn unexpected_answer() -> JobError {
    JobError::retryable("the compute backend gave an unexpected answer")
}

/// A live workspace key outlives a terminal job, so no revocation failure is
/// treated as permanent: the only proven-final case is `NotFound`, already Ok.
fn revoke_error(error: RevokeUserError) -> JobError {
    JobError::retryable(format!("workspace credential revoke failed: {error}"))
}

fn cleanup_error(errors: [Option<JobError>; 3]) -> Option<JobError> {
    let errors: Vec<_> = errors.into_iter().flatten().collect();
    if errors.is_empty() {
        return None;
    }
    let retryable = errors
        .iter()
        .any(|error| error.kind == JobErrorKind::Retryable);
    let message = errors
        .into_iter()
        .map(|error| error.message)
        .collect::<Vec<_>>()
        .join("; ");
    Some(if retryable {
        JobError::retryable(message)
    } else {
        JobError::permanent(message)
    })
}

#[cfg(test)]
#[path = "cleanup_tests.rs"]
mod call_tests;

#[cfg(test)]
#[path = "terminal_cleanup_tests.rs"]
mod tests;
