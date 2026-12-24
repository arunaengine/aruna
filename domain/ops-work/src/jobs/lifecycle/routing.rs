//! Answers external job reads from the family projection, with the alias as the stable handle.
//! Any node that reduced the family can answer; byte reads still route to the producing node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::jobs::{JobKind, JobStatusView};
use aruna_core::structs::execution::job::family::{
    JobProjection, LogicalJobSpec, LogicalJobState, PhysicalExecutionState, ProjectedExecution,
    ResultMessage,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::local::{
    JobError, JobProgress, JobResultPayload, WorkspaceMode,
};

use crate::jobs::records::project::ProjectedFamily;
use crate::jobs::route::JobRouteError;
use aruna_core::job_request::workspace_of;

/// Why a partial projection answers nothing: it reduced only part of its
/// family, so its state, executions, and outputs are unknown, never absent.
const TRUNCATED: &str = "job family projection is truncated";

/// Whether a projection may be decided on. An audit read may inspect a
/// truncated one; a status answer or a routing choice may not.
pub(crate) fn decidable(projected: &ProjectedFamily) -> Result<(), JobRouteError> {
    match projected.truncated {
        true => Err(JobRouteError::Unavailable(TRUNCATED.to_string())),
        false => Ok(()),
    }
}

/// The current response shape, rebuilt from immutable records. Extra fields of
/// the family model belong to the surface round, not to this routing swap.
pub(crate) fn status_view(
    job_id: JobId,
    projection: &JobProjection,
    spec: &LogicalJobSpec,
) -> JobStatusView {
    let (mode, bucket) = workspace_of(&spec.payload);
    let workspace_bucket = match mode {
        WorkspaceMode::Existing => bucket,
        WorkspaceMode::None => None,
    };
    let terminal = projection
        .canonical_execution_id
        .and_then(|execution_id| {
            projection
                .executions
                .iter()
                .find(|execution| execution.execution_id == execution_id)
        })
        .or_else(|| {
            projection
                .executions
                .iter()
                .filter(|execution| execution.state.is_terminal())
                .max_by_key(|execution| execution.observed_at_ms)
        });
    let updated_at_ms = projection
        .executions
        .iter()
        .filter_map(|execution| execution.observed_at_ms)
        .max()
        .unwrap_or(spec.created_at_ms);
    JobStatusView {
        job_id,
        created_by: spec.created_by,
        kind: JobKind::Execution,
        state: local_state(projection.state),
        attempts: projection.executions.len() as u32,
        cancel_requested: projection.cancel_requested,
        expiry_reason: projection.expiry_reason,
        created_at_ms: spec.created_at_ms,
        updated_at_ms,
        finished_at_ms: local_state(projection.state)
            .is_terminal()
            .then(|| terminal.and_then(|execution| execution.observed_at_ms))
            .flatten(),
        progress: JobProgress::new("phases"),
        last_error: terminal.and_then(terminal_error),
        result: result_view(projection, workspace_bucket.clone()),
        workspace_bucket,
        workspace_mode: mode,
        locally_exhausted: false,
        session_runtime: spec.payload.session_runtime(),
        awaiting_keys: Vec::new(),
        group_id: Some(spec.group_id),
        started_at_ms: (projection.executions.iter())
            .filter_map(|execution| execution.started_at_ms)
            .min(),
        node_id: terminal
            .or_else(|| projection.executions.last())
            .map(|execution| execution.executor_node_id),
    }
}

/// Result of the canonical success or proven permanent failure.
fn result_view(projection: &JobProjection, bucket: Option<String>) -> Option<serde_json::Value> {
    if !matches!(
        projection.state,
        LogicalJobState::Succeeded | LogicalJobState::Failed
    ) {
        return None;
    }
    let result = projection.canonical_execution_id.and_then(|execution_id| {
        projection
            .executions
            .iter()
            .find(|execution| execution.execution_id == execution_id)
            .and_then(|execution| execution.result.as_ref())
    });
    Some(
        JobResultPayload::Execution {
            exit_code: result.and_then(|result| result.exit_code),
            workspace_bucket: bucket,
            outputs: projection.outputs.as_slice().to_vec(),
            stdout: tail_text(result.and_then(|result| result.stdout.as_ref())),
            stderr: tail_text(result.and_then(|result| result.stderr.as_ref())),
            output_digest: result.and_then(|result| result.output_digest),
        }
        .to_public_json(),
    )
}

/// The error a terminal execution reports: the reason of a signed permanent failure, or the note
/// a success carries, such as logs it could not collect, which is no verdict on the job.
fn terminal_error(execution: &ProjectedExecution) -> Option<JobError> {
    let message = execution.result.as_ref()?.message.as_ref()?.as_str();
    match execution.state {
        PhysicalExecutionState::Failed => Some(JobError::permanent(message)),
        PhysicalExecutionState::Succeeded => Some(JobError::retryable(message)),
        _ => None,
    }
}

/// A missing tail reads as an empty stream, which is what a run with no output
/// produced anyway.
fn tail_text(tail: Option<&ResultMessage>) -> String {
    tail.map(|tail| tail.as_str().to_string())
        .unwrap_or_default()
}

/// Only a signed permanent execution failure becomes a logical failure.
fn local_state(state: LogicalJobState) -> JobState {
    match state {
        LogicalJobState::Queued => JobState::Queued,
        LogicalJobState::Running => JobState::Running,
        LogicalJobState::Indeterminate => JobState::Indeterminate,
        LogicalJobState::Succeeded => JobState::Succeeded,
        LogicalJobState::Cancelled => JobState::Cancelled,
        LogicalJobState::Failed => JobState::Failed,
        LogicalJobState::NotRun => JobState::NotRun,
    }
}

#[cfg(test)]
mod pure_tests {
    use aruna_core::structs::execution::job::family::{
        ExecutionRole, JobFamilyId, OutputSet, PhysicalExecutionResult, SubmissionId,
    };

    use super::*;

    fn projected(truncated: bool) -> ProjectedFamily {
        ProjectedFamily {
            family: JobFamilyId {
                submission_id: SubmissionId([1u8; 32]),
                request_digest: [2u8; 32],
            },
            revision: 0,
            projection: None,
            truncated,
            cached: false,
        }
    }

    #[test]
    fn partial_is_unavailable() {
        // A truncated projection reduced only part of its family, so a status
        // answer or a routing choice must not be decided from it.
        assert!(decidable(&projected(false)).is_ok());
        assert_eq!(
            decidable(&projected(true)),
            Err(JobRouteError::Unavailable(TRUNCATED.to_string()))
        );
    }

    fn ended(state: PhysicalExecutionState, message: &str) -> ProjectedExecution {
        let result = PhysicalExecutionResult {
            exit_code: Some(0),
            output_digest: None,
            message: ResultMessage::new(message.to_string()).ok(),
            stdout: None,
            stderr: None,
        };
        ProjectedExecution {
            execution_id: ulid::Ulid::from_parts(1, 1),
            executor_node_id: crate::tests::records::node(1),
            state,
            role: ExecutionRole::Canonical,
            started_at_ms: None,
            observed_at_ms: Some(5),
            result: Some(result),
        }
    }

    #[test]
    fn failure_shows_outputs() {
        // A failed job that kept some of its files names them in its result.
        let family = crate::tests::records::Family::new([2u8; 32]);
        let spec = family.spec();
        let launch = family.launch(&spec, family.holder.public(), 0);
        let kept = family.output(&family.receipt(&launch, 1)).outputs;
        let failed = ended(PhysicalExecutionState::Failed, "too many files");
        let mut projection = JobProjection {
            submission_id: spec.submission_id,
            request_digest: spec.request_digest,
            canonical_job_id: spec.job_id,
            aliases: Vec::new(),
            state: LogicalJobState::Failed,
            canonical_execution_id: Some(failed.execution_id),
            executions: vec![failed],
            outputs: kept,
            cancel_requested: false,
            expiry_reason: None,
        };
        let shown = |projection: &JobProjection| {
            let result = result_view(projection, None).expect("an ended job has a result");
            result["outputs"].as_array().map(Vec::len)
        };
        assert_eq!(shown(&projection), Some(1));
        projection.outputs = OutputSet::new(Vec::new()).expect("an empty set");
        assert_eq!(shown(&projection), Some(0));
    }

    #[test]
    fn success_note_retryable() {
        // A success reports its note as no verdict; only a signed failure reports a verdict.
        let note = ended(
            PhysicalExecutionState::Succeeded,
            "logs not collected: down",
        );
        let note = terminal_error(&note);
        assert_eq!(note, Some(JobError::retryable("logs not collected: down")));
        let failure = terminal_error(&ended(PhysicalExecutionState::Failed, "exit 3"));
        assert_eq!(failure, Some(JobError::permanent("exit 3")));
        let lost = terminal_error(&ended(PhysicalExecutionState::Error, "lost"));
        assert_eq!(lost, None);
    }
}
