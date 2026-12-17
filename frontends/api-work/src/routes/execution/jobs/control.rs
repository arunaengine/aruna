//! Cancels and deletes the caller's jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::job_service::{cancel_job_routed, delete_owned_run};
use aruna_ops_work::jobs::job::cancel::RoutedCancelOutcome;
use aruna_ops_work::jobs::store::RunDelete;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};

use crate::auth::UnrestrictedAuth;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::jobs::{JobStatusResponse, forwarded_job_auth, job_view_response, map_job_route};
use crate::server::state::ServerState;

#[utoipa::path(
    delete,
    path = "/compute/jobs/{job_id}",
    tag = "compute/jobs",
    summary = "Delete the caller's finished job",
    description = r#"Removes a finished run from the run and job lists of this node.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused.
Self-scoped like the status read: only the submitter may delete, and anybody else's run answers
404.

**Behavior**
- A run is listed only by the node that admitted it, so this call is sent to the node whose list
  showed the run. Every client listing through that node stops seeing it on its next read.
- The node removes the run's row, its list entry, its report rows and its local attempt records in
  one transaction, the same rows retention pruning removes.
- A run of a replicated family first gets a signed deletion record in its history, so a read by
  id answers 404 on every node that received it. The history itself stays on the nodes that hold
  it; captured outputs and the run dataset are not deleted. When the record cannot be written,
  the run is kept and the call answers 503, so a retry records it again.
- Repeating the call answers 404 once the run is gone.

- Any other job of the caller, such as a staging import, is taken off the list at once and its
  rows are removed by the next prune pass, so a read by id may still find it for a moment.

**Limits**
- An execution can be deleted once it succeeded, failed or was cancelled; another job once it
  stopped, including `indeterminate`. A live job answers 409 naming its state: cancel it first.
  A run whose container cleanup is still queued answers 409 as well."#,
    params(("job_id" = String, Path, description = "Job id as returned at submission, for example `01JJRSTVWXYZ0123456789ABCD`")),
    responses(
        (status = 204, description = "The run was removed from this node's lists"),
        (status = 400, description = "The job id is malformed", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "This node lists no such run of the caller; absence and foreign ownership are deliberately indistinguishable", body = ErrorResponse),
        (status = 409, description = "The job is still live, named by its state, or a run's container cleanup is still queued; cancel it or retry once it settled", body = ErrorResponse),
        (status = 503, description = "The run's deletion could not be recorded in its replicated history, so the run was kept; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_job(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(job_id): Path<String>,
) -> ServerResult<StatusCode> {
    let job_id = crate::jobs::parse_job_id(&job_id).map_err(ServerError::from)?;
    let outcome = delete_owned_run(&state.get_ctx(), &auth, job_id)
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    match outcome {
        RunDelete::Deleted => Ok(StatusCode::NO_CONTENT),
        RunDelete::Unrecorded(error) => Err(ServerError::ServiceUnavailableReason(format!(
            "the run's deletion could not be recorded, so it was kept; retry: {error}"
        ))),
        RunDelete::NotFound => Err(ServerError::NotFound),
        RunDelete::Unfinished(state) => Err(ServerError::Conflict(format!(
            "the job is {}; cancel it before deleting it",
            state.name()
        ))),
        RunDelete::CleanupPending => Err(ServerError::Conflict(
            "the run's container cleanup is still queued; retry once it settled".to_string(),
        )),
    }
}

#[utoipa::path(
    post,
    path = "/compute/jobs/{job_id}/cancel",
    tag = "compute/jobs",
    summary = "Request cancellation of the caller's job",
    description = r#"Records a cancellation request on the caller's job; it does not stop the work synchronously.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused.
Self-scoped like the status read: only the submitter may cancel, and anybody else's job answers
404.

**Behavior**
- Cancellation is asynchronous: 202 means the request was durably recorded on the job, not that
  work has stopped.
- A job that never started is settled immediately, while one already running is asked to stop and
  reaches `cancelled` some time later, and may still finish on its own first, so the caller polls
  the status to learn the outcome.
- The call is idempotent: repeating it on a job that is still live keeps answering 202 with
  `cancel_requested` true, and a job that has already reached a terminal state answers 200 with
  that state unchanged.
- Cancelling a distributed execution job publishes an append-only cancellation intent into its
  replicated family, which every holder observes and which suppresses further launches; it never
  claims that a partitioned execution stopped.
- An execution that already holds a receipt may still finish, and that late success stays visible
  with `cancel_requested` true rather than being erased.
- Cancellation of any other job stays anchored to the node that owns it.
- Cancelling a workflow run's job on the node that coordinates the run also cancels the run and
  stops its child jobs, as `POST /compute/workflow-runs/{run_id}/cancel` does. A caller who may not
  change that run is refused and the job stays as it was."#,
    params(("job_id" = String, Path, description = "Job id as returned by submission: a 26-character ULID; an unparseable id is 404")),
    responses(
        (
            status = 202,
            description = "Cancellation was recorded on the job; it is not stopped yet, poll the status for the outcome",
            body = JobStatusResponse,
            example = json!({
                "job_id": "01JJRSTVWXYZ0123456789ABCD",
                "kind": "execution",
                "state": "running",
                "attempts": 1,
                "cancel_requested": true,
                "created_at": "2026-04-09T14:23:11.123+00:00",
                "updated_at": "2026-04-09T14:29:55.004+00:00",
                "progress": {
                    "current": 3,
                    "total": 5,
                    "unit": "phases"
                },
                "workspace_mode": "none"
            })
        ),
        (
            status = 200,
            description = "The job had already finished, so nothing was cancelled and its terminal state is returned unchanged",
            body = JobStatusResponse,
            example = json!({
                "job_id": "01JJRSTVWXYZ0123456789ABCD",
                "kind": "execution",
                "state": "succeeded",
                "attempts": 1,
                "cancel_requested": false,
                "created_at": "2026-04-09T14:23:11.123+00:00",
                "updated_at": "2026-04-09T14:31:47.902+00:00",
                "finished_at": "2026-04-09T14:31:47.902+00:00",
                "progress": {
                    "current": 5,
                    "total": 5,
                    "unit": "phases"
                },
                "workspace_mode": "none"
            })
        ),
        (status = 400, description = "The bearer token cannot be forwarded to the owning node", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm, or the caller may not change the workflow run this job drives", body = ErrorResponse),
        (status = 404, description = "No such job, or it was submitted by somebody else, or the caller may not read the workflow run it drives; absence and foreign ownership are deliberately indistinguishable", body = ErrorResponse),
        (status = 503, description = "The node owning this job could not be reached, so no cancellation was recorded, or the cancellation was recorded but this node could not stop its own runs or a workflow run's child jobs yet. Retryable: a repeated request reuses the recorded cancellation and only retries the stops. The answer repeats while the node cannot read or write the job's rows; if it persists, an operator has to check that node's job storage", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn cancel_job(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(job_id): Path<String>,
) -> ServerResult<(StatusCode, Json<JobStatusResponse>)> {
    let job_id = crate::jobs::parse_job_id(&job_id).map_err(ServerError::from)?;

    let outcome = cancel_job_routed(
        &state.get_ctx(),
        &state.jobs_runtime(),
        &auth,
        job_id,
        forwarded_job_auth(bearer)?,
    )
    .await
    .map_err(map_job_route)?;

    match outcome {
        RoutedCancelOutcome::NotFound => Err(ServerError::NotFound),
        RoutedCancelOutcome::AlreadyTerminal(job) => {
            Ok((StatusCode::OK, Json(job_view_response(&job))))
        }
        RoutedCancelOutcome::Requested(job) => {
            Ok((StatusCode::ACCEPTED, Json(job_view_response(&job))))
        }
    }
}
