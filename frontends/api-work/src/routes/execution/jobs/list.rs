//! Lists the caller's jobs on this node, newest first, with state and workflow run filters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::job_service::list_owned_jobs;
use aruna_core::structs::execution::job::input::{JobPayload, WORKFLOW_RUN_TAG};
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::jobs::{
    JobListResponse, decode_cursor, encode_cursor, job_status_response, parse_state,
};
use crate::server::state::ServerState;

const DEFAULT_LIST_LIMIT: usize = 50;
const MAX_LIST_LIMIT: usize = 200;

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct ListJobsQuery {
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    pub state: Option<String>,
    /// Lists the child tasks of this workflow run, which are left out otherwise.
    pub workflow_run: Option<String>,
}

#[utoipa::path(
    get,
    path = "/compute/jobs",
    tag = "compute/jobs",
    summary = "List the caller's jobs on this node",
    description = r#"Pages the jobs the caller submitted to this node, newest first.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused even for the
caller's own jobs.

**Behavior**
- The page is self-scoped and node-local: only jobs the caller submitted, and only jobs this node
  owns. On a user device that includes every local run the owner started there; they have no
  separate listing.
- Jobs owned by another node are never merged in, so page that node instead (submission answers
  with the `origin_node_url` it was accepted at).
- A distributed execution job is listed where it was admitted or is running; read one by id for
  the replicated family view, which any node holding its records can answer.
- Jobs the system creates for its own bookkeeping are never listed.
- The child tasks of workflow runs are left out; `workflow_run` lists the tasks of that run
  instead. The run itself is listed by `GET /compute/workflow-runs`.
- A page without `next_cursor` is the last one.

**Limits**
- `limit` defaults to 50 and is capped at 200; `0` is treated as unset.
- `cursor` is a previous page's `next_cursor`: 24 bytes, base64url without padding.
- `state` is one of `queued`, `claimed`, `preparing`, `ready`, `running`, `cancelling`,
  `indeterminate`, `succeeded`, `failed`, `cancelled` or `awaiting_key`; `not_run` appears only
  when reading a job by id."#,
    params(
        ("limit" = Option<usize>, Query, description = "Maximum jobs in one page; default 50, at most 200, and 0 is treated as unset"),
        ("cursor" = Option<String>, Query, description = "Opaque `next_cursor` from a previous page; absent starts at the newest job"),
        ("state" = Option<String>, Query, description = "Restrict the page to one job state; absent returns every state"),
        ("workflow_run" = Option<String>, Query, description = "List only the child tasks of this workflow run; absent leaves every child task out")
    ),
    responses(
        (
            status = 200,
            description = "Page of the caller's jobs on this node, newest first; jobs owned by other nodes are omitted and `next_cursor` is absent on the last page",
            body = JobListResponse,
            example = json!({
                "jobs": [
                    {
                        "job_id": "01JJRSTVWXYZ0123456789ABCD",
                        "kind": "execution",
                        "state": "running",
                        "attempts": 1,
                        "cancel_requested": false,
                        "created_at": "2026-04-09T14:23:11.123+00:00",
                        "updated_at": "2026-04-09T14:24:02.481+00:00",
                        "progress": {
                            "current": 2,
                            "total": 5,
                            "unit": "phases"
                        },
                        "workspace_mode": "none"
                    },
                    {
                        "job_id": "01JJRSTVWXYZ0123456789ABCE",
                        "kind": "execution",
                        "state": "awaiting_key",
                        "attempts": 0,
                        "cancel_requested": false,
                        "created_at": "2026-04-09T14:20:03.512+00:00",
                        "updated_at": "2026-04-09T14:20:04.077+00:00",
                        "progress": {
                            "current": 0,
                            "total": 5,
                            "unit": "phases"
                        },
                        "workspace_mode": "none",
                        "awaiting_keys": [
                            {
                                "node_id": "b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c",
                                "bucket": "research-raw",
                                "group_id": "01JJRSGROUP0123456789ABCDE"
                            }
                        ]
                    }
                ],
                "next_cursor": "RqTuvSDYgez8DstU9tg0ZST62xQ3JtJW"
            })
        ),
        (status = 400, description = "Cursor is not a valid continuation token, or `state` is not a known job state", body = ErrorResponse),
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_jobs(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Query(query): Query<ListJobsQuery>,
) -> ServerResult<(StatusCode, Json<JobListResponse>)> {
    let cursor = decode_cursor(query.cursor.as_deref())?;
    let limit = query
        .limit
        .filter(|limit| *limit > 0)
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .min(MAX_LIST_LIMIT);
    let state_filter = query.state.as_deref().map(parse_state).transpose()?;
    let run = query.workflow_run.filter(|run| !run.is_empty());

    let (records, next_cursor) = list_owned_jobs(
        &state.get_ctx(),
        auth.user_id,
        cursor,
        limit,
        move |record| {
            let parent = match &record.payload {
                JobPayload::Execution(spec) => spec.tags.get(WORKFLOW_RUN_TAG),
                _ => None,
            };
            parent == run.as_ref() && state_filter.is_none_or(|state| record.state == state)
        },
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;

    let jobs = records.iter().map(job_status_response).collect();
    Ok((
        StatusCode::OK,
        Json(JobListResponse {
            jobs,
            next_cursor: encode_cursor(next_cursor),
        }),
    ))
}
