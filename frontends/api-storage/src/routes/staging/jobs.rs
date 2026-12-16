//! Serves the staging job list and read routes and maps job records to their views.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::ApiStagingStrategy;
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::job_service::{list_owned_jobs, read_staging_routed};
use crate::jobs::{decode_cursor as decode_job_cursor, encode_cursor as encode_job_cursor};
use crate::server::state::ServerState;
use aruna_core::staging_checkpoint::ReadCheckpointOperation;
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{
    JobPayload, StagingJobCheckpoint, StagingJobPhase,
};
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::staging::StagingStrategy;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_runner::driver::drive;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use utoipa::ToSchema;

const DEFAULT_JOB_LIMIT: usize = 50;
const MAX_JOB_LIMIT: usize = 200;

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct StagingJobQuery {
    pub bucket: Option<String>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = StagingJobProgressResponse)]
pub struct StagingProgressResponse {
    pub items_current: u64,
    pub items_total: Option<u64>,
    pub bytes_current: u64,
    pub bytes_total: Option<u64>,
    pub current_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = StagingJobErrorResponse)]
pub struct StagingErrorResponse {
    pub source_path: String,
    pub target_key: String,
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct StagingJobResponse {
    pub job_id: String,
    pub strategy: ApiStagingStrategy,
    pub group_id: String,
    pub connector_id: String,
    pub bucket: String,
    pub state: String,
    pub phase: String,
    pub submitted_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    /// While set, the job waits until then because its source answered with `Retry-After`.
    pub paused_until: Option<String>,
    pub progress: StagingProgressResponse,
    pub errors: Vec<StagingErrorResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[schema(as = StagingJobListResponse)]
pub struct StagingListResponse {
    pub jobs: Vec<StagingJobResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[utoipa::path(
    get,
    path = "/data/staging/jobs",
    tag = "data/staging",
    summary = "List your staging jobs on this node",
    description = r#"Returns one page of the calling user's own staging jobs that this node owns, oldest first.

**Authentication**: realm bearer token; a path-restricted token sees only the jobs submitted under
exactly the same restrictions.

**Behavior**
- A job submitted to another node is not visible here and must be listed there; other users' jobs
  and non-staging jobs never appear.
- Progress and per-object errors come from the runner's last checkpoint, so a running job's counts
  trail the work and a job that has not started reports the queued phase with zero progress."#,
    params(
        ("bucket" = Option<String>, Query, description = "Exact target bucket name, filtered before paging"),
        ("limit" = Option<usize>, Query, description = "Page size; defaults to 50 when absent or zero and is capped at 200"),
        ("cursor" = Option<String>, Query, description = "Opaque `next_cursor` from the previous page, passed back unchanged; omit for the first page")
    ),
    responses(
        (
            status = 200,
            description = "One page of the caller's staging jobs on this node; `next_cursor` appears only when a further page exists",
            body = StagingListResponse,
            example = json!({
                "jobs": [
                    {
                        "job_id": "01JJOB0123456789ABCDEFGHJ",
                        "strategy": "snapshot",
                        "group_id": "01JABCDEF0123456789ABCDEFG",
                        "connector_id": "01JCONNECTOR0123456789ABCD",
                        "bucket": "research-raw",
                        "state": "running",
                        "phase": "downloading",
                        "submitted_at": "2026-04-09T14:23:11.123+00:00",
                        "finished_at": null,
                        "error": null,
                        "progress": {
                            "items_current": 12,
                            "items_total": 40,
                            "bytes_current": 5242880,
                            "bytes_total": 20971520,
                            "current_path": "refseq/2026/genome.fna.gz"
                        },
                        "errors": []
                    }
                ],
                "next_cursor": "AAABkWPGovsBAgMEBQYHCAkKCwwNDg8Q"
            })
        ),
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_staging_jobs(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<StagingJobQuery>,
) -> ServerResult<(StatusCode, Json<StagingListResponse>)> {
    let cursor = decode_job_cursor(query.cursor.as_deref())?;
    let limit = query
        .limit
        .filter(|limit| *limit > 0)
        .unwrap_or(DEFAULT_JOB_LIMIT)
        .min(MAX_JOB_LIMIT);
    let (records, next_cursor) =
        list_owned_jobs(&state.get_ctx(), auth.user_id, cursor, limit, |record| {
            staging_job_visible(record, &auth, query.bucket.as_deref())
        })
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let mut jobs = Vec::with_capacity(records.len());
    for record in records {
        let checkpoint = drive(
            ReadCheckpointOperation::new(record.job_id),
            &state.get_ctx(),
        )
        .await
        .map_err(|error| ServerError::InternalError(error.to_string().into()))?;
        jobs.push(staging_job_response(&record, checkpoint.as_ref())?);
    }
    Ok((
        StatusCode::OK,
        Json(StagingListResponse {
            jobs,
            next_cursor: encode_job_cursor(next_cursor),
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/data/staging/jobs/{job_id}",
    tag = "data/staging",
    summary = "Read one staging job and its progress",
    description = r#"Returns one staging job as the node that owns it currently records it, with its progress.

**Authentication**: realm bearer token, forwarded unchanged to the owning node, which re-checks it.

**Behavior**
- The job is always answered by the node that owns it: a request landing anywhere else is forwarded
  to that owner, so the same id can be read from any node and the answer is the owner's current
  record rather than a replica.
- `state` collapses the lifecycle into queued, running, done or failed; `awaiting_key`,
  `cancelling`, `indeterminate` and `cancelled` are reported as the job store names them. `phase`
  names the stage the runner last checkpointed, so a job can read as running before bytes move.
- `progress` and `errors` come from that same checkpoint, so they trail the work; per-object
  failures are listed while the job as a whole may still succeed, and `finished_at` is set only once
  the job has stopped."#,
    params(("job_id" = String, Path, description = "Staging job id as a 26-character ULID, as returned when the job was submitted")),
    responses(
        (
            status = 200,
            description = "The job as the owning node currently records it, including per-object errors gathered so far",
            body = StagingJobResponse,
            example = json!({
                "job_id": "01JJOB0123456789ABCDEFGHJ",
                "strategy": "snapshot",
                "group_id": "01JABCDEF0123456789ABCDEFG",
                "connector_id": "01JCONNECTOR0123456789ABCD",
                "bucket": "research-raw",
                "state": "done",
                "phase": "completed",
                "submitted_at": "2026-04-09T14:23:11.123+00:00",
                "finished_at": "2026-04-09T14:41:02.884+00:00",
                "error": null,
                "progress": {
                    "items_current": 40,
                    "items_total": 40,
                    "bytes_current": 20971520,
                    "bytes_total": 20971520,
                    "current_path": null
                },
                "errors": [
                    {
                        "source_path": "refseq/2026/broken.fna.gz",
                        "target_key": "genomes/2026/broken.fna.gz",
                        "error": "Not found"
                    }
                ]
            })
        ),
        (status = 401, description = "Missing or invalid bearer token, or the owning node rejected the forwarded one", body = ErrorResponse),
        (status = 404, description = "The owning node, the sole authority on this, holds no such staging job for this caller; another user's job, a non-staging job and a job whose restrictions do not match the token all read as not found rather than forbidden", body = ErrorResponse),
        (status = 503, description = "The node that owns the job could not be reached; the caller may retry", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_staging_job(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    AxumPath(job_id): AxumPath<String>,
) -> ServerResult<(StatusCode, Json<StagingJobResponse>)> {
    let job_id = aruna_core::structs::execution::job::identity::JobId::from_str(&job_id)
        .map_err(|_| ServerError::BadRequest)?;
    // The owner is the sole 404 authority; a non-owner routes or reports 503.
    let (record, checkpoint) = read_staging_routed(
        &state.get_ctx(),
        auth.user_id,
        job_id,
        crate::jobs::forwarded_job_auth(bearer)?,
    )
    .await
    .map_err(crate::jobs::map_job_route)?
    .filter(|(record, _)| staging_job_visible(record, &auth, None))
    .ok_or(ServerError::NotFound)?;
    Ok((
        StatusCode::OK,
        Json(staging_job_response(&record, checkpoint.as_ref())?),
    ))
}

pub(super) fn staging_job_visible(
    record: &JobRecord,
    auth: &AuthContext,
    bucket: Option<&str>,
) -> bool {
    let JobPayload::Staging(spec) = &record.payload else {
        return false;
    };
    bucket.is_none_or(|bucket| spec.bucket == bucket)
        && (auth.path_restrictions.is_none() || spec.auth_context == *auth)
}

/// The staging view of a job state; states outside the collapsed four keep their job name.
fn staging_state(state: JobState) -> &'static str {
    match state {
        JobState::Queued | JobState::Claimed => "queued",
        JobState::Preparing | JobState::Ready | JobState::Running => "running",
        JobState::Succeeded => "done",
        JobState::Failed => "failed",
        JobState::AwaitingKey
        | JobState::Cancelling
        | JobState::Indeterminate
        | JobState::Cancelled
        | JobState::NotRun => state.name(),
    }
}

pub(super) fn staging_job_response(
    record: &JobRecord,
    checkpoint: Option<&StagingJobCheckpoint>,
) -> ServerResult<StagingJobResponse> {
    let JobPayload::Staging(spec) = &record.payload else {
        return Err(ServerError::NotFound);
    };
    let phase = match record.state {
        JobState::Succeeded => StagingJobPhase::Completed,
        JobState::Failed | JobState::Cancelled => StagingJobPhase::Failed,
        _ => checkpoint
            .map(|checkpoint| checkpoint.phase)
            .unwrap_or(StagingJobPhase::Queued),
    };
    let progress = checkpoint
        .map(|checkpoint| StagingProgressResponse {
            items_current: checkpoint.items_current,
            items_total: checkpoint.items_total,
            bytes_current: checkpoint.bytes_current,
            bytes_total: checkpoint.bytes_total,
            current_path: checkpoint.current_path.clone(),
        })
        .unwrap_or_else(|| StagingProgressResponse {
            items_current: record.progress.current,
            items_total: record.progress.total,
            bytes_current: 0,
            bytes_total: None,
            current_path: None,
        });
    Ok(StagingJobResponse {
        job_id: record.job_id.to_string(),
        strategy: match spec.strategy {
            StagingStrategy::Reference => ApiStagingStrategy::Reference,
            StagingStrategy::Snapshot => ApiStagingStrategy::Snapshot,
            StagingStrategy::Sync => ApiStagingStrategy::Sync,
        },
        group_id: spec.group_id.to_string(),
        connector_id: spec.connector_id.to_string(),
        bucket: spec.bucket.clone(),
        state: staging_state(record.state).to_string(),
        phase: staging_phase_name(phase).to_string(),
        submitted_at: format_job_time(record.created_at_ms),
        finished_at: record.finished_at_ms.map(format_job_time),
        error: record
            .last_error
            .as_ref()
            .map(|error| error.message.clone()),
        paused_until: (record.progress.paused_until)
            .and_then(|until| until.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|since| i64::try_from(since.as_millis()).ok())
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|until| until.to_rfc3339()),
        progress,
        errors: checkpoint
            .map(|checkpoint| {
                checkpoint
                    .errors
                    .iter()
                    .map(|error| StagingErrorResponse {
                        source_path: error.source_path.clone(),
                        target_key: error.target_key.clone(),
                        error: error.error.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn staging_phase_name(phase: StagingJobPhase) -> &'static str {
    match phase {
        StagingJobPhase::Queued => "queued",
        StagingJobPhase::Discovering => "discovering",
        StagingJobPhase::Inspecting => "inspecting",
        StagingJobPhase::Registering => "registering",
        StagingJobPhase::Downloading => "downloading",
        StagingJobPhase::Writing => "writing",
        StagingJobPhase::Completed => "completed",
        StagingJobPhase::Failed => "failed",
    }
}

fn format_job_time(timestamp_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(timestamp_ms as i64)
        .map(|timestamp| timestamp.to_rfc3339())
        .unwrap_or_default()
}
