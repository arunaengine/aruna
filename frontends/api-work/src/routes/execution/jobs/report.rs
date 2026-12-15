//! Pages the frozen report of a finished import, export or session job.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::job_service::read_report_routed;
use aruna_ops_work::jobs::REPORT_MAX_ROWS;
use aruna_ops_work::jobs::job::reports::JobReportLookup;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{coded_response, decode_report_cursor, decode_report_row, encode_report_cursor};
use crate::auth::UnrestrictedAuth;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::jobs::{forwarded_job_auth, map_job_route};
use crate::server::state::ServerState;

const DEFAULT_REPORT_LIMIT: usize = 200;

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct ReportQuery {
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct JobReportResponse {
    pub rows: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub report_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReportPendingResponse {
    pub code: String,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum ReportUnavailableResponse {
    Pending(ReportPendingResponse),
    NotFound(ErrorResponse),
}

#[utoipa::path(
    get,
    path = "/compute/jobs/{job_id}/report",
    tag = "compute/jobs",
    summary = "Page a finished job's report",
    description = r#"Pages the frozen per-entry report of a finished RO-Crate import, export or notebook session job.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused.
Self-scoped like the status read, with the same exceptions: a job submitted by somebody else
answers 404.

**Behavior**
- RO-Crate imports, exports and notebook sessions keep per-entry reports; other jobs answer 404.
- The report exists only once the job is terminal, so while it is still running the answer is a 404
  carrying a pending marker with the job's current state, and the caller should poll.
- It is then frozen and immutable, and disappears again once the job's retention window passes.
- Paging is stable against that frozen snapshot: `report_digest` names it and a cursor carries
  both the job and that digest.
- The read is answered by the node that owns the job, forwarded under the caller's own bearer
  token when this node is not the owner.

**Limits**
- `limit` defaults to 200 and is capped at 1000; `0` is treated as unset."#,
    params(
        ("job_id" = String, Path, description = "Job id as returned by submission: a 26-character ULID; an unparseable id is 404"),
        ("limit" = Option<usize>, Query, description = "Maximum report rows in one page; default 200, at most 1000, and 0 is treated as unset"),
        ("cursor" = Option<String>, Query, description = "Opaque `next_cursor` from a previous page, bound to this job and its frozen report; absent starts at the first row")
    ),
    responses(
        (
            status = 200,
            description = "Page of the frozen report; rows are entry-keyed outcomes and `report_digest` identifies the snapshot this page belongs to. No `next_cursor` means the last page",
            body = JobReportResponse,
            example = json!({
                "rows": [
                    {
                        "entry_key": "data/reads.fastq",
                        "code": "imported",
                        "message": null,
                        "detail": {
                            "archive_path": "data/reads.fastq",
                            "target_key": "crate/data/reads.fastq",
                            "version_id": "01JMETADATA0123456789ABCDE",
                            "blake3": "fa2c8cc4f28176bbeed4b736df569a34c79cd3723e9ec42f9674b4d46ac6b8b8",
                            "size": 1048576,
                            "arn": null,
                            "w3id": null,
                            "validation": null
                        }
                    }
                ],
                "next_cursor": "vPr_5UvGEO5Zc2Jc1Vn7NPw9toS74HXJPkSW5Mouj9k",
                "report_digest": "5c15818ae224f9a918b32cc1ae79a2b9ff3d251b1d88412df04eb67250e2d3d1"
            })
        ),
        (status = 400, description = "The cursor is not a decodable continuation token, or the bearer token cannot be forwarded to the owning node", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm", body = ErrorResponse),
        (
            status = 404,
            description = "A pending marker naming the job's current state, or the standard error body: unknown job, a foreign job, a kind that keeps no report, or retention passed",
            body = ReportUnavailableResponse,
            examples(
                ("Report pending" = (
                    summary = "The job has not reached a terminal state, so no report is frozen yet",
                    value = json!({
                        "code": "report_pending",
                        "state": "running"
                    })
                ))
            )
        ),
        (status = 409, description = "The cursor was issued for a different job or a different frozen report, so it cannot continue this one rather than silently returning a different page", body = ErrorResponse),
        (status = 503, description = "The node owning this job could not be reached or is not yet known here; retryable, the caller may repeat the read", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_job_report(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(job_id): Path<String>,
    Query(query): Query<ReportQuery>,
) -> ServerResult<Response> {
    let job_id = crate::jobs::parse_job_id(&job_id).map_err(ServerError::from)?;
    let cursor = decode_report_cursor(query.cursor.as_deref())?;
    if cursor
        .as_ref()
        .is_some_and(|cursor| cursor.job_id != job_id)
    {
        return Ok(coded_response(
            StatusCode::CONFLICT,
            "report cursor belongs to a different job",
            "report_cursor_conflict",
        ));
    }
    let limit = query
        .limit
        .filter(|limit| *limit > 0)
        .unwrap_or(DEFAULT_REPORT_LIMIT)
        .min(usize::from(REPORT_MAX_ROWS));
    let expected_digest = cursor.as_ref().map(|cursor| cursor.report_digest);
    let last_key = cursor.map(|cursor| cursor.last_key);
    match read_report_routed(
        &state.get_ctx(),
        &auth,
        job_id,
        aruna_ops_work::jobs::job::reports::ReportQuery {
            expected_digest,
            last_key,
            limit,
        },
        forwarded_job_auth(bearer)?,
    )
    .await
    .map_err(map_job_route)?
    {
        JobReportLookup::NotFound => Err(ServerError::NotFound),
        JobReportLookup::Pending(state) => Ok((
            StatusCode::NOT_FOUND,
            Json(ReportPendingResponse {
                code: "report_pending".to_string(),
                state: state.name().to_string(),
            }),
        )
            .into_response()),
        JobReportLookup::CursorConflict => Ok(coded_response(
            StatusCode::CONFLICT,
            "report cursor does not match the frozen report",
            "report_cursor_conflict",
        )),
        JobReportLookup::Ready {
            job,
            rows,
            next_key,
        } => {
            let report_digest = job.report_digest;
            let rows = rows
                .into_iter()
                .map(|(entry_key, value)| decode_report_row(job.kind, &entry_key, value.as_ref()))
                .collect::<ServerResult<Vec<_>>>()?;
            Ok((
                StatusCode::OK,
                Json(JobReportResponse {
                    rows,
                    next_cursor: encode_report_cursor(job_id, report_digest, next_key)?,
                    report_digest: hex::encode(report_digest),
                }),
            )
                .into_response())
        }
    }
}
