//! Serves the compute job routes to submit, list, read, report on, cancel and delete runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod artifact;
mod control;
mod list;
mod report;
mod status;
mod submit;

pub use self::artifact::{get_job_artifact, head_job_artifact};
pub use self::control::{cancel_job, delete_job};
pub use self::list::{ListJobsQuery, list_jobs};
pub use self::report::{
    JobReportResponse, ReportPendingResponse, ReportQuery, ReportUnavailableResponse,
    get_job_report,
};
pub use self::status::get_job;
pub use self::submit::{
    CollisionPolicyRequest, ExecutionInputRequest, ExecutionOutputRequest, ExecutionTarget,
    InputModeRequest, SessionMountRequest, SubmitExecutionRequest, WorkspaceModeRequest,
    WorkspaceRequest, submit_job,
};

use std::sync::Arc;

use aruna_ops_work::jobs::job::artifacts::OwnedArtifact;
use axum::Json;
use axum::http::header::{ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_RANGE, CONTENT_TYPE, ETAG};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(list::list_jobs, submit::submit_job))
        .routes(routes!(status::get_job, control::delete_job))
        .routes(routes!(control::cancel_job))
        .routes(routes!(report::get_job_report))
        .routes(routes!(
            artifact::get_job_artifact,
            artifact::head_job_artifact
        ))
}

pub(crate) fn coded_response(status: StatusCode, error: &str, code: &str) -> Response {
    (
        status,
        Json(ErrorResponse::new(error).with_code(code.to_string())),
    )
        .into_response()
}

fn range_error(size: u64) -> Response {
    let mut response = coded_response(
        StatusCode::RANGE_NOT_SATISFIABLE,
        "requested artifact range is not satisfiable",
        "invalid_range",
    );
    response
        .headers_mut()
        .insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
        response.headers_mut().insert(CONTENT_RANGE, value);
    }
    response
}

fn artifact_headers(owned: &OwnedArtifact) -> ServerResult<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/zip"));
    headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(
        ETAG,
        HeaderValue::from_str(&format!("\"{}\"", hex::encode(owned.blake3)))
            .map_err(|error| ServerError::InternalError(error.into()))?,
    );
    let encoded = utf8_percent_encode(&owned.filename, NON_ALPHANUMERIC);
    let fallback = ascii_filename(&owned.filename);
    headers.insert(
        CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}"
        ))
        .map_err(|error| ServerError::InternalError(error.into()))?,
    );
    Ok(headers)
}

fn ascii_filename(filename: &str) -> String {
    filename
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-') {
                character
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
