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

use std::ops::Range;
use std::sync::Arc;

use crate::download::range_request;
use crate::job_service::read_artifact_routed;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_work::jobs::export::grant::AdmitGrantOperation;
use aruna_ops_work::jobs::job::artifacts::{ArtifactLookup, OwnedArtifact};
use aruna_runner::driver::drive;
use axum::Json;
use axum::body::Body;
use axum::http::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG,
};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::{ValidatedBearer, require_unrestricted_auth};
use crate::download::{self, AdmissionError};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::jobs::{forwarded_job_auth, map_job_route};
use crate::rate_limit::LocalKey;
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

async fn artifact_response(
    state: Arc<ServerState>,
    auth: Option<AuthContext>,
    bearer: Option<ValidatedBearer>,
    job_id: String,
    headers: HeaderMap,
    download: bool,
) -> ServerResult<Response> {
    let job_id = crate::jobs::parse_job_id(&job_id).map_err(ServerError::from)?;
    let now_ms = aruna_clock::unix_timestamp_millis();
    // A destination realm reads with an export grant, only here on the owner node.
    let grant = crate::routes::federation::export::grant_header(&headers)?;
    let (user_id, auth_token) = match (auth, grant) {
        (None, Some(grant)) => {
            let context = state.get_ctx();
            let local = state.get_realm_id();
            let now = now_ms / 1000;
            let admit = AdmitGrantOperation::new(local, job_id, grant, now);
            let record = drive(admit, context.as_ref())
                .await
                .map_err(crate::routes::federation::export::grant_refused)?;
            (record.principal, None)
        }
        (auth, _) => {
            let auth = require_unrestricted_auth(&state, auth)?;
            (auth.user_id, forwarded_job_auth(bearer)?)
        }
    };
    let owned = match read_artifact_routed(
        &state.get_ctx(),
        user_id,
        job_id,
        now_ms,
        None,
        auth_token.clone(),
    )
    .await
    .map_err(map_job_route)?
    .0
    {
        ArtifactLookup::NotFound => return Err(ServerError::NotFound),
        ArtifactLookup::Pending(state) => {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(
                    ErrorResponse::new("RO-Crate artifact is not ready")
                        .with_code("artifact_pending")
                        .with_details(state.name()),
                ),
            )
                .into_response());
        }
        ArtifactLookup::Gone => {
            return Ok(coded_response(
                StatusCode::GONE,
                "RO-Crate artifact has expired",
                "artifact_expired",
            ));
        }
        ArtifactLookup::Ready(owned) => owned,
    };
    let range_request = match range_request(&headers) {
        Ok(range) => range,
        Err(()) => return Ok(range_error(owned.size)),
    };
    let (status, range, content_range) = match range_request {
        Some(request) => match request.resolve(owned.size) {
            Ok(resolved) => (
                StatusCode::PARTIAL_CONTENT,
                resolved.range,
                Some(resolved.content_range),
            ),
            Err(_) => return Ok(range_error(owned.size)),
        },
        None => (
            StatusCode::OK,
            Range {
                start: 0,
                end: owned.size,
            },
            None,
        ),
    };
    let content_length = range.end - range.start;
    let mut response_headers = artifact_headers(&owned)?;
    response_headers.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .map_err(|error| ServerError::InternalError(error.into()))?,
    );
    if let Some(content_range) = content_range {
        response_headers.insert(
            CONTENT_RANGE,
            HeaderValue::from_str(&content_range)
                .map_err(|error| ServerError::InternalError(error.into()))?,
        );
    }
    let body = if download && content_length > 0 {
        let permit = match download::admit(state.as_ref(), LocalKey::User(user_id)) {
            Ok(permit) => permit,
            Err(AdmissionError::Total) => {
                return Err(ServerError::ServiceUnavailableReason(
                    "download_capacity".to_string(),
                ));
            }
            Err(AdmissionError::User) => {
                return Ok(coded_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    "download capacity exhausted",
                    "download_capacity",
                ));
            }
        };
        let (lookup, read) = read_artifact_routed(
            &state.get_ctx(),
            user_id,
            job_id,
            now_ms,
            Some(range),
            auth_token,
        )
        .await
        .map_err(map_job_route)?;
        let read = match lookup {
            ArtifactLookup::Ready(current) if owned.same_content(&current) => {
                read.ok_or_else(|| {
                    ServerError::InternalError(
                        "artifact owner omitted the response body"
                            .to_string()
                            .into(),
                    )
                })?
            }
            ArtifactLookup::Ready(_) => {
                return Err(ServerError::ServiceUnavailableReason(
                    "job_read_unavailable".to_string(),
                ));
            }
            ArtifactLookup::NotFound => return Err(ServerError::NotFound),
            ArtifactLookup::Pending(state) => {
                return Ok((
                    StatusCode::NOT_FOUND,
                    Json(
                        ErrorResponse::new("RO-Crate artifact is not ready")
                            .with_code("artifact_pending")
                            .with_details(state.name()),
                    ),
                )
                    .into_response());
            }
            ArtifactLookup::Gone => {
                return Ok(coded_response(
                    StatusCode::GONE,
                    "RO-Crate artifact has expired",
                    "artifact_expired",
                ));
            }
        };
        if read.stream_size != content_length {
            return Err(ServerError::InternalError(
                "artifact reader returned an unexpected range size"
                    .to_string()
                    .into(),
            ));
        }
        download::body(read.blob, permit)
    } else {
        Body::empty()
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    Ok(response)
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
