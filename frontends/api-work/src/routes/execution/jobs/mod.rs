//! Routes the compute job endpoints and builds the coded error answers of the job routes.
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

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ErrorResponse;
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

#[cfg(test)]
mod tests;
