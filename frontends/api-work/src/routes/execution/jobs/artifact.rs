//! Serves and probes the RO-Crate an export job produced, with single byte ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::structs::identity::auth::AuthContext;
use axum::Extension;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::Response;

use super::artifact_response;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, ServerResult};
use crate::server::state::ServerState;

#[utoipa::path(
    get,
    path = "/compute/jobs/{job_id}/artifacts/rocrate",
    tag = "compute/jobs",
    summary = "Download a finished export job's RO-Crate",
    description = r#"Downloads the packaged RO-Crate an export job produced, as a binary `application/zip` body.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused.
Self-scoped like the status read: a job submitted by somebody else answers 404, and so does a job
kind that produces no crate.

**Behavior**
- Without a bearer token, another realm reads an export into it with its signed grant in header
  `x-aruna-export-grant` (base64url JSON), only at the owning node. Every request rechecks the
  grant, its revoked flag and the exporting user's current access.
- A successful answer always carries `Content-Type: application/zip`, `Content-Length`,
  `Accept-Ranges: bytes`, an `ETag` that is the artifact's quoted hex BLAKE3 digest, and a
  `Content-Disposition: attachment` naming the crate file with both an ASCII fallback and a UTF-8
  form; a partial answer adds `Content-Range`.
- While the export job has not finished the crate is a 404 coded `artifact_pending` with the job's
  current state, so the caller should poll the status instead of retrying blindly.
- Downloads are admission-limited, so a saturated node refuses rather than queueing.

**Limits**
- `Range` accepts one byte range only."#,
    params(
        ("job_id" = String, Path, description = "Job id as returned by submission: a 26-character ULID; an unparseable id is 404"),
        ("Range" = Option<String>, Header, description = "One byte range: `bytes=<first>-<last>`, `bytes=<first>-` or `bytes=-<suffix length>`; absent returns the whole crate")
    ),
    responses(
        (status = 200, description = "The complete RO-Crate as an `application/zip` byte stream, with `Content-Length`, `ETag`, `Accept-Ranges: bytes` and an attachment `Content-Disposition`"),
        (status = 206, description = "The requested byte range of the crate as `application/zip`, with `Content-Range` and a `Content-Length` covering the range only"),
        (status = 400, description = "The bearer token cannot be forwarded to the owning node", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "No downloadable crate: unknown job, a foreign job, a kind that produces none, or an unfinished export, coded `artifact_pending` with the job's state", body = ErrorResponse),
        (status = 410, description = "The crate's retention window has passed and it has been deleted; a retry will not bring it back", body = ErrorResponse),
        (status = 416, description = "The requested range is not a single satisfiable byte range; the answer repeats `Accept-Ranges` and reports the crate size in `Content-Range`", body = ErrorResponse),
        (status = 503, description = "The node owning this job could not be reached, or this node's download capacity is exhausted; retryable, the caller may repeat the download", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_job_artifact(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> ServerResult<Response> {
    artifact_response(state, auth, bearer, job_id, headers, true).await
}

#[utoipa::path(
    head,
    path = "/compute/jobs/{job_id}/artifacts/rocrate",
    tag = "compute/jobs",
    summary = "Probe a finished export job's RO-Crate headers",
    description = r#"Answers exactly what the download would answer, with the headers but no body.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused.
Self-scoped like the status read: a job submitted by somebody else answers 404. An export grant
in header `x-aruna-export-grant` is accepted as for the download.

**Behavior**
- Lets a client learn a crate's size, digest and filename before fetching it.
- The headers describe an `application/zip` crate: `Content-Type`, `Content-Length` for the whole
  crate or for the requested range, `Accept-Ranges: bytes`, an `ETag` that is the artifact's
  quoted hex BLAKE3 digest, an attachment `Content-Disposition`, and `Content-Range` when a range
  was asked for.
- Readiness behaves as it does for the download: a crate whose export has not finished is a 404
  coded `artifact_pending` with the job's current state, and one past its retention window is a
  410.
- Probing does not consume download capacity.

**Limits**
- `Range` accepts one byte range only."#,
    params(
        ("job_id" = String, Path, description = "Job id as returned by submission: a 26-character ULID; an unparseable id is 404"),
        ("Range" = Option<String>, Header, description = "One byte range: `bytes=<first>-<last>`, `bytes=<first>-` or `bytes=-<suffix length>`; absent describes the whole crate")
    ),
    responses(
        (status = 200, description = "Headers for the complete `application/zip` crate: `Content-Length`, `ETag`, `Accept-Ranges: bytes` and an attachment `Content-Disposition`. No body is sent"),
        (status = 206, description = "Headers for the requested byte range, including `Content-Range` and a `Content-Length` covering the range only. No body is sent"),
        (status = 400, description = "The bearer token cannot be forwarded to the owning node", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "No crate to describe: unknown job, a foreign job, a kind that produces none, or an unfinished export, coded `artifact_pending` with the job's state", body = ErrorResponse),
        (status = 410, description = "The crate's retention window has passed and it has been deleted; a retry will not bring it back", body = ErrorResponse),
        (status = 416, description = "The requested range is not a single satisfiable byte range; the answer repeats `Accept-Ranges` and reports the crate size in `Content-Range`", body = ErrorResponse),
        (status = 503, description = "The node owning this job could not be reached or is not yet known here; retryable, the caller may repeat the probe", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn head_job_artifact(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> ServerResult<Response> {
    artifact_response(state, auth, bearer, job_id, headers, false).await
}
