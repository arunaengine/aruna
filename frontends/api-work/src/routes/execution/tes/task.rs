//! Reads and cancels one TES task of the caller.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::str::FromStr;
use std::sync::Arc;

use crate::job_service::{cancel_job_routed, read_record_routed};
use crate::jobs::family_report;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_work::jobs::job::cancel::RoutedCancelOutcome;
use axum::Extension;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use super::view::{TaskDetails, TesView, family_record, project_task};
use super::wire::TesTask;
use super::{TesError, TesErrorPayload, authenticate_tes, task_in_group, tes_json_response};
use crate::auth::ValidatedBearer;
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;

#[derive(Debug, Default, Deserialize)]
pub struct ViewQuery {
    pub(super) view: Option<String>,
}

#[utoipa::path(
    get,
    path = "/ga4gh/tes/v1/tasks/{id}",
    operation_id = "tes_get_task",
    tag = "tes",
    summary = "Get a single TES task",
    description = r#"Returns one task of the calling user, projected to the requested view.

**Authentication**: realm bearer token, or HTTP Basic with an access key and secret issued by this
node; a path-restricted credential is refused. Tasks are self scoped: another user's task, a task
outside the group of the basic credential, and an id that is not a parsable task of this facade all
answer 404, so the existence of a task is never disclosed.

**Behavior**
- A distributed execution task is reduced from its replicated records by whichever node answers, so
  it carries the same logical view as the native REST status; any other task is read from the node
  that owns it and only that node answers absence.
- The state reported is the polling contract of task creation: `QUEUED`, `INITIALIZING`, `RUNNING`,
  then `COMPLETE`, `EXECUTOR_ERROR`, `SYSTEM_ERROR` or `CANCELED`, with `CANCELING` while a
  cancellation is in flight and `UNKNOWN` when the outcome cannot be determined.
- `UNKNOWN` is also what a distributed task reports while no execution has succeeded, because
  realm-wide failure can never be inferred from silence.
- `view` selects the projection: `MINIMAL` (the default) returns only `id` and `state`, `BASIC` adds
  the task definition, tags, timing and captured output files, and `FULL` adds executor stdout and
  stderr and the system logs.
- `BASIC` and `FULL` also carry the derived read-only tags `aruna-engine.org/job-id` always,
  `aruna-engine.org/logical-state` once a family is known, and `aruna-engine.org/executor-kind` plus
  `aruna-engine.org/estimated-transfer-bytes` once this responder stored a placement.
- Output urls in the task log name the exact `versionId` the canonical execution wrote, which is not
  necessarily the object's current version: a duplicate execution admitted during a partition, or
  any later write, may have made another version current.
- Executor logs, including the exit code, appear only once the task is terminal.

**Limits**
- `view` must be `MINIMAL`, `BASIC` or `FULL`."#,
    params(
        ("id" = String, Path, description = "TES task id (the JobId): the 26 character ULID returned by task creation"),
        ("view" = Option<String>, Query, description = "Projection to apply: `MINIMAL` (the default), `BASIC` or `FULL`")
    ),
    responses(
        (
            status = 200,
            description = "The task, projected to the requested view",
            body = TesTask,
            example = json!({
                "id": "01JABCDEF0123456789ABCDEFG",
                "state": "COMPLETE",
                "name": "align-reads",
                "inputs": [
                    {
                        "name": "reads",
                        "url": "s3://example-bucket/reads/input.fastq",
                        "path": "/data/input.fastq",
                        "type": "FILE"
                    }
                ],
                "outputs": [
                    {
                        "name": "aligned",
                        "url": "s3://example-bucket/results/aligned.bam",
                        "path": "/data/out/aligned.bam",
                        "type": "FILE"
                    }
                ],
                "resources": {
                    "cpu_cores": 4,
                    "ram_gb": 8.0,
                    "disk_gb": 20.0,
                    "preemptible": false
                },
                "executors": [
                    {
                        "image": "ghcr.io/example/aligner:1.4.0",
                        "command": [
                            "/usr/bin/align",
                            "--in",
                            "/data/input.fastq",
                            "--out",
                            "/data/out/aligned.bam"
                        ],
                        "workdir": "/data",
                        "env": {
                            "THREADS": "4"
                        }
                    }
                ],
                "tags": {
                    "aruna-engine.org/group": "01JABCDEF0123456789ABCDEFG",
                    "aruna-engine.org/job-id": "01JABCDEF0123456789ABCDEFG",
                    "aruna-engine.org/logical-state": "running",
                    "aruna-engine.org/executor-kind": "docker",
                    "aruna-engine.org/estimated-transfer-bytes": "4096"
                },
                "logs": [
                    {
                        "logs": [
                            {
                                "start_time": "2026-04-09T14:23:11.123+00:00",
                                "end_time": "2026-04-09T14:25:02.900+00:00",
                                "stdout": "aligned 1200 reads",
                                "exit_code": 0
                            }
                        ],
                        "start_time": "2026-04-09T14:23:11.123+00:00",
                        "end_time": "2026-04-09T14:25:02.900+00:00",
                        "outputs": [
                            {
                                "url": "s3://example-bucket/results/aligned.bam",
                                "path": "/data/out/aligned.bam",
                                "size_bytes": "20480"
                            }
                        ]
                    }
                ],
                "creation_time": "2026-04-09T14:23:10.010+00:00"
            })
        ),
        (status = 400, description = "`view` is not one of MINIMAL, BASIC or FULL", body = TesErrorPayload),
        (status = 401, description = "Missing or invalid bearer token or basic credential", body = TesErrorPayload),
        (status = 404, description = "No such task for this caller; also returned for another user's task, a task outside the credential's group and an unparsable id", body = TesErrorPayload),
        (status = 410, description = "The task was pruned after its retention expired", body = TesErrorPayload),
        (status = 503, description = "The node owning the task is unreachable, so its state is unknown rather than missing; the caller may retry", body = TesErrorPayload)
    ),
    security(("bearer_auth" = []), ("basic_auth" = []))
)]
#[expect(
    clippy::too_many_arguments,
    reason = "an Axum handler takes each extractor as its own argument"
)]
pub async fn get_task(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ViewQuery>,
) -> Response {
    let caller = match authenticate_tes(&state, auth, &headers, false).await {
        Ok(caller) => caller,
        Err(error) => return error.into_response(),
    };
    let view = match TesView::parse(query.view.as_deref()) {
        Ok(view) => view,
        Err(error) => return error.into_response(),
    };
    let job_id = match JobId::from_str(&id) {
        Ok(job_id) => job_id,
        Err(_) => return TesError::not_found("TES task not found").into_response(),
    };

    let forwarded = match crate::jobs::forwarded_job_auth(bearer) {
        Ok(token) => token.or_else(|| {
            Some(aruna_core::metadata::AuthToken::internal(
                caller.auth.clone(),
            ))
        }),
        Err(error) => return TesError::from_server(error).into_response(),
    };
    // TES and native REST project the same family and exact output version identifiers.
    let (record, details) = match family_report(&state.get_ctx(), &caller.auth, job_id).await {
        Some(Ok(report)) => (family_record(&report), TaskDetails::from_report(&report)),
        Some(Err(error)) => return TesError::from_job_route(error).into_response(),
        // The owner is the sole 404 authority; a non-owner routes or reports 503.
        None => {
            match read_record_routed(&state.get_ctx(), caller.auth.user_id, job_id, forwarded).await
            {
                Ok(Some(record)) => (record, TaskDetails::default()),
                Ok(None) => return TesError::not_found("TES task not found").into_response(),
                Err(error) => return TesError::from_job_route(error).into_response(),
            }
        }
    };
    // Only execution jobs are TES tasks; other job kinds are not addressable here.
    if !task_in_group(&record, caller.credential_group) {
        return TesError::not_found("TES task not found").into_response();
    }

    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    tes_json_response(
        StatusCode::OK,
        project_task(&record, &details, view, (&base_url, state.get_realm_id())),
    )
}

#[utoipa::path(
    post,
    path = "/ga4gh/tes/v1/tasks/{id}:cancel",
    tag = "tes",
    summary = "Cancel a TES task",
    description = r#"Requests cancellation of a task the calling user created.

**Authentication**: realm bearer token, or HTTP Basic with an access key and secret issued by this
node; a path-restricted credential is refused. Self scoped exactly like the read: another user's
task, a task outside the group of the basic credential and an id that does not parse all answer
404.

**Behavior**
- TES addresses this as a POST whose final path segment is the task id followed by the literal
  `:cancel` action suffix; a POST that omits the suffix is refused.
- The request is carried out on the node that owns the task.
- A 200 records only that cancellation was requested, or that the task had already reached a
  terminal state; the executor may still be winding down, so poll the task until it reports
  `CANCELED`."#,
    params(("id" = String, Path, description = "TES task id (the JobId) followed by the `:cancel` suffix, for example `01JABCDEF0123456789ABCDEFG:cancel`")),
    responses(
        (
            status = 200,
            description = "Cancellation requested, or the task was already terminal; the body is an empty JSON object and the task may still be stopping",
            body = Object,
            content_type = "application/json",
            example = json!({})
        ),
        (status = 400, description = "The final path segment lacks the `:cancel` action suffix", body = TesErrorPayload),
        (status = 401, description = "Missing or invalid bearer token or basic credential", body = TesErrorPayload),
        (status = 404, description = "No such task for this caller; also returned for another user's task, a task outside the credential's group and an unparsable id", body = TesErrorPayload),
        (status = 410, description = "The task was pruned after its retention expired", body = TesErrorPayload),
        (status = 503, description = "The node owning the task is unreachable, so the cancellation was not delivered anywhere, or the cancellation was recorded but this node could not stop its own runs yet. The caller may retry: a retry reuses the recorded cancellation and only repeats the stops. The answer repeats while the node cannot read or write the task's rows; if it persists, an operator has to check that node's job storage", body = TesErrorPayload)
    ),
    security(("bearer_auth" = []), ("basic_auth" = []))
)]
pub async fn cancel_task(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let caller = match authenticate_tes(&state, auth, &headers, false).await {
        Ok(caller) => caller,
        Err(error) => return error.into_response(),
    };
    // TES addresses cancellation as `POST /tasks/{id}:cancel`; the `:cancel` action
    // suffix rides on the final path segment, so strip it here.
    let Some(raw_id) = id.strip_suffix(":cancel") else {
        return TesError::bad_request("cancel requires the :cancel action suffix").into_response();
    };
    let job_id = match JobId::from_str(raw_id) {
        Ok(job_id) => job_id,
        Err(_) => return TesError::not_found("TES task not found").into_response(),
    };
    let forwarded = match crate::jobs::forwarded_job_auth(bearer) {
        Ok(token) => token.or_else(|| {
            Some(aruna_core::metadata::AuthToken::internal(
                caller.auth.clone(),
            ))
        }),
        Err(error) => return TesError::from_server(error).into_response(),
    };
    let record = match family_report(&state.get_ctx(), &caller.auth, job_id).await {
        Some(Ok(report)) => family_record(&report),
        Some(Err(error)) => return TesError::from_job_route(error).into_response(),
        None => match read_record_routed(
            &state.get_ctx(),
            caller.auth.user_id,
            job_id,
            forwarded.clone(),
        )
        .await
        {
            Ok(Some(record)) => record,
            Ok(None) => return TesError::not_found("TES task not found").into_response(),
            Err(error) => return TesError::from_job_route(error).into_response(),
        },
    };
    if !task_in_group(&record, caller.credential_group) {
        return TesError::not_found("TES task not found").into_response();
    }

    match cancel_job_routed(
        &state.get_ctx(),
        &state.jobs_runtime(),
        &caller.auth,
        job_id,
        forwarded,
    )
    .await
    {
        Ok(RoutedCancelOutcome::NotFound) => {
            TesError::not_found("TES task not found").into_response()
        }
        Ok(RoutedCancelOutcome::AlreadyTerminal(_) | RoutedCancelOutcome::Requested(_)) => {
            tes_json_response(StatusCode::OK, TesCancelResponse {})
        }
        Err(error) => TesError::from_job_route(error).into_response(),
    }
}

#[derive(Debug, Serialize)]
struct TesCancelResponse {}

#[cfg(any(test, feature = "test-hooks"))]
pub fn cancel_response() -> Response {
    tes_json_response(StatusCode::OK, TesCancelResponse {})
}
