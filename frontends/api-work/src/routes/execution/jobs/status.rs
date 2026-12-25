//! Reads one job's status with its family view and the url of the node that owns it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;

use crate::job_service::{read_job_routed, resolve_job_owner};
use crate::jobs::family_report;
use aruna_core::id::NodeId;
use aruna_core::node::state::ReadInfoOperation;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_runner::driver::drive;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};

use crate::auth::UnrestrictedAuth;
use crate::auth::ValidatedBearer;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::jobs::{
    JobStatusResponse, bind_output_routes, family_response, forwarded_job_auth, job_urls,
    job_view_response, map_job_route,
};
use crate::server::state::{RestInterfaceRuntime, ServerState};

#[utoipa::path(
    get,
    path = "/compute/jobs/{job_id}",
    operation_id = "get_compute_job",
    tag = "compute/jobs",
    summary = "Read one job's status",
    description = r#"Returns one job's current status, with the replicated family view for a distributed execution job.

**Authentication**: realm bearer token; a path-restricted (delegated) token is refused. Reads are
self-scoped: only the job's own submitter may read it, and anybody else's job answers 404, so the
surface never confirms that an id exists.

There are two exceptions. A persistent-id minting job the caller joined is readable while the
caller holds WRITE on the document it mints for. A repository link push is readable by admins of
the link's group, who may manage the link.

**Behavior**
- `state` is a point-in-time value that keeps moving until it reaches `succeeded`, `failed`,
  `cancelled` or `not_run`. A distributed job is `not_run` when every execution and launch still
  open belongs to a node that left the realm; such a job is not launched again.
- `expiry_reason` is present when a holder cancelled a distributed job that has no outcome:
  `retention` (every execution stopped and retention passed), `stale_spec` (its spec was older
  than the horizon) or `budget_used` (no target accepted it within its launches). It is not a
  failure; submit the job again to run it.
- An execution whose logs could not be read keeps its exit code, outputs and state, and its
  `result.stdout` and `result.stderr` stay empty. A succeeded job then carries `error` with
  kind `retryable` and the message `logs not collected: <reason>`; it is no failure. A failed
  job adds `; logs not collected: <reason>` to its failure message.
- An execution whose program ended with exit code 0 but wrote more than 10000 output files, such as
  through a TES pattern or folder, or whose list of results exceeds 4 MiB because of long names,
  keeps the first ones that fit in sorted order in `result.outputs` and is then `failed`; `error`
  names the limit and the real number of files.
- A distributed execution job carries a `family` block reduced from the replicated records: the
  request's `submission_id`, the currently canonical alias, the canonical execution and its exact
  output VersionIds, how many physical executions and duplicate successes are known, the projection
  `revision` and digest to detect that the view changed, and the responder that answered.
- `family.partial` means this responder could not reduce every record.
- `family.locally_exhausted` is a responder-local diagnostic outside the projection digest: every
  known execution ended without success and no retry is armed here. It is not evidence of a
  permanent failure, so poll again or ask another node.
- `family.execution_list` names every known execution with the node that ran it, and
  `family.placement` names the node that planned the launch, the node it was planned to run on, and
  the inputs that had to move. An output whose owning node's S3 endpoint is unknown here carries
  `endpoint_url: null` rather than failing the read.
- A distributed execution job is answered from the replicated family projection, without routing.
  Every other kind is answered by the node that owns the job, derived from the id itself, and
  forwarded under the caller's own bearer token when that is another node.
- Scheduling is planner-first: the node that admitted the request plans it, and every other
  holder of the family waits for its own turn. A launch without a receipt, and an executor node
  whose heartbeat stopped, are both left alone for the realm's `catch_up_after_ms` before
  another holder plans again, so a normal run has exactly one execution and a lost node is
  still caught up on.
- A target that already runs, or already ran successfully, an execution of the family declines a
  second launch, so one node never runs the same request twice.
- `run_crate` reports a side obligation of jobs that owe a run crate, not the job itself.
- `owner_node_url` names the api url of the node that owns an owner-routed job, the same value
  its submission returned. Calls that act on the job's node-local records go there. It is absent
  for a distributed execution job and when this node does not know the owner's url."#,
    params(("job_id" = String, Path, description = "Job id as returned by submission: a 26-character ULID; an unparseable id is 404")),
    responses(
        (
            status = 200,
            description = "Current status of the caller's job, including its terminal result once it has one",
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
                "result": {
                    "exit_code": 0,
                    "stdout": "",
                    "stderr": "",
                    "outputs": [
                        {
                            "bucket": "project-reports",
                            "key": "reports/reads_fastqc.html",
                            "version_id": "01JJRSVERSION0123456789ABC",
                            "execution_id": "01JJRSEXEC0123456789ABCDEF",
                            "endpoint_url": "https://s3.example",
                            "container_path": "/outputs/reads_fastqc.html",
                            "size": 20480,
                            "digest": "fa2c8cc4f28176bbeed4b736df569a34c79cd3723e9ec42f9674b4d46ac6b8b8"
                        }
                    ]
                },
                "workspace_mode": "none",
                "run_crate": {
                    "status": "written",
                    "resource": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE#run/01JJRSTVWXYZ0123456789ABCD"
                },
                "family": {
                    "submission_id": "6b1f8c9d0e2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4",
                    "request_digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d",
                    "canonical_job_id": "01JJRSTVWXYZ0123456789ABCD",
                    "aliases": ["01JJRSTVWXYZ0123456789ABCD"],
                    "alias_count": 1,
                    "conflict_count": 0,
                    "logical_state": "succeeded",
                    "canonical_execution_id": "01JJRSEXEC0123456789ABCDEF",
                    "executions": 2,
                    "execution_list": [
                        {
                            "execution_id": "01JJRSEXEC0123456789ABCDEF",
                            "executor_node_id": "b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c",
                            "state": "succeeded",
                            "started_at_ms": 1755500001000u64,
                            "observed_at_ms": 1755500123000u64,
                            "canonical": true
                        }
                    ],
                    "duplicate_successes": 1,
                    "outputs": [
                        {
                            "bucket": "project-reports",
                            "key": "reports/reads_fastqc.html",
                            "version_id": "01JJRSVERSION0123456789ABC",
                            "execution_id": "01JJRSEXEC0123456789ABCDEF",
                            "endpoint_url": "https://s3.example",
                            "container_path": "/outputs/reads_fastqc.html",
                            "size": 20480,
                            "digest": "fa2c8cc4f28176bbeed4b736df569a34c79cd3723e9ec42f9674b4d46ac6b8b8"
                        }
                    ],
                    "revision": 7,
                    "projection_digest": "1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f",
                    "responder_node_id": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                    "partial": false,
                    "locally_exhausted": false,
                    "cancel_requested": false,
                    "placement": {
                        "backend": "default",
                        "executor_kind": "docker",
                        "target_node_id": "b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c",
                        "scheduler_node_id": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                        "estimated_transfer_bytes": 4194304,
                        "estimated_transfer_ms": 340,
                        "alternatives": 2,
                        "rejected": 1,
                        "omitted": 0,
                        "stored_at_ms": 1755500000000u64,
                        "inputs": [
                            {
                                "destination_key": "reads.fastq",
                                "bytes": 4194304,
                                "source_node_id": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                                "transfer_ms": 340
                            }
                        ],
                        "candidates": [
                            {
                                "node_id": "b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c",
                                "backend": "default",
                                "executor_kind": "docker",
                                "verdict": "selected"
                            },
                            {
                                "node_id": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                                "backend": "default",
                                "executor_kind": "docker",
                                "verdict": "ranked",
                                "rank": 1
                            },
                            {
                                "node_id": "0a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f8",
                                "backend": "hpc",
                                "executor_kind": "apptainer",
                                "verdict": "rejected",
                                "reason": "no executor of that kind"
                            }
                        ]
                    }
                }
            })
        ),
        (status = 400, description = "The bearer token cannot be forwarded to the owning node", body = ErrorResponse),
        (status = 403, description = "The token is path-restricted or belongs to another realm", body = ErrorResponse),
        (status = 404, description = "No such job, or it was submitted by somebody else; absence and foreign ownership are deliberately indistinguishable", body = ErrorResponse),
        (status = 410, description = "The distributed job's family was pruned on this node after its retention", body = ErrorResponse),
        (status = 503, description = "The node owning this job could not be reached or is not yet known here; retryable, the caller may repeat the read", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_job(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(job_id): Path<String>,
) -> ServerResult<(StatusCode, Json<JobStatusResponse>)> {
    let job_id = crate::jobs::parse_job_id(&job_id).map_err(ServerError::from)?;
    // A distributed external job is answered from the replicated family; every
    // other job keeps the owner-routed view.
    if let Some(report) = family_report(&state.get_ctx(), &auth, job_id).await {
        let report = report.map_err(map_job_route)?;
        let mut response = job_view_response(&report.job);
        let family = family_response(&report);
        bind_output_routes(&mut response.result, &family.outputs).map_err(map_job_route)?;
        response.family = Some(family);
        return Ok((StatusCode::OK, Json(response)));
    }
    let routed = read_job_routed(&state.get_ctx(), &auth, job_id, forwarded_job_auth(bearer)?)
        .await
        .map_err(map_job_route)?;
    let mut response = job_view_response(&routed.job);
    response.run_crate = routed.run_crate;
    response.owner_node_url = owner_url(&state, job_id).await;
    Ok((StatusCode::OK, Json(response)))
}

/// The `owner_node_url` of `job_urls` on the node that owns `job_id`, if known here.
async fn owner_url(state: &ServerState, job_id: JobId) -> Option<String> {
    let ctx = state.get_ctx();
    // Without a network every routed read is answered by this node.
    let owner = match ctx.net_handle {
        Some(_) => resolve_job_owner(&ctx, job_id).await.ok()?,
        None => state.get_node_id(),
    };
    node_url(state, owner, job_id).await
}

pub(super) async fn node_url(
    state: &ServerState,
    node_id: NodeId,
    job_id: JobId,
) -> Option<String> {
    if node_id == state.get_node_id() {
        return job_urls(state, job_id)
            .await
            .ok()
            .map(|urls| urls.owner_node_url);
    }
    let documents = drive(
        ReadInfoOperation::new(vec![node_id]),
        state.get_ctx().as_ref(),
    )
    .await
    .ok()?;
    let published = documents.get(&node_id)?.urls.api.clone()?;
    // The owner derives its url from this published one, which is absolute, so no address is used.
    let unused = SocketAddr::from(([0, 0, 0, 0], 0));
    Some(RestInterfaceRuntime::from_bind_address(unused, Some(&published)).api_base_url)
}
