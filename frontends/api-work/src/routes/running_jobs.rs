//! Serves the list of background jobs this node runs right now, filtered per caller.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::permission_granted;
use crate::error::{ServerError, ServerResult};
use crate::jobs::{JobProgressResponse, rfc3339};
use crate::routes::info::{InfoAccess, info_access};
use crate::server::state::ServerState;
use aruna_core::jobs::{JobKind, JobTarget, RunningJobView};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_ops_identity::auth::request_authorization::BucketAccessOperation;
use aruna_runner::driver::drive;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(get_running_jobs))
}

/// The jobs this node runs now: rows the caller may see, and how many others run.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NodeJobsResponse {
    pub jobs: Vec<NodeJobResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Jobs the caller may not see in detail.
    pub hidden: u32,
}

/// Narrows the running jobs to some kinds.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct RunningJobsQuery {
    /// Comma-separated job kinds, such as `workflow_run`; `session` names notebook sessions and
    /// `execution` the runs that are not sessions.
    pub kind: Option<String>,
    /// Opaque continuation from the preceding page on this node.
    pub cursor: Option<String>,
    /// Maximum jobs inspected per page, default 100 and clamped to 1 through 500.
    pub limit: Option<usize>,
}

/// The value of `kind` that names notebook sessions.
const SESSION_KIND: &str = "session";

/// One running job. A visitor gets only `kind`, `session` and `state`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NodeJobResponse {
    /// Present only where the caller sees the job in detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    pub kind: String,
    /// A notebook session, whose `kind` is `execution`.
    pub session: bool,
    /// `running`, or `cancelling` once a cancel was asked for.
    pub state: String,
    /// Absent when the job works on no single bucket or dataset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<JobTargetResponse>,
    /// Absent while the job counts nothing; `total` is absent when only a count exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<JobProgressResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum JobTargetResponse {
    Bucket {
        bucket: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        path: Option<String>,
    },
    Dataset {
        dataset_id: String,
    },
}

impl From<RunningJobView> for NodeJobResponse {
    fn from(job: RunningJobView) -> Self {
        Self {
            job_id: Some(job.job_id.to_string()),
            kind: job.kind.name().to_string(),
            session: job.session,
            state: state_name(&job).to_string(),
            target: job.target.map(|target| match target {
                JobTarget::Bucket { bucket, path, .. } => {
                    JobTargetResponse::Bucket { bucket, path }
                }
                JobTarget::Dataset { dataset_id } => JobTargetResponse::Dataset {
                    dataset_id: dataset_id.to_string(),
                },
            }),
            progress: job.progress.map(|progress| JobProgressResponse {
                current: progress.current,
                total: progress.total,
                unit: progress.unit,
            }),
            started_at: Some(rfc3339(job.started_at_ms)),
        }
    }
}

#[utoipa::path(
    get,
    path = "/system/jobs",
    tag = "system/info",
    summary = "List the background jobs this node runs now",
    description = r#"Lists the background jobs this node runs right now, answered locally and never routed to a peer.

**Authentication**: optional bearer token. A token of another realm counts as anonymous.

**Behavior**
- A realm admin (WRITE on the realm configuration admin path) sees every job with what it works on,
  its progress and its start time, including jobs that belong to no group. `hidden` is 0.
- Another caller with a token of this realm sees a job in detail when it may read what the job
  works on (its key, or all of its prefix or bucket with no deny below it), or the job's group
  when the job works on no bucket, or when it created the job with an unrestricted token. Every
  other job only adds to `hidden`.
- An anonymous caller gets one entry with only `kind`, `session` and `state` per running job and
  `hidden` 0.
- `target` is a bucket with an optional key or prefix, or a dataset id. `progress` is present only
  while the job counts something; `total` is absent when the job has only a count.
- Each page inspects jobs in start order. Hidden jobs count towards the page limit.
  Continue even when the page only has hidden jobs. A node restart expires its cursors.
- The list is a snapshot: a job may finish right after it is listed.
- `kind` keeps only the named kinds, before `hidden` is counted: `session` names notebook
  sessions and `execution` the runs that are not sessions. An unknown kind is a 400.
- `job_id` is present only on a row the caller sees in detail."#,
    params(RunningJobsQuery),
    responses(
        (
            status = 200,
            description = "The running jobs the caller may see and how many others run",
            body = NodeJobsResponse,
            example = json!({
                "jobs": [
                    {
                        "job_id": "01JJRSTVWXYZ0123456789ABCD",
                        "kind": "import_rocrate",
                        "session": false,
                        "state": "running",
                        "target": {"bucket": "bakrep-reference", "path": "records/part-1/"},
                        "progress": {"current": 14402, "total": 20000, "unit": "entries"},
                        "started_at": "2026-11-01T10:00:00+00:00"
                    },
                    {
                        "job_id": "01JJRSTVWXYZ0123456789ABCE",
                        "kind": "register_identifiers",
                        "session": false,
                        "state": "running",
                        "target": {"dataset_id": "01JABCDEF0123456789ABCDEFG"},
                        "started_at": "2026-11-01T10:40:00+00:00"
                    }
                ],
                "hidden": 2
            })
        ),
        (status = 400, description = "An unknown job kind", body = crate::error::ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn get_running_jobs(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Query(query): Query<RunningJobsQuery>,
) -> ServerResult<(StatusCode, Json<NodeJobsResponse>)> {
    let kinds = kind_filter(query.kind.as_deref())?;
    let mut jobs = state.jobs_runtime().running_list();
    if let Some(kinds) = kinds {
        jobs.retain(|job| kinds.contains(&kind_name(job)));
    }
    let next_cursor = job_page(&mut jobs, &query)?;
    let mut response = visible_jobs(&state, auth.as_ref(), jobs).await?;
    response.next_cursor = next_cursor;
    Ok((StatusCode::OK, Json(response)))
}

fn job_page(
    jobs: &mut Vec<RunningJobView>,
    query: &RunningJobsQuery,
) -> ServerResult<Option<String>> {
    let key = |job: &RunningJobView| (job.started_at_ms, job.kind.name().to_string(), job.job_id);
    if let Some(cursor) = &query.cursor {
        let after = aruna_runner::position::open_cursor(cursor).ok_or(ServerError::BadRequest)?;
        jobs.retain(|job| key(job) > after);
    }
    jobs.sort_by_cached_key(key);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    if jobs.len() <= limit {
        return Ok(None);
    }
    jobs.truncate(limit);
    let next = aruna_runner::position::seal_cursor(&key(&jobs[limit - 1]))
        .ok_or_else(|| ServerError::InternalError("cannot seal job cursor".into()))?;
    Ok(Some(next))
}

/// Grades each job for the caller with the realm admin check and the normal read check.
pub(crate) async fn visible_jobs(
    state: &ServerState,
    auth: Option<&AuthContext>,
    mut jobs: Vec<RunningJobView>,
) -> ServerResult<NodeJobsResponse> {
    jobs.sort_by_key(|job| (job.started_at_ms, job.kind.name()));
    let access = info_access(state, auth).await;
    let auth = match (access, auth) {
        (InfoAccess::Public, _) | (_, None) => {
            let jobs = jobs.iter().map(NodeJobResponse::kind_only).collect();
            return Ok(NodeJobsResponse {
                jobs,
                hidden: 0,
                next_cursor: None,
            });
        }
        (InfoAccess::Admin, Some(_)) => {
            let jobs = jobs.into_iter().map(NodeJobResponse::from).collect();
            return Ok(NodeJobsResponse {
                jobs,
                hidden: 0,
                next_cursor: None,
            });
        }
        (InfoAccess::Realm, Some(auth)) => auth,
    };
    let mut response = NodeJobsResponse {
        next_cursor: None,
        jobs: Vec::new(),
        hidden: 0,
    };
    for job in jobs {
        if may_read(state, auth, &job).await? {
            response.jobs.push(job.into());
        } else {
            response.hidden = response.hidden.saturating_add(1);
        }
    }
    Ok(response)
}

/// The kind a job is filtered by: `session` for a notebook session, else its job kind.
fn kind_name(job: &RunningJobView) -> &'static str {
    match job.session {
        true => SESSION_KIND,
        false => job.kind.name(),
    }
}

fn state_name(job: &RunningJobView) -> &'static str {
    match job.cancel_requested {
        true => "cancelling",
        false => "running",
    }
}

/// The kinds `kind` names, or `None` when it names none.
fn kind_filter(kind: Option<&str>) -> ServerResult<Option<Vec<&'static str>>> {
    let Some(kind) = kind.filter(|kind| !kind.trim().is_empty()) else {
        return Ok(None);
    };
    let known = JobKind::ALL.map(JobKind::name);
    let mut kinds = Vec::new();
    for name in kind.split(',').map(str::trim) {
        let found = (known.iter().chain([&SESSION_KIND])).find(|known| **known == name);
        match found {
            Some(found) => kinds.push(*found),
            None => {
                return Err(ServerError::BadRequestReason(format!(
                    "{name:?} is no job kind"
                )));
            }
        }
    }
    Ok(Some(kinds))
}

impl NodeJobResponse {
    fn kind_only(job: &RunningJobView) -> Self {
        Self {
            job_id: None,
            kind: job.kind.name().to_string(),
            session: job.session,
            state: state_name(job).to_string(),
            target: None,
            progress: None,
            started_at: None,
        }
    }
}

async fn may_read(
    state: &ServerState,
    auth: &AuthContext,
    job: &RunningJobView,
) -> ServerResult<bool> {
    if auth.path_restrictions.is_none() && job.created_by == auth.user_id {
        return Ok(true);
    }
    let Some(group_id) = job.group_id else {
        return Ok(false);
    };
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let Some(JobTarget::Bucket {
        bucket,
        path,
        exact,
    }) = &job.target
    else {
        let path = group_permission_path(realm_id, group_id, node_id);
        return permission_granted(state, auth, path, Permission::READ).await;
    };
    let context = state.get_ctx();
    let access = drive(
        BucketAccessOperation::new(auth, (realm_id, group_id, node_id), bucket),
        &context,
    )
    .await;
    let access = match access.map_err(ServerError::from) {
        Ok(access) => access,
        // One group whose rules are missing here hides its own jobs, not the whole list.
        Err(ServerError::Forbidden) => return Ok(false),
        Err(error) => return Err(error),
    };
    // A prefix shows only when the caller may read every key the job may touch below it.
    let path = path.as_deref().unwrap_or_default();
    Ok(match exact {
        true => access.allows(Some(path), &Permission::READ),
        false => access.reads_below(path),
    })
}

#[cfg(test)]
#[path = "running_tests.rs"]
mod tests;
