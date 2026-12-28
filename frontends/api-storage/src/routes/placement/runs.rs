//! Serves the placement run route, which applies a bucket default to local heads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    PolicyRefBody, blocked_reason, coordinators, decode_cursor, ensure_placement_writer,
    local_subject, named_refs,
};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::placement::policy::attachment::PolicyStatus;
use aruna_ops_data::s3::policy::bulk::{BulkConfig, PolicyBulkOperation};
use aruna_runner::driver::drive;
use axum::extract::{Path, State};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BulkRunRequest {
    /// Run identity; repeating it resumes the captured run instead of starting a
    /// new one.
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    /// Hex cursor from a previous pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BlockedGapBody {
    pub key: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BulkRunResponse {
    pub operation_id: String,
    /// `active`, `completed` or `superseded`.
    pub status: String,
    pub generation: u64,
    pub target_policies: Vec<PolicyRefBody>,
    pub observed: usize,
    pub covered: usize,
    pub minted: usize,
    pub replanned: usize,
    pub blocked: Vec<BlockedGapBody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// True only when this pass exhausted the responder's own iterator; for a distributed bucket,
    /// once the pass of every coordinator did.
    pub complete: bool,
    /// Coordinators of a distributed bucket that did not run this pass; the cursor asks them again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreached: Vec<String>,
}

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/placement/runs",
    tag = "data/placement",
    summary = "Apply the bucket default to local heads",
    description = r#"Runs one resumable pass applying the bucket's default references to this responder's current heads.

**Authentication**: realm bearer token with WRITE on the realm-configuration path, or WRITE on
`/{realm_id}/g/{group}/admin` for the group that owns the bucket. Both are checked inside the
operation.

**Behavior**
- Every captured reference must be realm-wide or owned by the bucket's own group.
- The first call under an `operation_id` captures the run against the bucket's exact identity,
  generation and default reference set; repeating that id resumes the captured run, and every later
  pass is bound to what was captured.
- The application is additive: each object's successor carries the union of the references its head
  already had and the captured target, so applying a default never removes a constraint. Exact
  replacement is the per-object route.
- One pass walks a bounded page of this responder's own heads and returns a `cursor` to continue
  with; heads that already carry the target and delete markers count as covered, and a head that
  moved is replanned.
- An object whose bytes cannot be reused, whose destination the references deny, or whose policy
  cannot be authenticated becomes a durable blocked gap that a later pass retries.
- Status `active` is resumable, including after a pass stopped because this node's own placement
  subject moved; `superseded` means the bucket default itself moved, so one run never mixes two
  policies.
- `complete` means this node's bounded iterator was exhausted, never that another partition
  converged.
- In a distributed bucket only the coordinator of a key's range mints its successor. A pass runs
  on every coordinator: this node relays it to the others with the caller's bearer token, each
  checks the caller and its own range authority again and mints only the keys of its own ranges,
  and the answer joins their counts. The cursor holds each coordinator's position; `complete`
  means every coordinator's pass ended, and `unreached` names coordinators asked again next time.
  When no pending coordinator answers, the call fails with 503.

**Limits**
- The default page is 64 heads."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface")),
    request_body(content = BulkRunRequest, example = json!({
        "operation_id": "01K2ZK4Q0X3D5M6P7R8S9T0V6E",
        "limit": 64
    })),
    responses(
        (status = 200, description = "What this pass observed, plus the resumable cursor and the run status", body = BulkRunResponse, example = json!({
            "operation_id": "01K2ZK4Q0X3D5M6P7R8S9T0V6E",
            "status": "active",
            "generation": 3,
            "target_policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                }
            ],
            "observed": 64,
            "covered": 58,
            "minted": 4,
            "replanned": 1,
            "blocked": [
                {
                    "key": "raw/sample.fastq",
                    "reason": "source_unavailable"
                }
            ],
            "cursor": "6b0d",
            "complete": false
        })),
        (status = 400, description = "Malformed body, the operation id or cursor could not be parsed, or the captured default references a rule owned by another group", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or neither realm-configuration write nor admin write on the bucket's group", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node", body = ErrorResponse),
        (status = 409, description = "The run was captured against a different bucket record, or the bucket now belongs to another group; or `table_bucket`: the bucket is a table bucket", body = ErrorResponse),
        (status = 503, description = "This node advertises no placement subject or is not admitting governed data, so nothing governed can be minted here; the run was not started. For a distributed bucket also: no pending coordinator answered, or this node has no record of the set yet", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn run_bucket_placement(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(bucket): Path<String>,
    headers: axum::http::HeaderMap,
    JsonBody(request): JsonBody<BulkRunRequest>,
) -> ServerResult<Json<BulkRunResponse>> {
    ensure_placement_writer(&state, &auth, &bucket).await?;
    crate::routes::iceberg::refuse_table(&state, &bucket).await?;
    let info = bucket_info(&state, &bucket).await?;
    crate::routes::relay::relayed_set(&info, &headers)?;
    Ulid::from_string(&request.operation_id).map_err(|_| ServerError::BadRequest)?;
    let relayed = headers.contains_key(crate::routes::management_relay::RELAY_HOP_HEADER);
    let answer = match info.distribution.as_ref().filter(|_| !relayed) {
        Some(binding) => {
            let local =
                async |cursor| run_here(&state, auth, &bucket, &info, &request, cursor).await;
            coordinators::run_spread(&state, &bucket, binding, bearer.as_ref(), &request, local)
                .await?
        }
        None => {
            run_here(
                &state,
                auth,
                &bucket,
                &info,
                &request,
                request.cursor.clone(),
            )
            .await?
        }
    };
    Ok(Json(answer))
}

/// One pass over this node's own heads; in a distributed bucket only its own ranges mint.
async fn run_here(
    state: &ServerState,
    auth: AuthContext,
    bucket: &str,
    info: &aruna_core::structs::storage::blob::BucketInfo,
    request: &BulkRunRequest,
    cursor: Option<String>,
) -> ServerResult<BulkRunResponse> {
    let realm_id = auth.realm_id;
    let subject = local_subject(state, auth.realm_id).await?;
    let operation_id =
        Ulid::from_string(&request.operation_id).map_err(|_| ServerError::BadRequest)?;
    let bucket = bucket.to_string();
    let report = drive(
        PolicyBulkOperation::new(BulkConfig {
            operation_id,
            bucket,
            group_id: info.group_id,
            auth_context: auth,
            subject,
            start_after: decode_cursor(cursor)?,
            limit: request.limit.unwrap_or(BULK_DEFAULT_LIMIT),
            now_ms: unix_timestamp_millis(),
            created_at: SystemTime::now(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    let target_policies = named_refs(state, realm_id, report.target_refs).await?;
    Ok(BulkRunResponse {
        operation_id: report.operation_id.to_string(),
        status: bulk_status(report.status),
        generation: report.generation,
        target_policies,
        observed: report.observed,
        covered: report.covered,
        minted: report.minted,
        replanned: report.replanned,
        blocked: report
            .blocked
            .into_iter()
            .map(|gap| BlockedGapBody {
                key: gap.key,
                reason: blocked_reason(gap.reason),
            })
            .collect(),
        cursor: report.cursor.map(hex::encode),
        complete: report.complete,
        unreached: Vec::new(),
    })
}

/// Page size a pass uses when the caller names none.
const BULK_DEFAULT_LIMIT: usize = 64;

fn bulk_status(status: PolicyStatus) -> String {
    match status {
        PolicyStatus::Active => "active",
        PolicyStatus::Completed => "completed",
        PolicyStatus::Superseded => "superseded",
    }
    .to_string()
}
