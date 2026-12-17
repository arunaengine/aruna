//! Serves the bucket default placement routes, which read and replace the default set.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, ensure_placement_writer, named_refs, refs_from};
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_data::s3::bucket::placement::{PutPlacementInput, PutPlacementOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, State};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketPlacementRequest {
    /// The complete default set; an empty list clears it.
    pub policies: Vec<PolicyRefBody>,
    /// The generation the caller read, making the change a compare-and-set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct BucketPlacementResponse {
    pub bucket: String,
    pub policies: Vec<PolicyRefBody>,
    pub generation: u64,
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/placement",
    tag = "data/placement",
    summary = "Read a bucket's default placement policies",
    description = r#"Returns the placement policy references a bucket applies by default, with their generation.

**Authentication**: realm bearer token with READ on the realm-configuration path, or READ on
`/{realm_id}/g/{group}/admin` for the group that owns the bucket, because the default names policy
ids.

**Behavior**
- This is a node-local read of this node's bucket record. A bucket with the same name on another
  node is separate and keeps its own default.
- The `generation` is the counter every default change advances, and it is what a bulk run captures and
  what a compare-and-set update must present.
- A bucket that has never been given a default returns an empty list at its current generation."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface")),
    responses(
        (status = 200, description = "The default reference set and the generation it was written at", body = BucketPlacementResponse, example = json!({
            "bucket": "datasets",
            "policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                }
            ],
            "generation": 3
        })),
        (status = 403, description = "Token from another realm, or neither realm-configuration read nor admin read on the bucket's group", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_bucket_placement(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
) -> ServerResult<Json<BucketPlacementResponse>> {
    let info = bucket_info(&state, &bucket).await?;
    ensure_placement_read(&state, &auth, info.group_id).await?;
    let policies = named_refs(&state, auth.realm_id, info.placement_policies).await?;
    Ok(Json(BucketPlacementResponse {
        bucket,
        policies,
        generation: info.placement_policy_generation,
    }))
}

#[utoipa::path(
    put,
    path = "/data/buckets/{bucket}/placement",
    tag = "data/placement",
    summary = "Replace a bucket's default placement policies",
    description = r#"Replaces the placement policy references a bucket applies by default to newly minted versions.

**Authentication**: realm bearer token with WRITE on the realm-configuration path, or WRITE on
`/{realm_id}/g/{group}/admin` for the group that owns the bucket. Both are checked inside the
operation.

**Behavior**
- The submitted list replaces the whole default set; an empty list clears it.
- Every reference must be realm-wide or owned by the bucket's own group; a rule another group owns
  is refused whoever attaches it.
- Every reference is resolved and authenticated through the ordinary policy read before it can
  become a default, so one no holder can supply leaves the stored default untouched.
- A real change advances `placement_policy_generation` exactly once inside the same transaction;
  submitting the set that is already stored commits nothing and returns the current generation, so a
  replay cannot supersede a bulk run that captured the same references.
- Sending `expected_generation` makes the change a compare-and-set.
- The default governs versions minted after it: stored versions keep their own references until a
  successor is minted for them."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface")),
    request_body(content = BucketPlacementRequest, example = json!({
        "policies": [
            {
                "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
            }
        ],
        "expected_generation": 3
    })),
    responses(
        (status = 200, description = "The default reference set as stored, with the generation it now carries", body = BucketPlacementResponse, example = json!({
            "bucket": "datasets",
            "policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                }
            ],
            "generation": 4
        })),
        (status = 400, description = "Malformed body, a reference could not be parsed, the set is not a valid reference set, a referenced rule is owned by another group, or a placement rule refuses it under a fixed reason that names no policy, reference or node", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or neither realm-configuration write nor admin write on the bucket's group", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node", body = ErrorResponse),
        (status = 409, description = "The stored generation is not the expected one, or the counter is exhausted", body = ErrorResponse),
        (status = 503, description = "A referenced policy could not be authenticated; nothing was changed", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn put_bucket_placement(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<BucketPlacementRequest>,
) -> ServerResult<Json<BucketPlacementResponse>> {
    ensure_placement_writer(&state, &auth, &bucket).await?;
    let realm_id = auth.realm_id;
    let info = bucket_info(&state, &bucket).await?;
    let policies = refs_from(request.policies)?;
    let stored = drive(
        PutPlacementOperation::new(PutPlacementInput {
            bucket: bucket.clone(),
            group_id: info.group_id,
            policies,
            expected_generation: request.expected_generation,
            auth_context: auth,
            local_node_id: state.get_node_id(),
            now_ms: unix_timestamp_millis(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    let policies = named_refs(&state, realm_id, stored.policies).await?;
    Ok(Json(BucketPlacementResponse {
        bucket,
        policies,
        generation: stored.generation,
    }))
}

/// Bucket defaults name policy ids: a realm-configuration reader may see them,
/// and so may an administrator of the group that owns the bucket, who is also
/// the one allowed to change them.
async fn ensure_placement_read(
    state: &ServerState,
    auth: &AuthContext,
    group_id: aruna_core::types::GroupId,
) -> ServerResult<()> {
    let realm_reader = crate::auth::permission_granted(
        state,
        auth,
        aruna_core::structs::placement::policy::document::policy_admin_path(auth.realm_id),
        aruna_core::structs::identity::auth::Permission::READ,
    )
    .await?;
    if realm_reader {
        return Ok(());
    }
    crate::auth::ensure_permission(
        state,
        auth,
        aruna_core::structs::placement::policy::document::group_admin_path(auth.realm_id, group_id),
        aruna_core::structs::identity::auth::Permission::READ,
    )
    .await
}
