//! Serves the object placement routes, which read a head's policies and mint a successor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, named_refs};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::relay::{RestRead, holder_json, missed_json, query_path};
use crate::server::state::ServerState;
use aruna_ops_data::s3::object::placement::{
    ObjectPlacementError, ObjectPlacementInput, ObjectPlacementOperation,
};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct ObjectPlacementQuery {
    /// Object key within the bucket, without a leading slash.
    pub key: String,
}

/// What the object's current head carries, and the generation an exact-set
/// mutation has to present.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ObjectPlacementView {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub generation: u64,
    pub policies: Vec<PolicyRefBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ObjectPlacementRequest {
    pub key: String,
    /// Replay key of this mutation.
    pub mutation_id: String,
    pub expected_version_id: String,
    pub expected_generation: u64,
    /// The exact refs the successor carries; this is a replacement, not a union.
    pub policies: Vec<PolicyRefBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct ObjectPlacementResponse {
    /// `minted`, `replayed` or `blocked`.
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialized: Option<bool>,
    /// Why nothing was written, for a blocked outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    pub policies: Vec<PolicyRefBody>,
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/placement/objects",
    tag = "data/placement",
    summary = "Read the placement rules one object's head carries",
    description = r#"Returns the placement references the object's current version carries, with the generation an exact-set change has to present.

**Authentication**: realm bearer token with READ on the object.

**Behavior**
- This is a node-local read of the head this node stores: a version written on another node is
  reported only once it has arrived here. A member of a distributed bucket that keeps no records
  of the key's range relays the call to a holder with the caller's token.
- `generation` is the head pointer's counter, which `POST /data/buckets/{bucket}/placement/objects`
  takes as `expected_generation`; `version_id` is what it takes as `expected_version_id`.
- Every reference carries the `name` and `owner_group_id` this node resolved for its id, and null
  for both when it holds no such rule.
- An object with no references is governed by nothing and returns an empty list."#,
    params(
        ("bucket" = String, Path, description = "Bucket name as used by the S3 surface"),
        ObjectPlacementQuery
    ),
    responses(
        (status = 200, description = "The references the current head carries", body = ObjectPlacementView, example = json!({
            "bucket": "datasets",
            "key": "raw/sample.fastq",
            "version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V3B",
            "generation": 7,
            "policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d",
                    "name": "eu-residency",
                    "owner_group_id": null
                }
            ]
        })),
        (status = 403, description = "Token from another realm, or no READ on the object", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node, or the key has no current version here", body = ErrorResponse),
        (status = 503, description = "No holder of the key's range answered", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_object_placement(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    headers: axum::http::HeaderMap,
    Path(bucket): Path<String>,
    Query(query): Query<ObjectPlacementQuery>,
) -> ServerResult<Json<ObjectPlacementView>> {
    let info = bucket_info(&state, &bucket).await?;
    crate::auth::ensure_permission(
        &state,
        &auth,
        aruna_core::structs::storage::blob::object_permission_path(
            auth.realm_id,
            info.group_id,
            state.get_node_id(),
            &bucket,
            &query.key,
        ),
        aruna_core::structs::identity::auth::Permission::READ,
    )
    .await?;
    let route = format!("/data/buckets/{bucket}/placement/objects");
    let path = query_path(&route, &[("key", &query.key)]);
    let read = RestRead {
        info: &info,
        key: &query.key,
        headers: &headers,
        path: &path,
        bearer: bearer.as_ref(),
    };
    if let Some(answer) = holder_json(&state, &read).await? {
        return Ok(Json(answer));
    }
    let placement = drive(
        ObjectPlacementOperation::new(ObjectPlacementInput {
            bucket: bucket.clone(),
            key: query.key.clone(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        ObjectPlacementError::NoSuchKey => ServerError::NotFound,
        other => ServerError::InternalError(other.into()),
    });
    if matches!(placement, Err(ServerError::NotFound))
        && let Some(answer) = missed_json(&state, &read).await?
    {
        return Ok(Json(answer));
    }
    let placement = placement?;
    let policies = named_refs(&state, auth.realm_id, placement.policies).await?;
    Ok(Json(ObjectPlacementView {
        bucket,
        key: query.key,
        version_id: placement.version_id.to_string(),
        generation: placement.generation,
        policies,
    }))
}
