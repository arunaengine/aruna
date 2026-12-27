//! Serves the object placement routes, which read a head's policies and mint a successor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    PolicyRefBody, blocked_reason, ensure_placement_writer, local_subject, named_refs, refs_from,
};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::routes::relay::{RestRead, holder_json, missed_json, query_path};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::storage::blob::CurrentVersionPointer;
use aruna_core::structs::storage::distribution::hint::mint_version;
use aruna_ops_data::s3::object::placement::{
    ObjectPlacementError, ObjectPlacementInput, ObjectPlacementOperation,
};
use aruna_ops_data::s3::policy::mutation::{PolicyMutationConfig, PolicyMutationOperation};
use aruna_ops_data::s3::policy::successor::SuccessorOutcome;
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;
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
        version: None,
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

#[utoipa::path(
    post,
    path = "/data/buckets/{bucket}/placement/objects",
    tag = "data/placement",
    summary = "Attach an exact policy set to one object",
    description = r#"Mints a successor version of one object that carries exactly the submitted placement references.

**Authentication**: realm bearer token with WRITE on the realm-configuration path, or WRITE on
`/{realm_id}/g/{group}/admin` for the group that owns the bucket. Both are checked inside the
operation.

**Behavior**
- This is an exact replacement, not a union: the successor carries exactly the submitted references,
  so an explicit mutation may tighten or relax.
- Every reference must be realm-wide or owned by the bucket's own group; a rule another group owns
  is refused whoever attaches it.
- `expected_version_id` and `expected_generation` come from
  `GET /data/buckets/{bucket}/placement/objects`.
- Nothing stored is rewritten; a new version is minted that carries the new references and the
  predecessor's bytes, and the predecessor keeps its own.
- The mutation advances the head only while it still is exactly `expected_version_id` at
  `expected_generation` and the bucket is still the same record; a concurrent write is a 409 and the
  caller replans from the new head.
- Repeating the same `mutation_id` with the same parameters returns the version the first attempt
  assigned, which is what makes a lost response safe; the same id with other parameters is a 409.
- A materialized object needs a verified local copy of its bytes on a destination the new references
  admit: without one the outcome is `blocked` with a reason and nothing was written, and compliant
  bytes have to be staged and registered first.
- A reference-only head mints a successor and registers no copy.
- In a distributed bucket the coordinator of the key's range mints the successor: another member
  relays the request there with the caller's bearer token."#,
    params(("bucket" = String, Path, description = "Bucket name as used by the S3 surface")),
    request_body(content = ObjectPlacementRequest, example = json!({
        "key": "raw/sample.fastq",
        "mutation_id": "01K2ZK4Q0X3D5M6P7R8S9T0V4C",
        "expected_version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V3B",
        "expected_generation": 7,
        "policies": [
            {
                "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
            }
        ]
    })),
    responses(
        (status = 200, description = "The minted, replayed or blocked outcome", body = ObjectPlacementResponse, example = json!({
            "outcome": "minted",
            "version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V5D",
            "materialized": true,
            "policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                }
            ]
        })),
        (status = 400, description = "Malformed body, an id, version id or reference could not be parsed, a referenced rule is owned by another group, or a placement rule refuses the destination under a fixed reason that names no policy, reference or node", body = ErrorResponse),
        (status = 403, description = "Token from another realm, neither realm-configuration write nor admin write on the bucket's group, or the new version would exceed the group's storage quota (`quota_exceeded`)", body = ErrorResponse),
        (status = 404, description = "No such bucket, or the expected head version no longer exists", body = ErrorResponse),
        (status = 409, description = "The head moved, the bucket changed, the mutation id was reused with other parameters, or the assigned version id is taken", body = ErrorResponse),
        (status = 503, description = "A referenced policy could not be authenticated, this node advertises no placement subject or is not admitting governed data, its subject moved during the mutation, a permanent deletion suspends the bucket's writes, the key's range moves to another node, or the usage is being counted anew; nothing was written and the call may be retried", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn mint_object_placement(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<crate::auth::ValidatedBearer>>,
    headers: axum::http::HeaderMap,
    Path(bucket): Path<String>,
    JsonBody(request): JsonBody<ObjectPlacementRequest>,
) -> ServerResult<Json<ObjectPlacementResponse>> {
    ensure_placement_writer(&state, &auth, &bucket).await?;
    crate::routes::iceberg::refuse_table(&state, &bucket).await?;
    let realm_id = auth.realm_id;
    let info = bucket_info(&state, &bucket).await?;
    // In a distributed bucket the coordinator of the key's range mints the successor.
    let forward = crate::routes::relay::rest_target(&state, &info, &request.key, &headers);
    if let Some(forward) = forward.await? {
        let path = format!("/data/buckets/{bucket}/placement/objects");
        let relayed =
            crate::routes::relay::relay_json(&state, &forward, &path, bearer.as_ref(), &request);
        return Ok(Json(relayed.await?.1));
    }
    let subject = local_subject(&state, auth.realm_id).await?;
    let mutation_id =
        Ulid::from_string(&request.mutation_id).map_err(|_| ServerError::BadRequest)?;
    let expected_version_id =
        Ulid::from_string(&request.expected_version_id).map_err(|_| ServerError::BadRequest)?;
    // A distributed bucket's successor id carries its set hint.
    let hint = info.distribution.as_ref().map(|binding| binding.hint());
    let outcome = drive(
        PolicyMutationOperation::new_with_version(
            PolicyMutationConfig {
                context: aruna_core::blob_records::HeadAliasContext::new(
                    auth.realm_id,
                    info.group_id,
                    state.get_node_id(),
                    bucket,
                    request.key,
                ),
                auth_context: auth,
                mutation_id,
                expected_head: CurrentVersionPointer::new_with_generation(
                    expected_version_id,
                    request.expected_generation,
                ),
                bucket_identity: info.identity(),
                target_refs: refs_from(request.policies)?,
                subject,
                created_at: SystemTime::now(),
                now_ms: unix_timestamp_millis(),
            },
            mint_version(Ulid::generate(), hint),
        ),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    let mut response = mutation_response(&outcome);
    response.policies = named_refs(&state, realm_id, outcome.refs()).await?;
    Ok(Json(response))
}

/// Everything but the refs, which the caller resolves names for.
fn mutation_response(outcome: &SuccessorOutcome) -> ObjectPlacementResponse {
    let (outcome, version_id, materialized, blocked_reason) = match outcome {
        SuccessorOutcome::Minted {
            version_id,
            materialized,
            ..
        } => ("minted", Some(*version_id), Some(*materialized), None),
        SuccessorOutcome::Replayed {
            version_id,
            materialized,
            ..
        } => ("replayed", Some(*version_id), Some(*materialized), None),
        SuccessorOutcome::Blocked(reason) => ("blocked", None, None, Some(blocked_reason(*reason))),
    };
    ObjectPlacementResponse {
        outcome: outcome.to_string(),
        version_id: version_id.map(|version_id| version_id.to_string()),
        materialized,
        blocked_reason,
        policies: Vec::new(),
    }
}
