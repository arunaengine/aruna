//! Serves the placement policy publish, read and list routes and their wire types.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{CreatePolicyRequest, PolicyRefBody, PolicyResponse, policy_response};
use crate::auth::{RealmAuth, UnrestrictedAuth, ValidatedBearer};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::metadata::forwarded_auth_token;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::placement::policy::{PlacementPolicy, PlacementSelector};
use aruna_ops_identity::placement::policy::create::CreatePolicyConfig;
use aruna_ops_identity::placement::policy::forward::CreateRoutedOperation;
use aruna_ops_identity::placement::policy::read::{ReadPolicyConfig, ReadPolicyOperation};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::{Extension, Json};
use serde::Deserialize;
use std::sync::Arc;
use ulid::Ulid;
use utoipa::IntoParams;

#[utoipa::path(
    post,
    path = "/data/placement/policies",
    tag = "data/placement",
    summary = "Publish an immutable placement policy",
    description = r#"Publishes an immutable placement policy definition and returns the document holders serve.

**Authentication**: realm bearer token. A realm-wide rule (no `owner_group_id`) needs WRITE on the
realm-configuration path `/{realm_id}/admin/config`; a group-owned rule needs WRITE on
`/{realm_id}/g/{owner_group_id}/admin`. The check runs inside the operation before anything else is
read, and every verifier re-runs the same check against its own replicated view.

**Behavior**
- A definition is immutable: omitting `policy_id` mints one, and republishing an id with the same
  selectors returns the stored document unchanged. The owner is part of the definition, so binding
  a rule to a group mints a different digest and therefore a different reference.
- A group-owned rule may only be referenced by that group's own buckets and objects; a reference
  from another group's bucket is refused.
- The document is committed on a holder of the bucket its id resolves to; when this node holds none,
  the publication is forwarded to a current holder under the caller's own token, and that holder
  re-runs the same admin check, so a relay never becomes the author.
- The response carries the publisher, the authorizing user and the definition digest that every
  later reference must name."#,
    request_body(content = CreatePolicyRequest, example = json!({
        "name": "eu-residency",
        "owner_group_id": "01JMETADATA0123456789ABCDE",
        "allowed": [
            { "location": "eu-west" }
        ]
    })),
    responses(
        (status = 200, description = "The published document, or the identical one that already existed", body = PolicyResponse, example = json!({
            "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
            "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d",
            "name": "eu-residency",
            "owner_group_id": "01JMETADATA0123456789ABCDE",
            "allowed": [
                { "location": "eu-west" }
            ],
            "publisher": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
            "created_by": "01K2ZK4Q0X3D5M6P7R8S9T0V2A@0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
            "created_at_ms": 1755500000000u64
        })),
        (status = 400, description = "The definition is invalid, or an id, node id or digest could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, no WRITE on the realm-configuration path for a realm-wide rule, or no WRITE on the owning group's admin path for a group-owned one", body = ErrorResponse),
        (status = 409, description = "The policy id already carries a different definition, which is never replaced", body = ErrorResponse),
        (status = 503, description = "No holder could commit the publication; nothing was written", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_placement_policy(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Json(request): Json<CreatePolicyRequest>,
) -> ServerResult<Json<PolicyResponse>> {
    let policy_id = request
        .policy_id
        .map(|policy_id| Ulid::from_string(&policy_id).map_err(|_| ServerError::BadRequest))
        .transpose()?
        .unwrap_or_else(Ulid::generate);
    let allowed = request
        .allowed
        .into_iter()
        .map(TryInto::try_into)
        .collect::<ServerResult<Vec<PlacementSelector>>>()?;
    let mut policy = PlacementPolicy::new(policy_id, request.name, allowed)
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    let owner = (request.owner_group_id.as_deref())
        .map(|owner| Ulid::from_string(owner).map_err(|_| ServerError::BadRequest))
        .transpose()?;
    crate::features::require(&state, Feature::Placement, owner).await?;
    if let Some(owner) = owner {
        policy = policy
            .owned_by(owner)
            .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    }
    let config = CreatePolicyConfig {
        actor: Actor {
            node_id: state.get_node_id(),
            user_id: auth.user_id,
            realm_id: auth.realm_id,
        },
        auth_context: auth,
        policy,
        created_at_ms: unix_timestamp_millis(),
    };
    let ctx = state.get_ctx();
    let local = ctx.node_and_realm().map(|(node_id, _)| node_id);
    let create = CreateRoutedOperation::new(config, forwarded_auth_token(bearer_token)?, local);
    let document = aruna_runner::driver::drive(create, &ctx)
        .await
        .map_err(ServerError::from)?;
    Ok(Json(policy_response(&document)?))
}

#[utoipa::path(
    get,
    path = "/data/placement/policies/{policy_id}",
    tag = "data/placement",
    summary = "Read one placement policy by reference",
    description = r#"Returns one authenticated placement policy document named by its id and definition digest.

**Authentication**: realm bearer token without path restrictions; this is the one placement route
that needs no realm-configuration permission.

**Behavior**
- Both the id and the `digest` of the definition are required, because an id alone could be answered
  with other bytes.
- The document is read from this node when it holds a replica and otherwise fetched from the holders
  the policy id resolves to, and it is only returned after its original publication verified against
  this node's replicated realm view, so a relay cannot present itself as the author."#,
    params(
        ("policy_id" = String, Path, description = "ULID of the policy"),
        ("digest" = String, Query, description = "Lowercase hex of the 32-byte definition digest")
    ),
    responses(
        (status = 200, description = "The authenticated policy document", body = PolicyResponse, example = json!({
            "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
            "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d",
            "name": "eu-residency",
            "owner_group_id": "01JMETADATA0123456789ABCDE",
            "allowed": [
                { "location": "eu-west" }
            ],
            "publisher": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
            "created_by": "01K2ZK4Q0X3D5M6P7R8S9T0V2A@0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
            "created_at_ms": 1755500000000u64
        })),
        (status = 400, description = "The id or digest could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token is path-restricted or from another realm", body = ErrorResponse),
        (status = 404, description = "No holder has a policy with that id and digest; a mismatched digest is a 404 rather than a substituted rule", body = ErrorResponse),
        (status = 503, description = "No holder answered, or the publication could not be verified here; never a denial", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_placement_policy(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(policy_id): Path<String>,
    Query(query): Query<PolicyRefQuery>,
) -> ServerResult<Json<PolicyResponse>> {
    let policy_ref = PolicyRefBody {
        policy_id,
        digest: query.digest,
        name: None,
        owner_group_id: None,
    }
    .try_into()?;
    let (authentic, _) = drive(
        ReadPolicyOperation::new(ReadPolicyConfig {
            realm_id: auth.realm_id,
            policy_ref,
            local_node_id: state.get_node_id(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)?;
    Ok(Json(policy_response(&authentic.document)?))
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct PolicyRefQuery {
    /// Lowercase hex of the 32-byte definition digest.
    pub digest: String,
}
