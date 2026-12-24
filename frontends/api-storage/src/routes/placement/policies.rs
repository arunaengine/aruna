//! Serves the placement policy publish, read and list routes and their wire types.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, decode_cursor};
use crate::auth::{RealmAuth, UnrestrictedAuth, ValidatedBearer};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::metadata::forwarded_auth_token;
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::placement::policy::document::PlacementPolicyDocument;
use aruna_core::structs::placement::policy::{PlacementPolicy, PlacementSelector};
use aruna_core::structs::placement::record::LabelMatch;
use aruna_ops_identity::placement::policy::create::CreatePolicyConfig;
use aruna_ops_identity::placement::policy::forward::CreateRoutedOperation;
use aruna_ops_identity::placement::policy::list::{
    ListPoliciesError, ListPoliciesInput, ListPoliciesOperation, POLICY_LIST_DEFAULT,
};
use aruna_ops_identity::placement::policy::read::{ReadPolicyConfig, ReadPolicyOperation};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct LabelMatchBody {
    pub key: String,
    pub value: String,
}

/// Fields inside one selector are ANDed; selectors are ORed.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SelectorBody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default)]
    pub labels: Vec<LabelMatchBody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CreatePolicyRequest {
    /// Optional caller-chosen id, so a retried publication is idempotent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_id: Option<String>,
    pub name: String,
    /// Group that owns the rule; omitted or null publishes a realm-wide rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_group_id: Option<String>,
    pub allowed: Vec<SelectorBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct PolicyResponse {
    pub policy_id: String,
    pub digest: String,
    pub name: String,
    /// Group that owns the rule; null is realm-wide.
    pub owner_group_id: Option<String>,
    pub allowed: Vec<SelectorBody>,
    /// The node that published the definition under realm-admin authority.
    pub publisher: String,
    pub created_by: String,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct PolicyListQuery {
    /// Lists the realm-wide rules plus this group's own, readable by that
    /// group's administrators. Omitted, the page needs realm-configuration
    /// read and carries every rule this node holds.
    #[serde(default)]
    pub group_id: Option<String>,
    /// Opaque continuation returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page bound; the server default applies when omitted.
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct PolicyListResponse {
    /// Ascending by policy id.
    pub policies: Vec<PolicyResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// True only when this responder's bounded iterator was exhausted.
    pub complete: bool,
}

impl TryFrom<SelectorBody> for PlacementSelector {
    type Error = ServerError;

    fn try_from(value: SelectorBody) -> Result<Self, Self::Error> {
        let node_id = value
            .node_id
            .map(|node_id| {
                aruna_core::id::NodeId::from_str(&node_id).map_err(|_| ServerError::BadRequest)
            })
            .transpose()?;
        Ok(Self {
            node_id,
            location: value.location,
            labels: value
                .labels
                .into_iter()
                .map(|label| LabelMatch {
                    key: label.key,
                    value: label.value,
                })
                .collect(),
            executor_kind: value.executor_kind,
        })
    }
}

impl From<PlacementSelector> for SelectorBody {
    fn from(value: PlacementSelector) -> Self {
        Self {
            node_id: value.node_id.map(|node_id| node_id.to_string()),
            location: value.location,
            labels: value
                .labels
                .into_iter()
                .map(|label| LabelMatchBody {
                    key: label.key,
                    value: label.value,
                })
                .collect(),
            executor_kind: value.executor_kind,
        }
    }
}

#[utoipa::path(
    post,
    path = "/data/placement/policies",
    tag = "data/placement",
    summary = "Publish an immutable placement policy",
    description = r#"Publishes an immutable placement policy definition and returns the document holders serve.

**Authentication**: realm bearer token. A realm-wide rule (no `owner_group_id`) needs WRITE on the
realm-configuration path `/{realm_id}/admin/config`; a group-owned rule needs WRITE on
`/{realm_id}/g/{owner_group_id}/admin`. The check runs inside the operation before anything else is
read, and every node re-runs the same check against its own replicated view when it first accepts
the rule.

**Behavior**
- A definition is immutable: omitting `policy_id` mints one, and republishing an id with the same
  selectors returns the stored document unchanged. The owner is part of the definition, so binding
  a rule to a group mints a different digest and therefore a different reference.
- A rule that a node has accepted stays valid there when its author later loses that right or its
  publisher leaves the realm. A node that receives the rule only after that refuses it.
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
        (status = 400, description = "Malformed body, the definition is invalid, or an id, node id or digest could not be parsed", body = ErrorResponse),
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
    JsonBody(request): JsonBody<CreatePolicyRequest>,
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
- The document is read from this node when it holds a replica or accepted the rule before, and
  otherwise fetched from the holders the policy id resolves to. It is only returned after the
  signature of its original publication verified, a fetched one also against this node's replicated
  realm view, so a relay cannot present itself as the author."#,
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

#[utoipa::path(
    get,
    path = "/data/placement/policies",
    tag = "data/placement",
    summary = "List the placement policies this responder holds",
    description = r#"Returns one bounded page of the placement policy documents this node holds.

**Authentication**: realm bearer token. Without `group_id` the caller needs READ on the
realm-configuration path and sees every rule this node holds; with it the caller needs READ on
`/{realm_id}/g/{group_id}/admin` and the page holds the realm-wide rules plus that group's own.
The check runs inside the operation, so the listing is no existence oracle.

**Behavior**
- Policy documents replicate only to the holders their id resolves to, so a page names what this
  node stores rather than a realm-wide catalog.
- `complete` means this node's own bounded iterator was exhausted in the pass.
- Policies are ordered by ascending policy id; `next_cursor` continues after the last one returned.

**Limits**
- `limit` defaults to 50 and is capped at 200."#,
    params(PolicyListQuery),
    responses(
        (status = 200, description = "One bounded page of policies this node holds", body = PolicyListResponse, example = json!({
            "policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d",
                    "name": "eu-residency",
                    "owner_group_id": null,
                    "allowed": [
                        { "location": "eu-west" }
                    ],
                    "publisher": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
                    "created_by": "01K2ZK4Q0X3D5M6P7R8S9T0V2A@0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
                    "created_at_ms": 1755500000000u64
                }
            ],
            "next_cursor": "0197d0b41c1e3d5a6b7c8d9e0f1a2b3c",
            "complete": false
        })),
        (status = 400, description = "The cursor or limit could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no READ on the path the query names", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_placement_policies(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<PolicyListQuery>,
) -> ServerResult<Json<PolicyListResponse>> {
    let page = drive(
        ListPoliciesOperation::new(ListPoliciesInput {
            auth_context: auth,
            group_id: query
                .group_id
                .as_deref()
                .map(Ulid::from_string)
                .transpose()
                .map_err(|_| ServerError::BadRequest)?,
            start_after: decode_cursor(query.cursor)?,
            limit: query.limit.unwrap_or(POLICY_LIST_DEFAULT),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        ListPoliciesError::Unauthorized => ServerError::Forbidden,
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(Json(PolicyListResponse {
        policies: page
            .policies
            .iter()
            .map(policy_response)
            .collect::<ServerResult<Vec<_>>>()?,
        next_cursor: page.cursor.map(hex::encode),
        complete: page.complete,
    }))
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct PolicyRefQuery {
    /// Lowercase hex of the 32-byte definition digest.
    pub digest: String,
}

fn policy_response(document: &PlacementPolicyDocument) -> ServerResult<PolicyResponse> {
    let policy_ref = document
        .policy_ref()
        .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok(PolicyResponse {
        policy_id: policy_ref.policy_id.to_string(),
        digest: hex::encode(policy_ref.digest),
        name: document.policy.name.clone(),
        owner_group_id: document
            .policy
            .owner_group_id
            .map(|group_id| group_id.to_string()),
        allowed: document
            .policy
            .allowed
            .iter()
            .cloned()
            .map(Into::into)
            .collect(),
        publisher: document.publication.publisher.to_string(),
        created_by: document.publication.created_by.to_string(),
        created_at_ms: document.publication.created_at_ms,
    })
}
