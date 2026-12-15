//! Serves the placement policy routes for publishing, bucket defaults, objects and runs.
//! They need realm bearer auth, so policy identifiers stay away from public S3 callers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod buckets;
mod coordinators;
mod count;
mod coverage;
mod diagnostics;
mod objects;
mod policies;
mod runs;

pub use self::buckets::{
    BucketPlacementRequest, BucketPlacementResponse, get_bucket_placement, put_bucket_placement,
};
pub use self::coverage::{
    CoverageGapBody, CoverageQuery, CoverageResponse, get_placement_coverage,
};
pub use self::diagnostics::{
    CopyViolationBody, DiagnosticsQuery, DiagnosticsResponse, get_placement_diagnostics,
};
pub use self::objects::{
    ObjectPlacementQuery, ObjectPlacementRequest, ObjectPlacementResponse, ObjectPlacementView,
    get_object_placement, mint_object_placement,
};
pub use self::policies::{
    CreatePolicyRequest, LabelMatchBody, PolicyListQuery, PolicyListResponse, PolicyRefQuery,
    PolicyResponse, SelectorBody, create_placement_policy, get_placement_policy,
    list_placement_policies,
};
pub use self::runs::{BlockedGapBody, BulkRunRequest, BulkRunResponse, run_bucket_placement};
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::placement::policy::attachment::PolicyBlockedReason;
use aruna_core::structs::storage::blob::VersionKey;
use aruna_ops_identity::placement::policy::gate::GateOperation;
use aruna_ops_identity::placement::policy::names::PolicyNamesOperation;
use aruna_ops_identity::placement::policy::quarantine::{
    QuarantineError, ResolveQuarantineConfig, ResolveQuarantineOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use ulid::Ulid;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(
            policies::create_placement_policy,
            policies::list_placement_policies
        ))
        .routes(routes!(policies::get_placement_policy))
        .routes(routes!(diagnostics::get_placement_diagnostics))
        .routes(routes!(
            buckets::get_bucket_placement,
            buckets::put_bucket_placement
        ))
        .routes(routes!(
            objects::get_object_placement,
            objects::mint_object_placement
        ))
        .routes(routes!(runs::run_bucket_placement))
        .routes(routes!(coverage::get_placement_coverage))
        .routes(routes!(
            count::get_coverage_count,
            count::start_coverage_count
        ))
        .routes(routes!(resolve_placement_quarantine))
}

/// Identifies an immutable policy by identifier and definition digest.
/// Resolved `name` and `owner_group_id` are null when this node lacks the rule.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct PolicyRefBody {
    pub policy_id: String,
    /// Lowercase hex of the 32-byte definition digest.
    pub digest: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub owner_group_id: Option<String>,
}

impl TryFrom<PolicyRefBody> for PlacementPolicyRef {
    type Error = ServerError;

    fn try_from(value: PolicyRefBody) -> Result<Self, Self::Error> {
        let policy_id = Ulid::from_string(&value.policy_id).map_err(|_| ServerError::BadRequest)?;
        let mut digest = [0u8; 32];
        hex::decode_to_slice(value.digest.as_bytes(), &mut digest)
            .map_err(|_| ServerError::BadRequest)?;
        Ok(Self { policy_id, digest })
    }
}

impl From<PlacementPolicyRef> for PolicyRefBody {
    fn from(value: PlacementPolicyRef) -> Self {
        Self {
            policy_id: value.policy_id.to_string(),
            digest: hex::encode(value.digest),
            name: None,
            owner_group_id: None,
        }
    }
}

fn blocked_reason(reason: PolicyBlockedReason) -> String {
    match reason {
        PolicyBlockedReason::SourceUnavailable => "source_unavailable",
        PolicyBlockedReason::DestinationDenied => "destination_denied",
        PolicyBlockedReason::PolicyUnresolved => "policy_unresolved",
    }
    .to_string()
}

/// Page size a scan uses when the caller names none.
const SCAN_DEFAULT_LIMIT: usize = 128;

/// One quarantined copy an operator decides about, named exactly.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct QuarantineResolveRequest {
    /// `revalidate` re-evaluates every local copy against the current subject;
    /// `release` first drops the local registrations of the named version.
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct QuarantineResolveResponse {
    pub released: bool,
    pub scanned: usize,
    pub restored: usize,
    pub quarantined: usize,
    /// True once nothing quarantined remains: this node admits and serves
    /// governed data again.
    pub cleared: bool,
}

#[utoipa::path(
    post,
    path = "/data/placement/quarantine",
    tag = "data/placement",
    summary = "Resolve the quarantined copies that block governed admission",
    description = r#"Revalidates or releases the quarantined copies that keep this node from admitting governed data.

**Authentication**: realm bearer token with WRITE on the realm-configuration path, checked inside
the operation.

**Behavior**
- While any copy stays quarantined this node serves no governed data and admits no new governed
  work, including new execution targets; this route is how an operator ends that state.
- List the quarantined copies with `GET /data/placement/diagnostics` first: each violation names the
  exact bucket, key and version to act on.
- `revalidate` re-evaluates every local registration against the subject this node advertises now,
  restoring the ones that comply again.
- `release` additionally drops every local registration of the one named version first, which makes
  that version locally unavailable rather than serveable and never deletes data on another node.
- The block ends only when the walk finds nothing quarantined, which the response reports as
  `cleared`; a still-quarantined copy leaves the node draining, which is the safe state, not an
  error.

**Limits** (all refused with 400)
- A release needs `bucket`, `key` and `version_id`.
- Sending them with `revalidate` is refused, so an accidental release is impossible."#,
    request_body(
        content = QuarantineResolveRequest,
        description = "The decision plus, for a release, the exact version it applies to",
        example = json!({
            "action": "release",
            "bucket": "datasets",
            "key": "raw/sample.fastq",
            "version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V3B"
        })
    ),
    responses(
        (status = 200, description = "What the walk decided, and whether governed admission is open again", body = QuarantineResolveResponse, example = json!({
            "released": true,
            "scanned": 128,
            "restored": 127,
            "quarantined": 0,
            "cleared": true
        })),
        (status = 400, description = "Unknown `action`, a release without an exact version, or a version that could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no WRITE on the realm-configuration path", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn resolve_placement_quarantine(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Json(request): Json<QuarantineResolveRequest>,
) -> ServerResult<Json<QuarantineResolveResponse>> {
    let release = quarantine_release(&request)?;
    let resolution = drive(
        ResolveQuarantineOperation::new(ResolveQuarantineConfig {
            auth_context: auth.clone(),
            realm_id: auth.realm_id,
            release,
            now_ms: unix_timestamp_millis(),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        QuarantineError::Unauthorized => ServerError::Forbidden,
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(Json(QuarantineResolveResponse {
        released: resolution.released,
        scanned: resolution.scanned,
        restored: resolution.restored,
        quarantined: resolution.quarantined,
        cleared: resolution.cleared,
    }))
}

/// The version a release names, or `None` for a plain revalidation. A version
/// sent with `revalidate` is refused rather than silently ignored.
fn quarantine_release(request: &QuarantineResolveRequest) -> ServerResult<Option<VersionKey>> {
    let named = request.bucket.is_some() || request.key.is_some() || request.version_id.is_some();
    match request.action.as_str() {
        "revalidate" if !named => Ok(None),
        "release" => {
            let (Some(bucket), Some(key), Some(version_id)) = (
                request.bucket.as_deref(),
                request.key.as_deref(),
                request.version_id.as_deref(),
            ) else {
                return Err(ServerError::BadRequestReason(
                    "a release names an exact bucket, key and version_id".to_string(),
                ));
            };
            let version_id = Ulid::from_string(version_id).map_err(|_| ServerError::BadRequest)?;
            Ok(Some(VersionKey::new(bucket, key, version_id)))
        }
        _ => Err(ServerError::BadRequestReason(
            "action must be revalidate or release".to_string(),
        )),
    }
}

/// Joins refs with what this node holds for them. An id this node does not
/// hold stays a plain reference rather than failing the response.
async fn named_refs(
    state: &ServerState,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    refs: Vec<PlacementPolicyRef>,
) -> ServerResult<Vec<PolicyRefBody>> {
    let names = drive(PolicyNamesOperation::new(realm_id, &refs), &state.get_ctx())
        .await
        .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok(refs
        .into_iter()
        .map(|policy_ref| {
            let named = names.get(&policy_ref.policy_id);
            PolicyRefBody {
                name: named.map(|named| named.name.clone()),
                owner_group_id: named
                    .and_then(|named| named.owner_group_id)
                    .map(|group_id| group_id.to_string()),
                ..PolicyRefBody::from(policy_ref)
            }
        })
        .collect())
}

fn refs_from(policies: Vec<PolicyRefBody>) -> ServerResult<Vec<PlacementPolicyRef>> {
    policies.into_iter().map(TryInto::try_into).collect()
}

fn decode_cursor(cursor: Option<String>) -> ServerResult<Option<aruna_core::types::Key>> {
    cursor
        .map(|cursor| {
            hex::decode(cursor)
                .map(Into::into)
                .map_err(|_| ServerError::BadRequest)
        })
        .transpose()
}

/// Requires this node to advertise the subject and accept new governed work.
/// Realm configuration writers and bucket-group admins may change placement.
async fn ensure_placement_writer(
    state: &ServerState,
    auth: &AuthContext,
    bucket: &str,
) -> ServerResult<()> {
    let realm_id = auth.realm_id;
    let config_admin =
        aruna_core::structs::placement::policy::document::policy_admin_path(realm_id);
    if crate::auth::permission_granted(
        state,
        auth,
        config_admin.clone(),
        aruna_core::structs::identity::auth::Permission::WRITE,
    )
    .await?
    {
        return Ok(());
    }
    let path = match crate::lookup::get_bucket_group(state, bucket).await? {
        Some(group_id) => {
            aruna_core::structs::placement::policy::document::group_admin_path(realm_id, group_id)
        }
        None => config_admin,
    };
    crate::auth::ensure_permission(
        state,
        auth,
        path,
        aruna_core::structs::identity::auth::Permission::WRITE,
    )
    .await
}

async fn local_subject(
    state: &ServerState,
    realm_id: aruna_core::structs::identity::realm::RealmId,
) -> ServerResult<aruna_core::structs::placement::policy::PlacementSubject> {
    let gate = drive(
        GateOperation::new(realm_id, unix_timestamp_millis()),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?
    .ok_or_else(|| ServerError::ServiceUnavailableReason("no_placement_subject".to_string()))?;
    if !gate.admitting {
        return Err(ServerError::ServiceUnavailableReason(
            "placement_admission_stopped".to_string(),
        ));
    }
    Ok(gate.subject)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "routes_tests.rs"]
mod test_routes;
