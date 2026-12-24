//! Serves the placement diagnostics route and the quarantine resolution route.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, SCAN_DEFAULT_LIMIT, decode_cursor};
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::storage::blob::VersionKey;
use aruna_ops_identity::placement::policy::diagnostics::{
    DiagnosticsError, DiagnosticsInput, PolicyDiagnosticsOperation,
};
use aruna_ops_identity::placement::policy::quarantine::{
    QuarantineError, ResolveQuarantineConfig, ResolveQuarantineOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct DiagnosticsQuery {
    /// Opaque continuation returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page bound; the server default applies when omitted.
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CopyViolationBody {
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub state: String,
    pub policies: Vec<PolicyRefBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct DiagnosticsResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_location: Option<String>,
    pub policy_draining: bool,
    pub serving_blocked: bool,
    pub observed: usize,
    pub registered: usize,
    pub quarantined: usize,
    pub unresolved_departed: usize,
    pub violations: Vec<CopyViolationBody>,
    pub cache_entries: usize,
    pub cache_verified: usize,
    pub cache_unavailable: usize,
    pub cache_bytes: usize,
    pub cache_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub complete: bool,
}

#[utoipa::path(
    get,
    path = "/data/placement/diagnostics",
    tag = "data/placement",
    summary = "Inspect local policy enforcement, violations and cache coverage",
    description = r#"Reports this node's own placement subject, its policy violations and its policy cache figures.

**Authentication**: realm bearer token with READ on the realm-configuration path, checked inside the
operation.

**Behavior**
- Everything reported is an observation of this node's own rows: the placement subject it
  advertises, whether serving is currently blocked or the node is policy-draining, and a bounded
  page of its registered copies.
- A copy that is quarantined or was last seen on a departed node is listed as a violation with the
  references it was registered under; a serveable registration is counted but never listed, and
  being counted is no compliance claim.
- Cache figures are diagnostics only and never policy truth: a verified entry is a rule this node
  accepted and is never evicted, and a negative entry is an availability hint that expires.
- `complete` refers to this node's bounded copy iterator, and `cache_truncated` says the cache scan
  hit its own bound."#,
    params(DiagnosticsQuery),
    responses(
        (status = 200, description = "The responder-local enforcement, violation and cache page", body = DiagnosticsResponse, example = json!({
            "subject_generation": 5,
            "subject_location": "eu-west",
            "policy_draining": false,
            "serving_blocked": false,
            "observed": 128,
            "registered": 126,
            "quarantined": 2,
            "unresolved_departed": 0,
            "violations": [
                {
                    "bucket": "datasets",
                    "key": "raw/sample.fastq",
                    "version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V3B",
                    "state": "quarantined",
                    "policies": [
                        {
                            "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                            "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                        }
                    ]
                }
            ],
            "cache_entries": 12,
            "cache_verified": 11,
            "cache_unavailable": 1,
            "cache_bytes": 18432,
            "cache_truncated": false,
            "complete": true
        })),
        (status = 400, description = "The cursor or limit could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no READ on the realm-configuration path", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_placement_diagnostics(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<DiagnosticsQuery>,
) -> ServerResult<Json<DiagnosticsResponse>> {
    let report = drive(
        PolicyDiagnosticsOperation::new(DiagnosticsInput {
            auth_context: auth,
            start_after: decode_cursor(query.cursor)?,
            limit: query.limit.unwrap_or(SCAN_DEFAULT_LIMIT),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        DiagnosticsError::Unauthorized => ServerError::Forbidden,
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(Json(DiagnosticsResponse {
        subject_generation: report.subject.as_ref().map(|subject| subject.generation),
        subject_location: report
            .subject
            .as_ref()
            .map(|subject| subject.location.clone()),
        policy_draining: report.policy_draining,
        serving_blocked: report.serving_blocked,
        observed: report.observed,
        registered: report.registered,
        quarantined: report.quarantined,
        unresolved_departed: report.unresolved_departed,
        violations: report
            .violations
            .into_iter()
            .map(|violation| CopyViolationBody {
                bucket: violation.version.bucket.clone(),
                key: violation.version.key.clone(),
                version_id: violation.version.version_id.to_string(),
                state: match violation.state {
                    aruna_core::structs::storage::blob::ManagedCopyState::Registered => {
                        "registered".to_string()
                    }
                    aruna_core::structs::storage::blob::ManagedCopyState::Quarantined(_) => {
                        "quarantined".to_string()
                    }
                    aruna_core::structs::storage::blob::ManagedCopyState::UnresolvedDeparted => {
                        "unresolved_departed".to_string()
                    }
                },
                policies: violation.policies.into_iter().map(Into::into).collect(),
            })
            .collect(),
        cache_entries: report.cache.entries,
        cache_verified: report.cache.verified,
        cache_unavailable: report.cache.unavailable,
        cache_bytes: report.cache.bytes,
        cache_truncated: report.cache.truncated,
        cursor: report.cursor.map(hex::encode),
        complete: report.complete,
    }))
}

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
        (status = 400, description = "Malformed body, unknown `action`, a release without an exact version, or a version that could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no WRITE on the realm-configuration path", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn resolve_placement_quarantine(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    JsonBody(request): JsonBody<QuarantineResolveRequest>,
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
