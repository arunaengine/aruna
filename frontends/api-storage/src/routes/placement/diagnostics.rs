//! Serves the placement diagnostics route and the quarantine resolution route.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, SCAN_DEFAULT_LIMIT, decode_cursor};
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;
use aruna_ops_identity::placement::policy::diagnostics::{
    DiagnosticsError, DiagnosticsInput, PolicyDiagnosticsOperation,
};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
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
- Cache figures are diagnostics only and never policy truth: an evicted entry only costs a refetch,
  and a negative entry is an availability hint that expires.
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
