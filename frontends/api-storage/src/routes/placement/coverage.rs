//! Serves the placement coverage report of how far local heads carry the bucket default.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{PolicyRefBody, SCAN_DEFAULT_LIMIT, coordinators, decode_cursor};
use crate::auth::{RealmAuth, ValidatedBearer};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_data::s3::policy::coverage::{
    CoverageError, CoverageInput, CoverageScope, PolicyCoverageOperation,
};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct CoverageQuery {
    /// `current` (default) or `historical`.
    #[serde(default)]
    pub scope: Option<String>,
    /// Opaque continuation returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page bound; the server default applies when omitted.
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CoverageGapBody {
    pub key: String,
    pub version_id: String,
    /// `missing` or `partial`.
    pub attachment: String,
    /// `registered`, `quarantined`, `absent` or `reference_only`; absent in the
    /// historical scope, where local copy state is not the subject.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct CoverageResponse {
    pub bucket: String,
    pub scope: String,
    pub generation: u64,
    pub target_policies: Vec<PolicyRefBody>,
    pub observed: usize,
    pub deleted: usize,
    pub gaps: Vec<CoverageGapBody>,
    pub registered: usize,
    pub quarantined: usize,
    pub absent: usize,
    pub reference_only: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub complete: bool,
    /// What this report deliberately does not claim.
    pub limits: Vec<String>,
    /// Coordinators of a distributed bucket that did not report; the cursor asks them again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreached: Vec<String>,
}

#[utoipa::path(
    get,
    path = "/data/buckets/{bucket}/placement/coverage",
    tag = "data/placement",
    summary = "Report responder-local coverage of the bucket default",
    description = r#"Reports how far this responder's own stored objects carry the bucket's default placement references.

**Authentication**: realm bearer token with READ on the realm-configuration path, checked inside the
operation.

**Behavior**
- The report names the exact default reference set and generation it compared against, and covers
  only what this responder stores: `complete` means its own bounded iterator was exhausted, and the
  `limits` list states what the report deliberately does not claim.
- Attachment gaps and local copy state are separate answers: an object can carry every reference and
  still have no serveable copy here, so zero gaps never implies that every registered copy complies.
- Scope `current` walks current heads; scope `historical` reports versions that are no longer the
  head and lack the default, which is diagnostic only, because minting successors never rewrites
  their immutable references.
- Reference-only heads are labelled rather than omitted.
- In a distributed bucket each coordinator reports only the ranges it writes, a range fenced for a
  transfer by its former coordinator until the next one takes over, so every key counts once. This
  node asks every coordinator with the caller's bearer token and joins their pages: counts and gaps
  add up, the cursor holds each coordinator's position, `complete` means every coordinator's scan
  ended, and `unreached` names coordinators that did not report and are asked again next time.
  When no pending coordinator answers, the call fails with 503."#,
    params(
        ("bucket" = String, Path, description = "Bucket name as used by the S3 surface"),
        CoverageQuery
    ),
    responses(
        (status = 200, description = "The bounded, responder-local coverage page", body = CoverageResponse, example = json!({
            "bucket": "datasets",
            "scope": "current",
            "generation": 3,
            "target_policies": [
                {
                    "policy_id": "01K2ZK4Q0X3D5M6P7R8S9T0V1W",
                    "digest": "9d3b0c1a2e4f5a6b7c8d9e0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
                }
            ],
            "observed": 64,
            "deleted": 2,
            "gaps": [
                {
                    "key": "raw/sample.fastq",
                    "version_id": "01K2ZK4Q0X3D5M6P7R8S9T0V3B",
                    "attachment": "missing",
                    "copy": "registered"
                }
            ],
            "registered": 60,
            "quarantined": 1,
            "absent": 1,
            "reference_only": 2,
            "complete": true,
            "limits": [
                "responder_local",
                "historical_excluded"
            ]
        })),
        (status = 400, description = "The scope, cursor or limit could not be parsed", body = ErrorResponse),
        (status = 403, description = "Token from another realm, or no READ on the realm-configuration path", body = ErrorResponse),
        (status = 404, description = "No bucket of that name is known to this node", body = ErrorResponse),
        (status = 503, description = "A distributed bucket: no pending coordinator answered, or this node has no record of the set yet", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_placement_coverage(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer): Extension<Option<ValidatedBearer>>,
    Path(bucket): Path<String>,
    headers: axum::http::HeaderMap,
    Query(query): Query<CoverageQuery>,
) -> ServerResult<Json<CoverageResponse>> {
    // Checked before the bucket is read, so a refused caller cannot tell which buckets exist.
    crate::auth::ensure_permission(
        &state,
        &auth,
        aruna_core::structs::placement::policy::document::policy_admin_path(auth.realm_id),
        aruna_core::structs::identity::auth::Permission::READ,
    )
    .await?;
    let info = bucket_info(&state, &bucket).await?;
    crate::routes::relay::relayed_set(&info, &headers)?;
    let relayed = headers.contains_key(crate::routes::management_relay::RELAY_HOP_HEADER);
    let answer = match info.distribution.as_ref().filter(|_| !relayed) {
        Some(binding) => {
            let local = async |cursor| coverage_here(&state, auth, &bucket, &query, cursor).await;
            coordinators::coverage_spread(&state, &bucket, binding, bearer.as_ref(), &query, local)
                .await?
        }
        None => coverage_here(&state, auth, &bucket, &query, query.cursor.clone()).await?,
    };
    Ok(Json(answer))
}

/// One coverage page of this node's own heads; in a distributed bucket of its own ranges.
async fn coverage_here(
    state: &ServerState,
    auth: AuthContext,
    bucket: &str,
    query: &CoverageQuery,
    cursor: Option<String>,
) -> ServerResult<CoverageResponse> {
    let bucket = bucket.to_string();
    let scope = match query.scope.as_deref() {
        None | Some("current") => CoverageScope::CurrentHeads,
        Some("historical") => CoverageScope::Historical,
        Some(_) => return Err(ServerError::BadRequest),
    };
    let report = drive(
        PolicyCoverageOperation::new(CoverageInput {
            bucket: bucket.clone(),
            scope,
            start_after: decode_cursor(cursor)?,
            limit: query.limit.unwrap_or(SCAN_DEFAULT_LIMIT),
            auth_context: Some(auth),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| match error {
        CoverageError::Unauthorized => ServerError::Forbidden,
        CoverageError::NoSuchBucket => ServerError::NotFound,
        CoverageError::Distribution(error) => ServerError::from(error),
        other => ServerError::InternalError(other.into()),
    })?;
    Ok(coverage_response(bucket, report))
}

fn coverage_response(
    bucket: String,
    report: aruna_ops_data::s3::policy::coverage::CoverageReport,
) -> CoverageResponse {
    use aruna_ops_data::s3::policy::coverage::{AttachmentGap, CopyState, CoverageLimit};
    CoverageResponse {
        bucket,
        scope: match report.scope {
            CoverageScope::CurrentHeads => "current".to_string(),
            CoverageScope::Historical => "historical".to_string(),
        },
        generation: report.generation,
        target_policies: report.target_refs.into_iter().map(Into::into).collect(),
        observed: report.observed,
        deleted: report.deleted,
        gaps: report
            .gaps
            .into_iter()
            .map(|gap| CoverageGapBody {
                key: gap.key,
                version_id: gap.version_id.to_string(),
                attachment: match gap.attachment {
                    AttachmentGap::Missing => "missing".to_string(),
                    AttachmentGap::Partial => "partial".to_string(),
                },
                copy: gap.copy.map(|copy| {
                    match copy {
                        CopyState::Registered => "registered",
                        CopyState::Quarantined => "quarantined",
                        CopyState::Absent => "absent",
                        CopyState::ReferenceOnly => "reference_only",
                    }
                    .to_string()
                }),
            })
            .collect(),
        registered: report.copies.registered,
        quarantined: report.copies.quarantined,
        absent: report.copies.absent,
        reference_only: report.copies.reference_only,
        cursor: report.cursor.map(hex::encode),
        complete: report.complete,
        limits: report
            .limits
            .into_iter()
            .map(|limit| {
                match limit {
                    CoverageLimit::ResponderLocal => "responder_local",
                    CoverageLimit::BoundedPage => "bounded_page",
                    CoverageLimit::HistoricalExcluded => "historical_excluded",
                    CoverageLimit::ConcurrentWrites => "concurrent_writes",
                    CoverageLimit::CoordinatedRanges => "coordinated_ranges",
                }
                .to_string()
            })
            .collect(),
        unreached: Vec::new(),
    }
}
