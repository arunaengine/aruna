//! Routes typed w3id lifecycle and landing resolution to each document's PID authority.
//! Documents use /aruna/{document_id} and profiles use /aruna/profile/{document_id}.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use aruna_clock::unix_timestamp_millis;
use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::api::IdentifierMatch;
use aruna_core::metadata::protocol::{
    PersistentIdOutcome, PersistentIdRequest, PersistentIdResolution,
};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::persistent_id::{
    PersistentIdFailure, PersistentIdKind, PersistentIdMapping, PersistentIdProvider,
    PersistentIdStatus,
};
use aruna_core::structs::secondary_id::{
    IdentifierOrigin, SecondaryIdKind, normalize_endpoint, normalize_value,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::replication::{ARUNA_DATA_PREFIX, W3idIdentifier};
use aruna_ops_data::holder_choice::{HolderCandidate, PickHolderOperation};
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::find_record::FindRecordOperation;
use aruna_ops_data::metadata::api::identifier_fanout::lookup_identifier_distributed;
use aruna_ops_data::metadata::forward::holders::document_holders;
use aruna_ops_data::metadata::identifier_lookup::IdentifierQuery;
use aruna_ops_data::metadata::persistent_id::forward::{
    PidRouteOperation, outcome_mapping, outcome_resolution, outcome_status,
};
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_runner::driver::DriverContext;
use aruna_runner::driver::drive;

use crate::auth::UnrestrictedAuth;
use crate::auth::{ValidatedBearer, ensure_permission};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::metadata::forwarded_auth_token;
use crate::server::state::ServerState;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(resolve_pid, withdraw_pid))
        .routes(routes!(resolve_profile_pid))
        .routes(routes!(list_persistent_ids))
        .routes(routes!(lookup_identifier))
        .merge(super::routes_at(
            OpenApiRouter::new(),
            "/w3id/{*rest}",
            routes!(resolve_w3id),
        ))
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PersistentIdView)]
pub(crate) struct PersistentView {
    kind: String,
    provider: String,
    value: Option<String>,
    state: PersistentStateView,
    document_id: String,
    job_id: Option<String>,
    failure: Option<PersistentFailureView>,
    requested_at_ms: Option<u64>,
    minted_at_ms: Option<u64>,
    withdrawn_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    secondary_identifiers: Vec<SecondaryView>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = SecondaryIdentifierKind)]
pub(crate) enum SecondaryKindView {
    Doi,
    InvenioRecord,
    InvenioParent,
}

impl From<SecondaryIdKind> for SecondaryKindView {
    fn from(kind: SecondaryIdKind) -> Self {
        match kind {
            SecondaryIdKind::Doi => Self::Doi,
            SecondaryIdKind::InvenioRecord => Self::InvenioRecord,
            SecondaryIdKind::InvenioParent => Self::InvenioParent,
        }
    }
}

impl From<SecondaryKindView> for SecondaryIdKind {
    fn from(kind: SecondaryKindView) -> Self {
        match kind {
            SecondaryKindView::Doi => Self::Doi,
            SecondaryKindView::InvenioRecord => Self::InvenioRecord,
            SecondaryKindView::InvenioParent => Self::InvenioParent,
        }
    }
}

/// `published`: the document was pushed or exported to the record. `imported`: copied from it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = SecondaryIdentifierOrigin)]
pub(crate) enum OriginView {
    Published,
    Imported,
}

impl From<IdentifierOrigin> for OriginView {
    fn from(origin: IdentifierOrigin) -> Self {
        match origin {
            IdentifierOrigin::Published => Self::Published,
            IdentifierOrigin::Imported => Self::Imported,
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct LookupQuery {
    /// Identifier kind.
    pub(crate) kind: SecondaryKindView,
    /// Identifier value; DOIs may carry a `doi:` or resolver URL prefix.
    pub(crate) value: String,
    /// Repository API root that narrows an Invenio id to one repository.
    pub(crate) endpoint: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PidLookupMatch)]
pub(crate) struct LookupMatchView {
    pub(crate) document_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pid: Option<String>,
    pub(crate) origin: OriginView,
}

impl From<IdentifierMatch> for LookupMatchView {
    fn from(found: IdentifierMatch) -> Self {
        Self {
            document_id: found.document_id.to_string(),
            pid: found.pid,
            origin: found.origin.into(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PidLookupResponse)]
pub(crate) struct LookupView {
    pub(crate) matches: Vec<LookupMatchView>,
    /// True when some realm node did not answer, so more matches may exist.
    pub(crate) incomplete: bool,
}

#[utoipa::path(
    get,
    path = "/pid/{document_id}",
    tag = "pid",
    summary = "Resolve a w3id persistent identifier",
    description = r#"Public landing route for the ordinary identity `https://w3id.org/aruna/{document_id}`.

**Authentication**: none; public route, no bearer token is read.

**Behavior**
- A Profile resolves under `/profile/{document_id}`, so this path answers 404 for a Profile and
  never acts as a duplicate PID.
- A public document redirects to the RO-Crate route of one of its holders: two random holders
  with a fresh heartbeat, the one with more free download slots wins, and the chosen holder
  serves its own copy. Without a fresh holder the redirect stays on this node.
- A browser is sent to the document's portal page instead, as by `GET /w3id/{rest}`."#,
    params(("document_id" = String, Path, description = "Document ULID carried by the w3id PID, for example 01JMETADATA0123456789ABCDE")),
    responses(
        (status = 302, description = "Active public identifier; the Location header points at the portal page for a browser, else at the document's RO-Crate read route, which applies its own authorization: on one holder chosen by fresh heartbeat and free download slots (absolute URL with `here=true`), or on this node"),
        (status = 404, description = "Unknown, malformed, private or Profile identifier, or a mapping still in `requested`, `processing` or `failed`"),
        (
            status = 410,
            description = "The identifier was withdrawn and stays withdrawn",
            body = Object,
            content_type = "application/json",
            example = json!({
                "pid": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                "status": "withdrawn"
            })
        ),
        (status = 503, description = "The PID authority is unreachable, which is reported instead of a false 404, or the header `aruna-placement: unknown` marks an id no granted handle range covers; retryable")
    ),
    security(())
)]
async fn resolve_pid(
    State(state): State<Arc<ServerState>>,
    headers: axum::http::HeaderMap,
    Path(document_id): Path<String>,
) -> Response {
    let Some(document_id) = landing_id(&document_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    landing(&state, &headers, false, document_id).await
}

/// Exceptional admin-only withdrawal. Normal deletion uses the distinct
/// tombstone transition; owners with only document WRITE cannot call this path.
#[utoipa::path(
    delete,
    path = "/pid/{document_id}",
    tag = "pid",
    summary = "Withdraw a document's w3id persistent identifier",
    description = r#"Exceptional administration route that terminally withdraws a document's w3id identifier.

**Authentication**: unrestricted realm bearer token with WRITE on
`/{realm}/admin/pids/{document_id}`; document WRITE alone is deliberately insufficient.

**Behavior**
- The authority stores `admin-withdrawn`, the actor and the reason, and writes a
  `WithdrawPersistentId` metadata audit row in the same transaction.
- Normal document deletion keeps the identifier, which answers 404 until the document comes back.
- The transition is terminal and idempotent.

**Limits**
- `provider` must be `w3id`.
- `confirm_pid` must equal the stored PID value exactly.
- `reason` is trimmed first and must then be 1 to 1024 bytes long and free of control characters."#,
    params(("document_id" = String, Path, description = "Document ULID whose PID is withdrawn, for example 01JMETADATA0123456789ABCDE")),
    request_body(
        content = WithdrawPersistentRequest,
        description = "Provider, the exact stored PID as confirmation, and a non-empty reason",
        example = json!({
            "provider": "w3id",
            "confirm_pid": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
            "reason": "published in error"
        })
    ),
    responses(
        (status = 204, description = "The withdrawal is durable on the PID authority"),
        (status = 400, description = "Malformed body, malformed id, unsupported provider, wrong confirmation, or invalid reason", body = ErrorResponse),
        (status = 403, description = "Caller lacks WRITE on the realm PID administration path", body = ErrorResponse),
        (status = 404, description = "No identifier is registered for this document", body = ErrorResponse),
        (status = 503, description = "The PID authority is unreachable; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
async fn withdraw_pid(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    JsonBody(request): JsonBody<WithdrawPersistentRequest>,
) -> ServerResult<StatusCode> {
    let document_id = Ulid::from_string(&document_id).map_err(|_| ServerError::BadRequest)?;
    let reason = validated_withdrawal_reason(&request)?;
    let ctx = state.get_ctx();
    ensure_permission(
        &state,
        &auth,
        format!("/{}/admin/pids/{document_id}", state.get_realm_id()),
        Permission::WRITE,
    )
    .await?;
    let status = PersistentIdRequest::Status;
    let caller = (None, Some(auth.clone()));
    let existing = pid_request(&ctx, state.get_realm_id(), document_id, status, caller)
        .await
        .and_then(outcome_status)
        .map_err(ServerError::from)?
        .ok_or(ServerError::NotFound)?;
    if request.confirm_pid != existing.pid {
        return Err(ServerError::BadRequest);
    }
    let request = PersistentIdRequest::Withdraw {
        withdrawn_by: auth.user_id,
        reason,
        withdrawn_at_ms: unix_timestamp_millis(),
    };
    let token = forwarded_auth_token(bearer_token)?;
    let caller = (token, None);
    let (mapping, _) = pid_request(&ctx, state.get_realm_id(), document_id, request, caller)
        .await
        .and_then(outcome_mapping)
        .map_err(ServerError::from)?;
    if mapping.status != PersistentIdStatus::AdminWithdrawn {
        return Err(ServerError::ServiceUnavailable);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/profile/{document_id}",
    tag = "pid",
    summary = "Resolve a Profile w3id persistent identifier",
    description = r#"Public landing route for the Profile identity `https://w3id.org/aruna/profile/{document_id}`.

**Authentication**: none; public route, no bearer token is read.

**Behavior**: resolves only when that exact value is the document's stored automatic primary PID.
Privacy, lifecycle, authority and browser handling match `GET /pid/{document_id}`."#,
    params(("document_id" = String, Path, description = "Profile document ULID")),
    responses(
        (status = 302, description = "Active public Profile identifier; the Location header points at the portal page for a browser, else at the RO-Crate read route"),
        (status = 404, description = "Unknown, private, non-Profile or non-active identifier"),
        (status = 410, description = "The Profile identifier was withdrawn and stays withdrawn"),
        (status = 503, description = "The PID authority is unreachable, or the header `aruna-placement: unknown` marks an id no granted handle range covers; retryable")
    ),
    security(())
)]
async fn resolve_profile_pid(
    State(state): State<Arc<ServerState>>,
    headers: axum::http::HeaderMap,
    Path(document_id): Path<String>,
) -> Response {
    let Some(document_id) = landing_id(&document_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    landing(&state, &headers, true, document_id).await
}

/// Returns authenticated status and failure facts solely from the durable PID mapping.
/// `unknown` means the authority lacks a definitive row for a readable document.
/// Anonymous access to private mappings remains 404 and reveals no existence.
#[utoipa::path(
    get,
    path = "/metadata/{document_id}/pids",
    tag = "metadata/pids",
    summary = "List a document's typed persistent identifiers",
    description = r#"Returns the one stored automatic w3id record for a document as a typed list.

**Authentication**: optional bearer token; a public record may be read anonymously, a private one
needs READ on the document's frozen permission path, or the WRITE on
`/{realm}/admin/pids/{document_id}` a withdrawal needs, and answers 404 anonymously.

**Behavior**
- The stored mapping is authoritative for the `requested`, `processing`, `active`, `failed`,
  `admin-withdrawn` and `tombstoned` states and for the job and failure fields, so a failed job
  read is never reported as unminted.
- `job_id` is null when the create itself minted the identifier.
- A missing or unavailable authority mapping is reported as `unknown`.
- `secondary_identifiers` lists external identifiers such as repository DOIs and is omitted
  when there are none. `origin` is `published` when this document was pushed or exported to the
  record, and `imported` when it was copied from it."#,
    params(("document_id" = String, Path, description = "Metadata document ULID")),
    responses(
        (
            status = 200,
            description = "Typed list containing the automatic w3id status",
            body = [PersistentView],
            example = json!([
                {
                    "kind": "conceptual",
                    "provider": "w3id",
                    "value": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                    "state": "active",
                    "document_id": "01JMETADATA0123456789ABCDE",
                    "job_id": "01JABCDEF0123456789ABCDEFG",
                    "failure": null,
                    "requested_at_ms": 1755500000000u64,
                    "minted_at_ms": 1755500001000u64,
                    "withdrawn_at_ms": null,
                    "secondary_identifiers": [
                        {"kind": "doi", "value": "10.5281/zenodo.1234567", "origin": "published"},
                        {"kind": "invenio_parent", "value": "abcde-12345", "endpoint": "https://zenodo.org/api", "origin": "published"}
                    ]
                }
            ])
        ),
        (status = 400, description = "Malformed document id", body = ErrorResponse),
        (status = 403, description = "Caller lacks READ on the document and WRITE on its persistent id administration path", body = ErrorResponse),
        (status = 404, description = "Document not found, or a private record read anonymously", body = ErrorResponse)
    ),
    security(("bearer_auth" = []), ())
)]
pub(crate) async fn list_persistent_ids(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Path(document_id): Path<String>,
) -> ServerResult<Json<Vec<PersistentView>>> {
    let document_id = Ulid::from_string(&document_id).map_err(|_| ServerError::BadRequest)?;
    let ctx = state.get_ctx();
    let record = drive(FindRecordOperation::new(document_id), &ctx)
        .await
        .map_err(|_| ServerError::ServiceUnavailable)?;
    let status = PersistentIdRequest::Status;
    let caller = (None, auth.clone());
    let routed = pid_request(&ctx, state.get_realm_id(), document_id, status, caller)
        .await
        .and_then(outcome_status);
    // The authority shows a stored mapping only to a caller who may see it; the record decides
    // whether anyone may learn of a document without one.
    match routed {
        Ok(Some(mapping)) => Ok(Json(vec![status_view(&mapping)])),
        Err(MetadataApiError::Forbidden) => Err(ServerError::Forbidden),
        Ok(None) => {
            let record = record.as_ref().ok_or(ServerError::NotFound)?;
            require_status_visibility(&state, auth.as_ref(), record).await?;
            Ok(Json(vec![synthetic_status_view(
                document_id,
                None,
                PersistentStateView::Unknown,
            )]))
        }
        Err(_) => {
            let record = record.as_ref().ok_or(ServerError::NotFound)?;
            require_status_visibility(&state, auth.as_ref(), record).await?;
            Ok(Json(vec![synthetic_status_view(
                document_id,
                None,
                PersistentStateView::Unknown,
            )]))
        }
    }
}

#[utoipa::path(
    get,
    path = "/pid/lookup",
    tag = "metadata/pids",
    summary = "Find documents by an external identifier",
    description = r#"Returns every readable document that holds a secondary identifier, such as a DOI.

**Authentication**: optional bearer token; the same read rules as reading the document apply.

**Behavior**
- DOIs are compared case-insensitively without `doi:` or resolver prefixes.
- Invenio ids are unique per repository; without `endpoint` every repository's match is returned.
- Matches are ordered `published` first, then by document id. One document appears once.
- `pid` is present once the document's w3id identifier is active.
- Every node answers the same way: the lookup asks as few nodes as together hold every mapping.
- `incomplete` is true when no holder of some mappings answered, so more matches may exist.

**Errors**
- 404 when no readable document holds the identifier, so private documents stay hidden.
- 503 when nothing was found and some node did not answer; retryable."#,
    params(LookupQuery),
    responses(
        (status = 200, description = "The readable documents holding the identifier", body = LookupView, example = json!({
            "matches": [{
                "document_id": "01JMETADATA0123456789ABCDE",
                "pid": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                "origin": "published"
            }],
            "incomplete": false
        })),
        (status = 400, description = "Unknown kind or malformed value", body = ErrorResponse),
        (status = 404, description = "No readable document holds the identifier", body = ErrorResponse),
        (status = 503, description = "No match found while some node was unreachable; retryable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []), ())
)]
pub(crate) async fn lookup_identifier(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Query(query): Query<LookupQuery>,
) -> ServerResult<Json<LookupView>> {
    let kind = SecondaryIdKind::from(query.kind);
    let value = normalize_value(kind, &query.value)
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    let endpoint = query
        .endpoint
        .as_deref()
        .map(normalize_endpoint)
        .transpose()
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?
        .filter(|_| kind != SecondaryIdKind::Doi);
    let bearer = bearer_token.map(|carrier| carrier.as_str().to_string());
    let query = IdentifierQuery {
        kind,
        value,
        endpoint,
    };
    let lookup = lookup_identifier_distributed(
        (state.get_realm_id(), state.get_node_id()),
        (auth, bearer),
        query,
    );
    let (matches, incomplete) = drive(lookup, state.get_ctx().as_ref())
        .await
        .map_err(ServerError::from)?;
    lookup_view(matches, incomplete).map(Json)
}

#[utoipa::path(
    get,
    path = "/w3id/{rest}",
    tag = "pid",
    summary = "Resolve any Aruna w3id path",
    description = r#"The node route the Aruna resolver redirects `https://w3id.org/aruna/{rest}` to.

**Authentication**: none; public route, no bearer token is read.

**Behavior**: `{rest}` is the path after `https://w3id.org/aruna/`:
- `{document_id}`: a dataset, release or run, resolved as `GET /pid/{document_id}`.
- `profile/{document_id}`: a Profile, resolved as `GET /profile/{document_id}`.
- `data/{id}`: a content hash, global id or versioned ARN, redirected to `GET /resolve/{id}`.

A browser (`Accept` ranks `text/html` above zero and above `application/ld+json`) is sent to the
portal page of an active public document or Profile when the realm's federation settings name a
portal; other clients get the RO-Crate.

An id that provably names no metadata placement of this realm is a 404; a placement this node
does not know yet, as for a legacy object id, is a retryable 503.

That 503 carries the header `aruna-placement: unknown` only when no binding and no granted handle
range covers the id; a 503 without it, as during startup or while the PID authority is
unreachable, says nothing about the id."#,
    params(("rest" = String, Path, description = "The w3id path after `https://w3id.org/aruna/`, for example `01JMETADATA0123456789ABCDE` or `profile/01JMETADATA0123456789ABCDE`")),
    responses(
        (status = 302, description = "Active public document or Profile; `Location` is its portal page for a browser, else its RO-Crate read route, and the answer varies by `Accept`"),
        (status = 307, description = "A data id; `Location` is `/api/v1/resolve/{id}`"),
        (status = 404, description = "Unknown shape, malformed id, or an identifier this realm does not resolve"),
        (
            status = 410,
            description = "The identifier was withdrawn and stays withdrawn",
            body = Object,
            content_type = "application/json",
            example = json!({
                "pid": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                "status": "withdrawn"
            })
        ),
        (status = 503, description = "The PID authority is unreachable, or the header `aruna-placement: unknown` marks an id no granted handle range covers; retryable")
    ),
    security(())
)]
async fn resolve_w3id(
    State(state): State<Arc<ServerState>>,
    headers: axum::http::HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    // The raw path keeps an ARN key percent-encoded, as its canonical form requires.
    let rest = uri.path().split_once("/w3id/").map_or("", |(_, rest)| rest);
    if let Some(id) = rest.strip_prefix("data/") {
        return data_redirect(id);
    }
    let (profile, id) = match rest.strip_prefix("profile/") {
        Some(id) => (true, id),
        None => (false, rest),
    };
    let Some(document_id) = landing_id(id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    landing(&state, &headers, profile, document_id).await
}

/// True when `Accept` ranks the `wanted` type above zero and above `other`, wildcards aside.
pub(crate) fn ranks_above(headers: &axum::http::HeaderMap, wanted: &str, other: &str) -> bool {
    let mut wanted_rank = 0.0_f32;
    let mut other_rank = 0.0_f32;
    let ranges = headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|range| range.trim().parse::<mime::Mime>().ok());
    for range in ranges {
        let quality = match range.get_param("q") {
            Some(value) => match value.as_str().parse::<f32>() {
                Ok(quality) if (0.0..=1.0).contains(&quality) => quality,
                _ => continue,
            },
            None => 1.0,
        };
        let slot = match range.essence_str() {
            essence if essence == wanted => &mut wanted_rank,
            essence if essence == other => &mut other_rank,
            _ => continue,
        };
        *slot = slot.max(quality);
    }
    wanted_rank > 0.0 && wanted_rank > other_rank
}

/// The lookup answer: found matches with whether some node did not answer, or an error.
pub(crate) fn lookup_view(
    matches: Vec<IdentifierMatch>,
    incomplete: bool,
) -> ServerResult<LookupView> {
    match (matches.is_empty(), incomplete) {
        (true, true) => Err(ServerError::ServiceUnavailable),
        (true, false) => Err(ServerError::NotFound),
        (false, incomplete) => Ok(LookupView {
            matches: matches.into_iter().map(LookupMatchView::from).collect(),
            incomplete,
        }),
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[schema(as = WithdrawPersistentIdRequest)]
struct WithdrawPersistentRequest {
    provider: String,
    confirm_pid: String,
    reason: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "kebab-case")]
#[schema(as = PersistentIdStateView)]
enum PersistentStateView {
    Requested,
    Processing,
    Active,
    Failed,
    AdminWithdrawn,
    Tombstoned,
    Unknown,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = PersistentIdFailureView)]
struct PersistentFailureView {
    message: String,
    retryable: bool,
    recorded_at_ms: u64,
}

/// An external identifier; Invenio ids carry the repository API root they belong to.
#[derive(Debug, Serialize, ToSchema)]
#[schema(as = SecondaryIdentifierView)]
struct SecondaryView {
    kind: SecondaryKindView,
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    origin: OriginView,
}

/// A canonical ULID; `from_string` alone maps a first digit above 7 onto another id.
fn landing_id(value: &str) -> Option<Ulid> {
    match value.as_bytes().first() {
        Some(b'0'..=b'7') => Ulid::from_string(value).ok(),
        _ => None,
    }
}

/// The landing of a document or Profile: its portal page for a browser, else its RO-Crate.
async fn landing(
    state: &Arc<ServerState>,
    headers: &axum::http::HeaderMap,
    profile: bool,
    document_id: Ulid,
) -> Response {
    let page = match wants_page(headers) {
        true => portal_page(state, profile, document_id).await,
        false => None,
    };
    let mut response = match profile {
        true => profile_landing(state, document_id, page).await,
        false => document_landing(state, document_id, page).await,
    };
    response
        .headers_mut()
        .insert(header::VARY, HeaderValue::from_static("accept"));
    response
}

/// True when `Accept` ranks `text/html` above zero and above `application/ld+json`; wildcards
/// name neither, so a client without a preference gets the RO-Crate.
fn wants_page(headers: &axum::http::HeaderMap) -> bool {
    ranks_above(headers, "text/html", "application/ld+json")
}

/// The portal page of a document or Profile, when the federation settings name a portal.
async fn portal_page(state: &ServerState, profile: bool, document_id: Ulid) -> Option<String> {
    let config = drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    .ok()?;
    let mut portal = config.federation?.portal_url;
    if !portal.path().ends_with('/') {
        portal.set_path(&format!("{}/", portal.path()));
    }
    let page = match profile {
        true => format!("app/profiles/{document_id}"),
        false => format!("app/datasets/{document_id}"),
    };
    portal.join(&page).ok().map(String::from)
}

/// The landing of a document PID; `page` replaces the RO-Crate target of an active public PID.
async fn document_landing(
    state: &Arc<ServerState>,
    document_id: Ulid,
    page: Option<String>,
) -> Response {
    let ctx = state.get_ctx();
    let pid = MetadataRegistryRecord::graph_iri_for(document_id);
    let request = PersistentIdRequest::Resolve { pid };
    let anonymous = (None, None);
    let resolved = pid_request(&ctx, state.get_realm_id(), document_id, request, anonymous)
        .await
        .and_then(outcome_resolution);
    if matches!(resolved, Ok(PersistentIdResolution::Redirect)) {
        if let Some(page) = page {
            return redirect(&page);
        }
        if let Some(holder) = choose_holder(
            ctx.as_ref(),
            state.get_node_id(),
            document_id,
            aruna_clock::unix_timestamp_millis(),
        )
        .await
        {
            let api = holder.urls.api.as_deref().unwrap_or_default();
            return redirect(&rocrate_url(api, document_id));
        }
    }
    landing_response(document_id, resolved)
}

/// The landing of a Profile PID; `page` replaces the RO-Crate target of an active public PID.
async fn profile_landing(
    state: &Arc<ServerState>,
    document_id: Ulid,
    page: Option<String>,
) -> Response {
    let pid = PersistentIdMapping::profile_pid(document_id);
    let request = PersistentIdRequest::Resolve { pid };
    let resolved = pid_request(
        &state.get_ctx(),
        state.get_realm_id(),
        document_id,
        request,
        (None, None),
    )
    .await
    .and_then(outcome_resolution);
    match (resolved, page) {
        (Ok(PersistentIdResolution::Redirect), Some(page)) => redirect(&page),
        (resolved, _) => landing_response(document_id, resolved),
    }
}

/// A 307 to the data resolve route for a well-formed data id, which is re-serialized.
fn data_redirect(id: &str) -> Response {
    let Ok(parsed) = W3idIdentifier::parse(&format!("{ARUNA_DATA_PREFIX}{id}")) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let canonical = parsed.to_w3id();
    let id = canonical
        .strip_prefix(ARUNA_DATA_PREFIX)
        .unwrap_or_default();
    let mut response = redirect(&format!("/api/v1/resolve/{id}"));
    *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    response
}

/// The pinned RO-Crate read of `document_id` on a holder's published api base, which may
/// already carry the `/api/v1` nest.
fn rocrate_url(api: &str, document_id: Ulid) -> String {
    let path = format!("/metadata/{document_id}/rocrate?here=true");
    crate::routes::relay::relay_url(api, &path)
}

fn landing_response(
    document_id: Ulid,
    resolved: Result<PersistentIdResolution, MetadataApiError>,
) -> Response {
    match resolved {
        Ok(PersistentIdResolution::Redirect) => redirect(&rocrate_location(document_id)),
        Ok(PersistentIdResolution::Gone { pid }) => gone(&pid),
        Ok(PersistentIdResolution::Missing) => StatusCode::NOT_FOUND.into_response(),
        Ok(PersistentIdResolution::Unplaced) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [("aruna-placement", "unknown")],
        )
            .into_response(),
        Err(MetadataApiError::NotFound) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn rocrate_location(document_id: Ulid) -> String {
    format!("/api/v1/metadata/{document_id}/rocrate")
}

fn gone(pid: &str) -> Response {
    (
        StatusCode::GONE,
        Json(serde_json::json!({ "pid": pid, "status": "withdrawn" })),
    )
        .into_response()
}

fn redirect(location: &str) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::FOUND;
    if let Ok(value) = HeaderValue::from_str(location) {
        response.headers_mut().insert(header::LOCATION, value);
    }
    response
}

fn validated_withdrawal_reason(request: &WithdrawPersistentRequest) -> ServerResult<String> {
    let reason = request.reason.trim();
    if request.provider != "w3id"
        || reason.is_empty()
        || reason.len() > 1_024
        || reason.chars().any(char::is_control)
    {
        return Err(ServerError::BadRequest);
    }
    Ok(reason.to_string())
}

/// Whether the caller may learn that a document without a readable mapping exists.
async fn require_status_visibility(
    state: &ServerState,
    auth: Option<&AuthContext>,
    record: &MetadataRegistryRecord,
) -> ServerResult<()> {
    if record.public {
        return Ok(());
    }
    let Some(auth) = auth else {
        return Err(ServerError::NotFound);
    };
    let path = record.permission_path.clone();
    ensure_permission(state, auth, path, Permission::READ).await
}

fn status_view(mapping: &PersistentIdMapping) -> PersistentView {
    let state = match mapping.status {
        PersistentIdStatus::Requested => PersistentStateView::Requested,
        PersistentIdStatus::Processing => PersistentStateView::Processing,
        PersistentIdStatus::Active => PersistentStateView::Active,
        PersistentIdStatus::Failed => PersistentStateView::Failed,
        PersistentIdStatus::AdminWithdrawn => PersistentStateView::AdminWithdrawn,
        PersistentIdStatus::Tombstoned => PersistentStateView::Tombstoned,
    };
    PersistentView {
        kind: match mapping.kind {
            PersistentIdKind::Conceptual => "conceptual".to_string(),
        },
        provider: match mapping.provider {
            PersistentIdProvider::W3id => "w3id".to_string(),
        },
        value: Some(mapping.pid.clone()),
        state,
        document_id: mapping.target.to_string(),
        job_id: mapping.job_id.map(|job_id| job_id.to_string()),
        failure: mapping.failure.as_ref().map(
            |PersistentIdFailure {
                 message,
                 retryable,
                 recorded_at_ms,
             }| PersistentFailureView {
                message: message.clone(),
                retryable: *retryable,
                recorded_at_ms: *recorded_at_ms,
            },
        ),
        requested_at_ms: mapping.requested_at_ms,
        minted_at_ms: mapping.minted_at_ms,
        withdrawn_at_ms: mapping.withdrawn_at_ms,
        secondary_identifiers: mapping
            .secondary_identifiers
            .iter()
            .map(|identifier| SecondaryView {
                kind: identifier.kind.into(),
                value: identifier.value.clone(),
                endpoint: identifier.endpoint.clone(),
                origin: identifier.origin.into(),
            })
            .collect(),
    }
}

fn synthetic_status_view(
    document_id: Ulid,
    value: Option<String>,
    state: PersistentStateView,
) -> PersistentView {
    PersistentView {
        kind: "conceptual".to_string(),
        provider: "w3id".to_string(),
        value,
        state,
        document_id: document_id.to_string(),
        job_id: None,
        failure: None,
        requested_at_ms: None,
        minted_at_ms: None,
        withdrawn_at_ms: None,
        secondary_identifiers: Vec::new(),
    }
}

/// Runs one PID request on the document's authority with the caller's token or identity.
async fn pid_request(
    ctx: &DriverContext,
    realm_id: RealmId,
    document_id: Ulid,
    request: PersistentIdRequest,
    caller: (Option<AuthToken>, Option<AuthContext>),
) -> Result<PersistentIdOutcome, MetadataApiError> {
    let node = (realm_id, ctx.node_and_realm().map(|(node_id, _)| node_id));
    let route = PidRouteOperation::new(node, document_id, request, caller);
    drive(route, ctx).await
}

/// The holder that should serve `document_id`, or `None` to serve it here: its id names no
/// holder, no holder is a fresh candidate, or this node was chosen. Of two
/// random fresh holders, the one with more free download slots wins; it never chooses again.
async fn choose_holder(
    context: &DriverContext,
    local_node_id: NodeId,
    document_id: Ulid,
    now_ms: u64,
) -> Option<HolderCandidate> {
    let (_, realm_id) = context.node_and_realm()?;
    let config = drive(GetConfigOperation::new(realm_id), context)
        .await
        .ok()?;
    let holders = document_holders(&config, realm_id, document_id);
    let choice = PickHolderOperation::new(&holders, now_ms);
    // Unlike DRS, a PID never serves from a holder without a published API.
    let chosen = drive(choice, context).await.ok().flatten();
    chosen.filter(|chosen| chosen.node_id != local_node_id && chosen.urls.api.is_some())
}

#[cfg(test)]
#[path = "pid_tests.rs"]
mod tests;
