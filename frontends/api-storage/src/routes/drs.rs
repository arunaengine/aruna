//! Registers the GA4GH DRS v1 routes and holds their wire types, errors and shared helpers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod download;
mod holders;
mod local;
mod objects;
mod resolve;
mod service;

pub use self::download::{download_object, resolve_data};
pub use self::objects::{get_object, post_objects};
#[cfg(any(test, feature = "test-hooks"))]
pub use self::service::authorizations_response;
pub use self::service::{get_authorizations, get_service_info};
use super::routes_at;
use crate::auth::require_realm_auth;
use crate::server::state::ServerState;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::BackendLocation;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use axum::body::Body;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use ulid::Ulid;
use url::form_urlencoded::byte_serialize;
use utoipa::{OpenApi, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

const DATA_PREFIX: &str = "https://w3id.org/aruna/data/";
/// Whole-request budget for the routed probes one call may need, however many
/// identifiers it names.
const DRS_ROUTED_TIMEOUT: Duration = Duration::from_secs(5);
/// Identifiers one bulk request may name. Each foreign one costs a routed probe.
const MAX_OBJECT_IDS: usize = 100;
/// Routed probes of one bulk request that may be in flight at once.
const BULK_PROBE_CONCURRENCY: usize = 8;

#[derive(OpenApi)]
#[openapi(components(schemas(
    DrsServiceResponse,
    DrsAuthorizationsResponse,
    DrsObjectResponse,
    DrsChecksum,
    DrsAccessMethod,
    DrsAccessUrl,
    DrsBulkBody,
    DrsBulk,
    DrsBulkItem,
    DrsBulkSummary,
    DrsUnresolved,
    DrsErrorPayload
)))]
pub struct DrsApiDoc;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    let router = routes_at(
        OpenApiRouter::with_openapi(DrsApiDoc::openapi())
            .routes(routes!(service::get_service_info))
            .routes(routes!(objects::post_objects))
            .routes(routes!(download::download_object)),
        // Object ids carry `/`, so the runtime template is a catch-all.
        "/ga4gh/drs/v1/objects/{*object_id}",
        routes!(service::get_authorizations, objects::get_object),
    );
    routes_at(router, "/resolve/{*id}", routes!(download::resolve_data))
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = DrsServiceInfoResponse)]
pub struct DrsServiceResponse {
    id: String,
    name: String,
    r#type: DrsServiceType,
    organization: DrsOrganization,
    environment: String,
    documentation_url: Option<String>,
    /// The name GA4GH service-info has for `documentation_url`.
    #[serde(rename = "documentationUrl")]
    docs_url: Option<String>,
    /// The version of the Aruna node.
    version: &'static str,
    /// The most identifiers one bulk request may name.
    #[serde(rename = "maxBulkRequestLength")]
    bulk_limit: usize,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsServiceType {
    group: &'static str,
    artifact: &'static str,
    version: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsOrganization {
    name: String,
    url: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsAuthorizationsResponse {
    drs_object_id: String,
    supported_types: Vec<String>,
    passport_auth_issuers: Vec<String>,
    bearer_auth_issuers: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsObjectResponse {
    id: String,
    self_uri: String,
    name: String,
    description: Option<String>,
    size: Option<u64>,
    /// When the version was created, in RFC 3339.
    created_time: String,
    checksums: Vec<DrsChecksum>,
    mime_type: Option<String>,
    aliases: Vec<String>,
    access_methods: Vec<DrsAccessMethod>,
    contents: Option<Vec<Value>>,
    /// Datasets whose linked parts contain the object, as the caller may see them; absent
    /// when the bytes are not on this node.
    #[serde(skip_serializing_if = "Option::is_none")]
    is_part_of: Option<DrsPartOf>,
}

/// The derived `isPartOf` of an object: at most ten dataset w3ids.
#[derive(Debug, Serialize, ToSchema)]
pub struct DrsPartOf {
    datasets: Vec<String>,
    /// More datasets contain the object than are named here.
    more: bool,
    complete: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsChecksum {
    #[serde(rename = "type")]
    kind: String,
    checksum: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsAccessUrl {
    url: String,
    headers: HashMap<String, String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsAccessMethod {
    #[serde(rename = "type")]
    kind: String,
    region: Option<String>,
    access_url: Option<DrsAccessUrl>,
}

/// The answer takes the form of the field name: GA4GH DRS or the older one of Aruna.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(untagged)]
#[schema(as = DrsBulkObjectsRequestBody)]
pub enum DrsBulkBody {
    Standard { bulk_object_ids: Vec<String> },
    Older { object_ids: Vec<String> },
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(untagged)]
#[schema(as = DrsBulkObjectsResponse)]
pub enum DrsBulk {
    Standard {
        summary: DrsBulkSummary,
        unresolved_drs_objects: Vec<DrsUnresolved>,
        resolved_drs_object: Vec<Value>,
    },
    Older {
        objects: Vec<DrsBulkItem>,
    },
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DrsBulkSummary {
    requested: usize,
    resolved: usize,
    unresolved: usize,
}

/// The identifiers that failed with one status code.
#[derive(Debug, Serialize, ToSchema)]
pub struct DrsUnresolved {
    error_code: u64,
    object_ids: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(as = DrsBulkObjectItem)]
pub struct DrsBulkItem {
    object_id: String,
    result: Value,
}

#[derive(Debug, Deserialize)]
pub struct DownloadQuery {
    object_id: String,
    /// A pinned URL: serve here and never choose another holder.
    #[serde(default)]
    here: bool,
    /// A download ticket of the node that redirected here.
    ticket: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[schema(example = json!({"status_code": 404, "msg": "DRS object not found"}))]
pub struct DrsErrorPayload {
    status_code: u16,
    msg: String,
}

#[derive(Debug, Deserialize)]
pub struct ResolveQuery {
    #[serde(default)]
    here: bool,
    ticket: Option<String>,
}

enum RequestedObjectId {
    CanonicalW3id([u8; 32]),
    ContentHashArn {
        realm_id: aruna_core::structs::identity::realm::RealmId,
        node_id: aruna_core::id::NodeId,
        hash: [u8; 32],
    },
    VersionedObject(VersionedObjectArn),
    /// A distributed bucket's version by its global id.
    GlobalVersion {
        realm_id: aruna_core::structs::identity::realm::RealmId,
        version_id: Ulid,
    },
}

struct ResolvedObject {
    bucket: String,
    key: String,
    group_id: Ulid,
    version_id: Ulid,
    canonical_w3id: String,
    requested_id: String,
    size: u64,
    /// Ordered, so the same object always reports its checksums in one order.
    hashes: BTreeMap<String, Vec<u8>>,
    content_type: Option<String>,
    /// Present only when the bytes live here; a routed resolve reports metadata.
    location: Option<BackendLocation>,
    /// The owning node's published base URL when the bytes live there.
    origin: Option<String>,
    /// The members that keep the bytes of a distributed object; empty for ordinary objects.
    holders: Vec<aruna_core::id::NodeId>,
    /// The base URL of the holder chosen to serve; its access URL is pinned there.
    pinned: Option<String>,
    /// The node that answered for bytes that live elsewhere.
    answered_by: Option<aruna_core::id::NodeId>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "boxing the found object would allocate on every resolve"
)]
enum ResolveOutcome {
    Found(ResolvedObject),
    Denied,
    NotFound,
    /// The owning node could not answer; absence was never established.
    Unavailable,
}

/// Who asks for a download: the authenticated caller, its token and its address.
struct Caller {
    auth: Option<AuthContext>,
    bearer: Option<crate::auth::ValidatedBearer>,
    address: std::net::IpAddr,
}

/// One exact object version a resolution names.
struct ObjectRef<'a> {
    bucket: &'a str,
    key: &'a str,
    version_id: Ulid,
    canonical_w3id: &'a str,
}

#[derive(Debug)]
struct DrsError {
    status: StatusCode,
    message: String,
}

impl DrsError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: message.into(),
        }
    }

    /// Logs `cause`, which the caller never learns.
    fn internal(cause: impl Into<String>) -> Self {
        tracing::error!(cause = %cause.into(), "DRS internal error");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "internal server error".to_string(),
        }
    }

    /// The owning node did not answer, so absence was never established.
    fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "DRS object owner unavailable".to_string(),
        }
    }
}

impl IntoResponse for DrsError {
    fn into_response(self) -> Response {
        drs_error(self.status, self.message)
    }
}

/// Requests without a bearer token resolve as the Everyone principal. Public
/// roles are then the only grants that can make an object readable; denied
/// anonymous lookups are mapped to 404 at the route layer.
fn drs_auth(state: &ServerState, auth: Option<AuthContext>) -> Result<AuthContext, DrsError> {
    match auth {
        Some(_) => require_drs_auth(state, auth),
        None => Ok(AuthContext::anonymous(state.get_realm_id())),
    }
}

fn require_drs_auth(
    state: &ServerState,
    auth: Option<AuthContext>,
) -> Result<AuthContext, DrsError> {
    require_realm_auth(state, auth).map_err(|_| DrsError::forbidden("Forbidden"))
}

fn drs_denied_error(anonymous: bool) -> DrsError {
    if anonymous {
        DrsError::not_found("DRS object not found")
    } else {
        DrsError::forbidden("Forbidden")
    }
}

fn routed_deadline() -> Instant {
    Instant::now() + DRS_ROUTED_TIMEOUT
}

fn encode_component(value: &str) -> String {
    byte_serialize(value.as_bytes()).collect()
}

fn drs_error(status: StatusCode, message: impl Into<String>) -> Response {
    let mut response = drs_json_response(
        status,
        DrsErrorPayload {
            status_code: status.as_u16(),
            msg: message.into(),
        },
    );
    if status == StatusCode::TOO_MANY_REQUESTS {
        let wait = http::HeaderValue::from_static("1");
        response
            .headers_mut()
            .insert(http::header::RETRY_AFTER, wait);
    }
    response
}

fn drs_json_response<T: Serialize>(status: StatusCode, value: T) -> Response {
    let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

#[cfg(test)]
#[path = "drs_tests.rs"]
mod tests;
