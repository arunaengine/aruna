//! Serves the DRS service info route and the route that names the accepted auth schemes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    DrsAuthorizationsResponse, DrsOrganization, DrsServiceResponse, DrsServiceType, MAX_OBJECT_IDS,
    drs_json_response,
};
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use std::sync::Arc;
use tracing::warn;

#[utoipa::path(
    get,
    path = "/ga4gh/drs/v1/service-info",
    tag = "drs",
    summary = "Describe this node's GA4GH DRS service",
    description = r#"Serves the GA4GH service-info document for this node.

**Authentication**: none; the route is deliberately public and a bearer token changes nothing.

**Behavior**
- `id` and `name` are derived from the realm this node serves, and `type` reports the GA4GH
  `org.ga4gh`/`drs` service type with this node's software version.
- `organization.url` is the externally visible base URL of the node, taken from the forwarded scheme
  and host when the request came through a trusted proxy and from the `Host` header otherwise."#,
    responses((
        status = 200,
        description = "GA4GH service-info document for this node",
        body = DrsServiceResponse,
        example = json!({
            "id": "org.aruna.9xC3nQ2vRk5tYbW0aZ7pLmJ4hS6dF8gT1uV3wX5yZ2c",
            "name": "Aruna Realm 9xC3nQ2vRk5tYbW0aZ7pLmJ4hS6dF8gT1uV3wX5yZ2c",
            "type": {
                "group": "org.ga4gh",
                "artifact": "drs",
                "version": "3.0.0-alpha.41"
            },
            "organization": {
                "name": "Aruna",
                "url": "https://node.example.test"
            },
            "environment": "dev",
            "documentation_url": "https://docs.aruna-engine.org",
            "documentationUrl": "https://docs.aruna-engine.org",
            "version": "3.0.0-alpha.41",
            "maxBulkRequestLength": 100
        })
    ))
)]
pub async fn get_service_info(
    State(state): State<Arc<ServerState>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
) -> (StatusCode, Json<DrsServiceResponse>) {
    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    (
        StatusCode::OK,
        Json(DrsServiceResponse {
            id: format!("org.aruna.{}", state.get_realm_id()),
            name: format!("Aruna Realm {}", state.get_realm_id()),
            r#type: DrsServiceType {
                group: "org.ga4gh",
                artifact: "drs",
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
            organization: DrsOrganization {
                name: "Aruna".to_string(),
                url: base_url,
            },
            environment: "dev".to_string(),
            documentation_url: Some("https://docs.aruna-engine.org".to_string()),
            docs_url: Some("https://docs.aruna-engine.org".to_string()),
            version: env!("CARGO_PKG_VERSION"),
            bulk_limit: MAX_OBJECT_IDS,
        }),
    )
}

#[utoipa::path(
    options,
    path = "/ga4gh/drs/v1/objects/{object_id}",
    tag = "drs",
    summary = "Report the authentication schemes for a DRS object",
    description = r#"Reports the authentication schemes and bearer issuers this node accepts for DRS content.

**Authentication**: none; the route is deliberately public and answers the same for every caller.

**Behavior**
- The object is never resolved: the identifier is echoed back unparsed, so this operation can
  neither confirm nor deny that an object exists.
- `supported_types` is always `[BearerAuth]`; GA4GH passports are not accepted, so
  `passport_auth_issuers` is always empty.
- `bearer_auth_issuers` lists the OIDC issuers this node currently trusts, and is empty when no
  OIDC validator is configured or it cannot be reached.
- A browser CORS preflight on this path is answered by the CORS layer, where one is configured, and
  never reaches this operation."#,
    params(("object_id" = String, Path, description = "Aruna data W3ID, content-hash `ch` ARN, or versioned `s3` ARN locator; echoed back verbatim and not validated here")),
    responses(
        (status = 200, description = "Authentication schemes and bearer issuers this node accepts for DRS content", body = DrsAuthorizationsResponse, example = json!({
            "drs_object_id": "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "supported_types": ["BearerAuth"],
            "passport_auth_issuers": [],
            "bearer_auth_issuers": ["https://login.example.test/realms/aruna"]
        }))
    ),
)]
pub async fn get_authorizations(
    State(state): State<Arc<ServerState>>,
    Path(object_id): Path<String>,
) -> Response {
    let issuers = match state.oidc_validator() {
        Ok(validator) => validator.issuers().await,
        Err(_) => {
            warn!("OIDC validator not available");
            vec![]
        }
    };

    let response = DrsAuthorizationsResponse {
        drs_object_id: object_id,
        supported_types: vec!["BearerAuth".to_string()],
        passport_auth_issuers: vec![],
        bearer_auth_issuers: issuers,
    };

    drs_json_response(StatusCode::OK, response)
}

#[cfg(any(test, feature = "test-hooks"))]
pub fn authorizations_response() -> Response {
    drs_json_response(
        StatusCode::OK,
        DrsAuthorizationsResponse {
            drs_object_id: "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
                .to_string(),
            supported_types: vec!["BearerAuth".to_string()],
            passport_auth_issuers: vec![],
            bearer_auth_issuers: vec!["https://login.example.test/realms/aruna".to_string()],
        },
    )
}
