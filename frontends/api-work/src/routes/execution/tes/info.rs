//! Serves the GA4GH TES service-info document with the conformance deviations of this facade.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use axum::Extension;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Serialize;
use utoipa::ToSchema;

use super::{TES_VERSION, tes_json_response};
use crate::forwarded::{DirectOrigin, external_base_url};
use crate::server::state::ServerState;

#[derive(Debug, Serialize, ToSchema)]
pub struct TesServiceType {
    pub(super) group: &'static str,
    pub(super) artifact: &'static str,
    pub(super) version: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TesServiceOrganization {
    name: String,
    url: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct TesServiceInfo {
    id: String,
    name: String,
    r#type: TesServiceType,
    description: String,
    organization: TesServiceOrganization,
    documentation_url: Option<String>,
    environment: String,
    version: String,
    storage: Vec<String>,
}

#[utoipa::path(
    get,
    path = "/ga4gh/tes/v1/service-info",
    operation_id = "tes_service_info",
    tag = "tes",
    summary = "Describe this GA4GH TES endpoint",
    description = r#"Describes this TES endpoint, the realm it serves and its conformance deviations.

**Authentication**: none; the route is deliberately public and every caller sees the same document.

**Behavior**
- Names the TES version spoken, the realm this endpoint serves, the running server version, and the
  deviations from full TES conformance a client must plan for: exactly one executor per task, and
  a client cannot pause a task (`PAUSED` shows only while a task waits for a locked bucket key);
  `ignore_error`, `streamable` and non-strict `backend_parameters` are ignored, while
  `backend_parameters_strict` with parameters is rejected.
- The organization url is the externally visible base url of the node that answered, taken from the
  forwarded headers only behind a trusted proxy and from the `Host` header otherwise."#,
    responses((
        status = 200,
        description = "Description of this TES endpoint and its conformance deviations",
        body = TesServiceInfo,
        example = json!({
            "id": "org.aruna.AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA",
            "name": "Aruna Realm AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA",
            "type": {
                "group": "org.ga4gh",
                "artifact": "tes",
                "version": "1.1.0"
            },
            "description": "Aruna TES facade over the internal execution job model.",
            "organization": {
                "name": "Aruna",
                "url": "https://node.example.test"
            },
            "documentation_url": "https://docs.aruna-engine.org",
            "environment": "dev",
            "version": "3.0.0-alpha.41",
            "storage": []
        })
    ))
)]
pub async fn service_info(
    State(state): State<Arc<ServerState>>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    direct: Option<Extension<DirectOrigin>>,
    headers: HeaderMap,
) -> Response {
    let base_url = external_base_url(
        state.trusted_proxies(),
        peer.ip(),
        &headers,
        direct.as_deref(),
    );
    let info = TesServiceInfo {
        id: format!("org.aruna.{}", state.get_realm_id()),
        name: format!("Aruna Realm {}", state.get_realm_id()),
        r#type: TesServiceType {
            group: "org.ga4gh",
            artifact: "tes",
            version: TES_VERSION.to_string(),
        },
        // Deviations from full TES conformance surface here so a client can discover them.
        description: "Aruna TES facade over the internal execution job model. Deviations: \
             exactly one executor per task (multi-executor arrays are rejected); a client \
             cannot pause a task (PAUSED shows only while a task waits for a locked bucket key); \
             ignore_error, streamable and non-strict backend_parameters are ignored, while \
             backend_parameters_strict is rejected."
            .to_string(),
        organization: TesServiceOrganization {
            name: "Aruna".to_string(),
            url: base_url,
        },
        documentation_url: Some("https://docs.aruna-engine.org".to_string()),
        environment: "dev".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        storage: Vec::new(),
    };
    tes_json_response(StatusCode::OK, info)
}
