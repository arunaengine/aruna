//! Serves the portal single page app on its own listener with cache and security headers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::csp::{PortalCspConfig, PortalSecurity, portal_security_headers};
use crate::error::{ServerError, ServerSetupError};
use crate::https::check_host;
use crate::https::listener::CombinedListener;
use crate::server::state::{PortalRuntimeState, ServerState};
use aruna_core::structs::identity::features::{Feature, FeatureMode, resolve};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_runner::driver::drive;
use aruna_wire::portal::{LegalDocument, PortalLogin};
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tower_http::compression::CompressionLayer;
use tower_http::services::{ServeDir, ServeFile};

const API_PATH: &str = "/api/v1";
const ASSETS_PREFIX: &str = "/assets/";
const IMMUTABLE_CACHE: &str = "public, max-age=31536000, immutable";
const NO_CACHE: &str = "no-cache";

/// The portal listener serves the SPA on its own origin, so the document has to
/// be told where the API lives instead of assuming its own.
#[derive(Clone, Debug)]
pub struct PortalConfig {
    pub api_public_url: String,
    pub csp: PortalCspConfig,
    /// The registry the portal lists while the realm has no federation settings.
    pub registry_url: Option<String>,
    pub login: Option<PortalLogin>,
    /// False hides the landing page; served as `landing: false`.
    pub landing: bool,
    /// The deployment's legal documents in display order, served as `legal`.
    pub legal: Vec<LegalDocument>,
}

#[derive(Clone)]
struct PortalState {
    server: Arc<ServerState>,
    api_base_url: Arc<str>,
    registry_url: Option<String>,
    login: Option<PortalLogin>,
    landing: bool,
    legal: Arc<[LegalDocument]>,
}

pub fn router(state: Arc<ServerState>, config: PortalConfig) -> Router {
    let api_base_url = api_base_url(&config.api_public_url);
    let security = PortalSecurity::new(state.clone(), config.csp.with_api_url(&api_base_url));
    Router::new()
        .route("/portal-config.json", get(portal_config))
        .route("/.well-known/aruna-realm", get(realm_descriptor))
        .fallback(serve_portal)
        .layer(CompressionLayer::new())
        .layer(from_fn_with_state(security, portal_security_headers))
        .layer(from_fn(crate::csp::baseline_security_headers))
        .with_state(PortalState {
            server: state,
            api_base_url: Arc::from(api_base_url),
            registry_url: config.registry_url,
            login: config.login,
            landing: config.landing,
            legal: Arc::from(config.legal),
        })
}

/// Serves until `shutdown` is cancelled: the listener stops accepting and
/// requests already in flight run to completion before this returns.
pub async fn serve(
    listener: impl Into<CombinedListener>,
    state: Arc<ServerState>,
    config: PortalConfig,
    shutdown: CancellationToken,
) -> Result<(), ServerSetupError> {
    let listener = listener.into();
    let plain = router(state, config);
    let tls = listener
        .host_check()
        .map(|check| plain.clone().layer(from_fn_with_state(check, check_host)));
    crate::https::listener::serve_routers(listener, plain, tls, shutdown)
        .await
        .map_err(|error| ServerSetupError::Runtime(error.to_string()))
}

/// The API base the portal calls: the public URL with `/api/v1` appended.
pub fn api_base_url(api_public_url: &str) -> String {
    format!("{}{API_PATH}", api_public_url.trim_end_matches('/'))
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct PortalRuntimeConfig<'a> {
    api_base_url: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    registry_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    login: Option<&'a PortalLogin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    landing: Option<bool>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    legal: &'a [LegalDocument],
    /// Surfaces this node serves beyond the portal's defaults, like `workflows`.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    features: BTreeMap<String, bool>,
}

async fn portal_config(State(state): State<PortalState>) -> Response {
    if let Err(error) = portal_dir(&state.server).await {
        return error.into_response();
    }
    let config = match drive(
        GetConfigOperation::new(state.server.get_realm_id()),
        &state.server.get_ctx(),
    )
    .await
    {
        Ok(config) => Some(config),
        Err(GetConfigError::DocumentNotFound) => None,
        Err(error) => return ServerError::InternalError(error.into()).into_response(),
    };
    // Stored settings decide, also a cleared URL; without them the node default applies.
    let registry_url = match config
        .as_ref()
        .and_then(|config| config.federation.as_ref())
    {
        Some(settings) => settings.registry_url.clone().map(String::from),
        None => state.registry_url.clone(),
    };
    let config = Json(PortalRuntimeConfig {
        api_base_url: &state.api_base_url,
        registry_url,
        login: state.login.as_ref(),
        landing: (!state.landing).then_some(false),
        legal: &state.legal,
        features: node_features(&state.server, config.as_ref()),
    });
    ([(header::CACHE_CONTROL, NO_CACHE)], config).into_response()
}

/// Node and realm level feature flags, with the older names `compute` and `builder`. Anyone
/// reads them, so they never show one group's state; without a realm config only the node's.
fn node_features(
    state: &ServerState,
    config: Option<&RealmConfigDocument>,
) -> BTreeMap<String, bool> {
    let off = state.disabled_features();
    let Some(config) = config else {
        let workflows = !off.contains(&Feature::Workflows);
        return (workflows
            .then(|| ("workflows".to_string(), true))
            .into_iter())
        .collect();
    };
    let named = [
        ("workflows", Feature::Workflows),
        ("automations", Feature::Automations),
        ("applets", Feature::Applets),
        ("builder", Feature::Applets),
        ("runs", Feature::Runs),
        ("compute", Feature::Runs),
    ];
    let mut features: BTreeMap<String, bool> = (named.into_iter())
        .map(|(name, feature)| (name.to_string(), resolve(config, &off, feature, None).on))
        .collect();
    // Runs off for every group also hides the job and TES surfaces.
    let forced = matches!(
        config.features.get(&Feature::Runs),
        Some(FeatureMode::ForcedOff)
    );
    if off.contains(&Feature::Runs) || forced {
        features.insert("jobs".to_string(), false);
        features.insert("tes".to_string(), false);
    }
    features
}

async fn realm_descriptor(State(state): State<PortalState>) -> Response {
    crate::routes::federation::descriptor_response(&state.server).await
}

async fn serve_portal(State(state): State<PortalState>, request: Request) -> Response {
    serve_portal_request(&state.server, request).await
}

async fn serve_portal_request(state: &ServerState, request: Request) -> Response {
    let request_path = request.uri().path().to_string();
    if is_reserved_path(&request_path) {
        return StatusCode::NOT_FOUND.into_response();
    }

    let method = request.method().clone();
    if method != Method::GET && method != Method::HEAD {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }

    let portal_dir = match portal_dir(state).await {
        Ok(portal_dir) => portal_dir,
        Err(error) => return error.into_response(),
    };

    let service = ServeDir::new(&portal_dir).append_index_html_on_directories(true);
    match service.oneshot(request).await {
        Ok(response) if response.status() != StatusCode::NOT_FOUND => {
            let mut response = response.into_response();
            apply_cache_headers(&mut response, &request_path, false);
            response
        }
        Ok(_) if request_path.starts_with(ASSETS_PREFIX) => StatusCode::NOT_FOUND.into_response(),
        Ok(_) => serve_index_fallback(&portal_dir, method, &request_path).await,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn serve_index_fallback(
    portal_dir: &std::path::Path,
    method: Method,
    request_path: &str,
) -> Response {
    let request = Request::builder()
        .method(method)
        .uri("/index.html")
        .body(Body::empty())
        .expect("portal fallback request must build");
    match ServeFile::new(portal_dir.join("index.html"))
        .oneshot(request)
        .await
    {
        Ok(response) => {
            let mut response = response.into_response();
            apply_cache_headers(&mut response, request_path, true);
            response
        }
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn apply_cache_headers(response: &mut Response, request_path: &str, fallback_to_index: bool) {
    if response.status() != StatusCode::OK {
        return;
    }

    let value = if request_path.starts_with(ASSETS_PREFIX) && !fallback_to_index {
        IMMUTABLE_CACHE
    } else {
        NO_CACHE
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(value));
}

async fn portal_dir(state: &ServerState) -> Result<PathBuf, PortalServeError> {
    let PortalRuntimeState { status, portal_dir } = state.portal_runtime_state().await;

    if let Some(portal_dir) = portal_dir {
        return Ok(portal_dir);
    }

    if status.mode == "artifact" {
        Err(PortalServeError::Unavailable)
    } else {
        Err(PortalServeError::NotFound)
    }
}

fn is_reserved_path(path: &str) -> bool {
    matches!(path, "/api" | "/api/" | "/info" | "/info/" | "/s3" | "/s3/")
        || path.starts_with("/api/")
        || path.starts_with("/info/")
        || path.starts_with("/s3/")
        || path == "/swagger-ui"
        || path.starts_with("/swagger-ui/")
        || path == "/api-docs"
        || path.starts_with("/api-docs/")
        || path == "/.well-known"
        || path.starts_with("/.well-known/")
}

enum PortalServeError {
    NotFound,
    Unavailable,
}

impl IntoResponse for PortalServeError {
    fn into_response(self) -> Response {
        match self {
            PortalServeError::NotFound => StatusCode::NOT_FOUND,
            PortalServeError::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        }
        .into_response()
    }
}

#[cfg(test)]
#[path = "portal_tests.rs"]
mod tests;
