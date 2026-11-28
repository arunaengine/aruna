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
mod tests {
    use super::{IMMUTABLE_CACHE, NO_CACHE, PortalConfig, serve_portal_request};
    use crate::cors::CorsConfig;
    use crate::csp::PortalCspConfig;
    use crate::server::state::ServerState;
    use crate::server::{Server, ServerConfig};
    use aruna_core::effects::StorageEffect;
    use aruna_core::federation::{
        AcceptedRealms, FederationSettings, RealmDescriptor, RegistrationMode, Signed,
    };
    use aruna_core::keys::generate_signing_key;
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::listener::MAX_BODY_SIZE;
    use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::identity::realm::{OidcProviderConfig, RealmConfigDocument, RealmId};
    use aruna_core::user::id::UserId;
    use aruna_ops_identity::document_repository::GetConfigOperation;
    use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_scheduler::TaskHandle;
    use aruna_storage::storage;
    use aruna_wire::info::PortalStatus;
    use aruna_wire::portal::LegalSource;
    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use axum::http::{Method, StatusCode, header};
    use axum::routing::get;
    use axum::{Json, Router};
    use std::sync::Arc;
    use tempfile::{TempDir, tempdir};
    use tokio::net::TcpListener;
    use tower::ServiceExt;
    use ulid::Ulid;
    use url::Url;

    async fn setup_state() -> (Arc<ServerState>, TempDir) {
        let tempdir = tempdir().unwrap();
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = Arc::new(DriverContext {
            storage_handle,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: Some(TaskHandle::new()),
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });

        let realm_signing_key = generate_signing_key();
        let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
        let node_id = iroh::SecretKey::generate().public();

        let state = Arc::new(
            ServerState::new(
                driver_ctx,
                realm_id,
                node_id,
                NodeCapabilities::user_node(realm_id).unwrap(),
                false,
                None,
                aruna_runner::jobs::runtime::JobsRuntime::new(),
            )
            .await,
        );

        (state, tempdir)
    }

    const TEST_API_URL: &str = "http://127.0.0.1:8080";

    /// Realm config with an OIDC provider, an S3 interface and an installed
    /// portal: everything the served policy derives its origins from.
    async fn setup_serving_node(portal_dir: &std::path::Path) -> (Router, TempDir, String) {
        let (state, tempdir) = setup_state().await;
        let realm_id = state.get_realm_id();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let discovery_origin = format!("http://{}", listener.local_addr().unwrap());
        let discovery_url = format!("{discovery_origin}/.well-known/openid-configuration");
        let discovery_router = Router::new().route(
            "/.well-known/openid-configuration",
            get(|| async {
                Json(serde_json::json!({
                    "token_endpoint": "https://tokens.test/oauth2/token"
                }))
            }),
        );
        tokio::spawn(async move {
            axum::serve(listener, discovery_router).await.unwrap();
        });
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: Actor {
                    node_id: state.get_node_id(),
                    user_id: UserId::local(Ulid::generate(), realm_id),
                    realm_id,
                },
                realm_description: "Realm".to_string(),
                oidc_providers: vec![OidcProviderConfig {
                    id: "main".to_string(),
                    issuer: "https://issuer.test/realms/aruna".to_string(),
                    audience: "aruna".to_string(),
                    discovery_url,
                }],
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            }),
            &state.get_ctx(),
        )
        .await
        .unwrap();
        state
            .register_s3_interface("127.0.0.1:9000".parse().unwrap(), "https://s3.test")
            .await;

        std::fs::create_dir_all(portal_dir.join("assets")).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        std::fs::write(portal_dir.join("assets/app.js"), "console.log('portal');").unwrap();
        enable_portal(&state, portal_dir).await;

        let router = super::router(
            state,
            PortalConfig {
                api_public_url: TEST_API_URL.to_string(),
                csp: PortalCspConfig::new(vec!["https://peer.test/".to_string()]),
                registry_url: None,
                login: None,
                landing: true,
                legal: Vec::new(),
            },
        );

        (router, tempdir, discovery_origin)
    }

    /// The REST listener no longer merges the portal, so its baseline headers
    /// need a router of their own.
    async fn setup_api_router() -> (Router, TempDir) {
        let (state, tempdir) = setup_state().await;
        let router = Server::new(
            state,
            ServerConfig {
                http_addr: "127.0.0.1:0".parse().unwrap(),
                max_body_size: MAX_BODY_SIZE,
                cors: CorsConfig::default(),
            },
        )
        .build_router();
        (router, tempdir)
    }

    async fn enable_portal(state: &ServerState, dir: &std::path::Path) {
        state
            .set_portal_dir(
                PortalStatus {
                    installed: true,
                    mode: "artifact".to_string(),
                    version: Some("test".to_string()),
                    source: None,
                    url: Some("https://example.test/portal.tar.gz".to_string()),
                    checksum: Some("0".repeat(64)),
                    fetched_at: None,
                    last_error: None,
                },
                dir.to_path_buf(),
            )
            .await;
    }

    fn request(method: Method, path: &str) -> Request {
        Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn portal_serves_assets() {
        let (state, tempdir) = setup_state().await;
        let portal_dir = tempdir.path().join("portal");
        std::fs::create_dir_all(portal_dir.join("assets")).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        std::fs::write(portal_dir.join("assets/app.js"), "console.log('portal');").unwrap();
        enable_portal(&state, &portal_dir).await;

        let index = serve_portal_request(&state, request(Method::GET, "/")).await;
        assert_eq!(index.status(), StatusCode::OK);
        assert_eq!(
            index.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html"
        );
        assert_eq!(
            index.headers().get(header::CACHE_CONTROL).unwrap(),
            NO_CACHE
        );
        let body = to_bytes(index.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"<html>portal</html>");

        let asset = serve_portal_request(&state, request(Method::GET, "/assets/app.js")).await;
        assert_eq!(asset.status(), StatusCode::OK);
        assert_eq!(
            asset.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/javascript"
        );
        assert_eq!(
            asset.headers().get(header::CACHE_CONTROL).unwrap(),
            IMMUTABLE_CACHE
        );
        let body = to_bytes(asset.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"console.log('portal');");
    }

    #[tokio::test]
    async fn portal_compresses_assets() {
        let tempdir = tempdir().unwrap();
        let portal_dir = tempdir.path().join("portal");
        let (router, _state_dir, _discovery_origin) = setup_serving_node(&portal_dir).await;
        std::fs::write(
            portal_dir.join("assets/app.js"),
            "console.log('portal');".repeat(256),
        )
        .unwrap();

        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/assets/app.js")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip"
        );
    }

    #[tokio::test]
    async fn portal_falls_back() {
        let (state, tempdir) = setup_state().await;
        let portal_dir = tempdir.path().join("portal");
        std::fs::create_dir_all(&portal_dir).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, &portal_dir).await;

        let response =
            serve_portal_request(&state, request(Method::GET, "/groups/test-group")).await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            NO_CACHE
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"<html>portal</html>");
    }

    #[tokio::test]
    async fn missing_assets_fail() {
        let (state, tempdir) = setup_state().await;
        let portal_dir = tempdir.path().join("portal");
        std::fs::create_dir_all(&portal_dir).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, &portal_dir).await;

        let response =
            serve_portal_request(&state, request(Method::GET, "/assets/missing.js")).await;

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(response.headers().get(header::CACHE_CONTROL).is_none());
    }

    #[tokio::test]
    async fn carries_api_url() {
        // The SPA is served from its own origin, so the advertised API base has
        // to be absolute and the root has to answer with the SPA document.
        let tempdir = tempdir().unwrap();
        let (router, _state_dir, _discovery_origin) =
            setup_serving_node(&tempdir.path().join("portal")).await;

        let response = router
            .clone()
            .oneshot(request(Method::GET, "/portal-config.json"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let config: serde_json::Value = serde_json::from_slice(&body).unwrap();
        // Realm level feature flags only; no group's state reaches this unauthenticated file.
        let features = serde_json::json!({
            "applets": false, "automations": false, "builder": false, "compute": true, "runs": true, "workflows": false
        });
        assert_eq!(
            config,
            serde_json::json!({ "apiBaseUrl": format!("{TEST_API_URL}/api/v1"), "features": features })
        );

        let index = router.oneshot(request(Method::GET, "/")).await.unwrap();
        assert_eq!(index.status(), StatusCode::OK);
        let body = to_bytes(index.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"<html>portal</html>");
    }

    struct Idle;

    #[async_trait::async_trait]
    impl aruna_core::workflow::WorkflowHost for Idle {
        async fn serve(
            &self,
            effect: aruna_core::workflow::WorkflowEffect,
        ) -> aruna_core::workflow::WorkflowAnswer {
            effect.unavailable()
        }
    }

    #[tokio::test]
    async fn names_workflow_feature() {
        let (state, _dir) = setup_state().await;
        assert!(super::node_features(&state, None).is_empty());
        let mut context = (*state.get_ctx()).clone();
        let registry =
            aruna_compute::registry::ExecutorRegistry::new().with_workflow(Arc::new(Idle));
        context.compute_handle = Some(Arc::new(registry));
        let state = ServerState::new(
            Arc::new(context),
            state.get_realm_id(),
            state.get_node_id(),
            NodeCapabilities::user_node(state.get_realm_id()).unwrap(),
            false,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await;
        let features = super::node_features(&state, None);
        assert_eq!(
            serde_json::to_value(&features).unwrap(),
            serde_json::json!({"workflows": true})
        );
        // With the realm config the flags are realm level, with the older names beside them.
        let mut config = RealmConfigDocument::new(state.get_realm_id(), Vec::new(), 3);
        config
            .features
            .insert(Feature::Runs, FeatureMode::ForcedOff);
        let features = super::node_features(&state, Some(&config));
        assert_eq!(
            serde_json::to_value(&features).unwrap(),
            serde_json::json!({
                "workflows": false, "automations": false, "applets": false, "builder": false,
                "runs": false, "compute": false, "jobs": false, "tes": false
            })
        );
    }

    async fn registry_url(router: Router) -> serde_json::Value {
        let response = router
            .oneshot(request(Method::GET, "/portal-config.json"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["registryUrl"].clone()
    }

    #[tokio::test]
    async fn serves_login_options() {
        let tempdir = tempdir().unwrap();
        let (state, _state_dir) = setup_state().await;
        std::fs::write(tempdir.path().join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, tempdir.path()).await;
        let login: super::PortalLogin = serde_json::from_value(serde_json::json!({
            "options": [
                {"name": "Example SSO", "params": {"kc_idp_hint": "example"}},
                {"name": "Upstream", "provider": "up", "bridge": "https://bridge.example/up"}
            ],
            "accountUrl": "https://idp.example.org/account"
        }))
        .unwrap();
        let router = super::router(
            state,
            PortalConfig {
                api_public_url: TEST_API_URL.to_string(),
                csp: PortalCspConfig::new(Vec::new()),
                registry_url: None,
                login: Some(login),
                landing: true,
                legal: Vec::new(),
            },
        );

        let response = router
            .oneshot(request(Method::GET, "/portal-config.json"))
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let config: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            config["login"],
            serde_json::json!({
                "options": [
                    {"name": "Example SSO", "params": {"kc_idp_hint": "example"}},
                    {"name": "Upstream", "provider": "up", "bridge": "https://bridge.example/up"}
                ],
                "accountUrl": "https://idp.example.org/account"
            })
        );
    }

    #[tokio::test]
    async fn serves_legal_documents() {
        let tempdir = tempdir().unwrap();
        let (state, _state_dir) = setup_state().await;
        std::fs::write(tempdir.path().join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, tempdir.path()).await;
        let document = |label: &str, source| super::LegalDocument {
            label: label.to_string(),
            source,
        };
        let router = super::router(
            state,
            PortalConfig {
                api_public_url: TEST_API_URL.to_string(),
                csp: PortalCspConfig::new(Vec::new()),
                registry_url: None,
                login: None,
                landing: false,
                legal: vec![
                    document(
                        "Imprint",
                        LegalSource::Url("https://example.org/imprint".to_string()),
                    ),
                    document("Privacy", LegalSource::Markdown("# Privacy\n".to_string())),
                ],
            },
        );

        let response = router
            .oneshot(request(Method::GET, "/portal-config.json"))
            .await
            .unwrap();
        assert_eq!(response.headers()[header::CACHE_CONTROL], NO_CACHE);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let config: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(config["landing"], serde_json::json!(false));
        assert_eq!(
            config["legal"],
            serde_json::json!([
                {"label": "Imprint", "url": "https://example.org/imprint"},
                {"label": "Privacy", "markdown": "# Privacy\n"}
            ])
        );
    }

    #[tokio::test]
    async fn serves_registry_url() {
        // The realm picker reads the registry from the settings, and the node default while unset.
        let tempdir = tempdir().unwrap();
        let (state, _state_dir) = setup_state().await;
        let realm_id = state.get_realm_id();
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: UserId::nil(realm_id),
            realm_id,
        };
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: actor.clone(),
                realm_description: "Realm".to_string(),
                oidc_providers: vec![],
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            }),
            &state.get_ctx(),
        )
        .await
        .unwrap();
        std::fs::write(tempdir.path().join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, tempdir.path()).await;
        let router = super::router(
            state.clone(),
            PortalConfig {
                api_public_url: TEST_API_URL.to_string(),
                csp: PortalCspConfig::new(Vec::new()),
                registry_url: Some("https://default.example.org/".to_string()),
                login: None,
                landing: true,
                legal: Vec::new(),
            },
        );
        assert_eq!(
            registry_url(router.clone()).await,
            "https://default.example.org/"
        );

        let mut config = drive(GetConfigOperation::new(realm_id), &state.get_ctx())
            .await
            .unwrap();
        let descriptor = RealmDescriptor {
            realm_id,
            name: "Realm".to_string(),
            description: String::new(),
            api_url: Url::parse("https://api.example.org/api/v1").unwrap(),
            portal_url: Url::parse("https://portal.example.org/").unwrap(),
            contact: None,
            login_providers: Vec::new(),
            issued_at: 1,
        };
        let signer = NodeCapabilities::management_node(generate_signing_key()).unwrap();
        config.federation = Some(FederationSettings {
            name: descriptor.name.clone(),
            description: String::new(),
            contact: None,
            login_providers: Vec::new(),
            api_url: descriptor.api_url.clone(),
            portal_url: descriptor.portal_url.clone(),
            registry_url: Some(Url::parse("https://registry.example.org/").unwrap()),
            registration: RegistrationMode::Enabled,
            accepted_realms: AcceptedRealms::None,
            descriptor: Signed::sign(descriptor, &signer).unwrap(),
        });
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE.to_string(),
                key: realm_id.as_bytes().to_vec().into(),
                value: config.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;
        assert_eq!(
            registry_url(router.clone()).await,
            "https://registry.example.org/"
        );

        // A cleared URL in the settings means no registry, not the node default.
        if let Some(settings) = config.federation.as_mut() {
            settings.registry_url = None;
        }
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE.to_string(),
                key: realm_id.as_bytes().to_vec().into(),
                value: config.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;
        assert_eq!(registry_url(router).await, serde_json::Value::Null);
    }

    #[test]
    fn url_joins_once() {
        // The API base keeps exactly one /api/v1, with or without a trailing slash.
        assert_eq!(
            super::api_base_url("https://api.test/"),
            "https://api.test/api/v1"
        );
        assert_eq!(
            super::api_base_url("https://api.test"),
            "https://api.test/api/v1"
        );
    }

    #[tokio::test]
    async fn disabled_portal_unavailable() {
        let (state, _tempdir) = setup_state().await;

        let disabled = serve_portal_request(&state, request(Method::GET, "/")).await;
        assert_eq!(disabled.status(), StatusCode::NOT_FOUND);

        state
            .set_portal_status(PortalStatus {
                installed: false,
                mode: "artifact".to_string(),
                version: None,
                source: None,
                url: Some("https://example.test/portal.tar.gz".to_string()),
                checksum: Some("0".repeat(64)),
                fetched_at: None,
                last_error: None,
            })
            .await;

        let unavailable = serve_portal_request(&state, request(Method::GET, "/")).await;
        assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn fallback_preserves_routes() {
        let (state, tempdir) = setup_state().await;
        let portal_dir = tempdir.path().join("portal");
        std::fs::create_dir_all(&portal_dir).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        enable_portal(&state, &portal_dir).await;

        for path in [
            "/api/v1/missing",
            "/api-docs/openapi.json",
            "/swagger-ui/missing",
            "/s3/missing",
            "/info",
            "/.well-known/openid-configuration",
        ] {
            let response = serve_portal_request(&state, request(Method::GET, path)).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert!(body.is_empty(), "{path}");
        }

        let response = serve_portal_request(&state, request(Method::POST, "/api/v1/missing")).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn portal_sets_headers() {
        let tempdir = tempdir().unwrap();
        let (router, _state_dir, _discovery_origin) =
            setup_serving_node(&tempdir.path().join("portal")).await;

        for path in [
            "/",
            "/groups/test-group",
            "/assets/app.js",
            "/portal-config.json",
        ] {
            let response = router
                .clone()
                .oneshot(request(Method::GET, path))
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let headers = response.headers();
            let policy = headers
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap_or_else(|| panic!("{path} has no policy"))
                .to_str()
                .unwrap();
            assert!(policy.contains("default-src 'self'"), "{path}: {policy}");
            assert!(
                policy.contains("script-src 'self' 'wasm-unsafe-eval'"),
                "{path}: {policy}"
            );
            assert!(policy.contains("frame-src blob:;"), "{path}: {policy}");
            assert!(
                policy.contains("frame-ancestors 'none'"),
                "{path}: {policy}"
            );
            assert_eq!(
                headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
                "nosniff"
            );
            assert_eq!(headers.get(header::REFERRER_POLICY).unwrap(), "no-referrer");
            assert_eq!(headers.get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
            assert_eq!(
                headers.get("cross-origin-opener-policy").unwrap(),
                "same-origin-allow-popups"
            );
        }
        let response = router
            .clone()
            .oneshot(request(Method::GET, "/federation/login"))
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get("cross-origin-opener-policy")
                .unwrap(),
            "unsafe-none"
        );
        let signin = router
            .oneshot(request(Method::GET, "/applets/signin"))
            .await
            .unwrap();
        assert_eq!(
            signin.headers().get("cross-origin-opener-policy").unwrap(),
            "unsafe-none"
        );
    }

    #[tokio::test]
    async fn portal_applet_headers() {
        let tempdir = tempdir().unwrap();
        let portal_dir = tempdir.path().join("portal");
        std::fs::create_dir_all(&portal_dir).unwrap();
        std::fs::write(portal_dir.join("index.html"), "<html>portal</html>").unwrap();
        let (base, _state_dir) = setup_state().await;
        let hosting = aruna_core::applet::settings::HostingSettings {
            applet_domain: "apps.example.net".into(),
            edge_key_sha256: [1; 32],
            custom_domains: true,
            guests: false,
            embedding: false,
            max_origins: 8,
            portal_origin: Some("https://portal.example.org".into()),
            protected_hosts: Vec::new(),
        };
        let state = Arc::new(
            ServerState::new(
                base.get_ctx(),
                base.get_realm_id(),
                base.get_node_id(),
                NodeCapabilities::user_node(base.get_realm_id()).unwrap(),
                false,
                None,
                aruna_runner::jobs::runtime::JobsRuntime::new(),
            )
            .await
            .with_applets(aruna_core::applet::settings::AppletSettings {
                hosting: Some(hosting),
                building: None,
            }),
        );
        enable_portal(&state, &portal_dir).await;
        let make_router = || {
            super::router(
                state.clone(),
                PortalConfig {
                    api_public_url: TEST_API_URL.to_string(),
                    csp: PortalCspConfig::new(Vec::new()),
                    registry_url: None,
                    login: None,
                    landing: true,
                    legal: Vec::new(),
                },
            )
        };
        // Without a readable realm config, applet wildcard framing fails closed.
        let uninit = make_router()
            .oneshot(request(Method::GET, "/"))
            .await
            .unwrap();
        let uninit_csp = uninit
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            !uninit_csp.contains("apps.example.net"),
            "missing realm config must fail closed: {uninit_csp}"
        );

        // With a clean realm config, applet wildcard framing is emitted.
        let realm_id = state.get_realm_id();
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id: state.get_node_id(),
            user_id: aruna_core::user::id::UserId::nil(realm_id),
            realm_id,
        };
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE.to_string(),
                key: realm_id.as_bytes().to_vec().into(),
                value: config.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;
        let response = make_router()
            .oneshot(request(Method::GET, "/"))
            .await
            .unwrap();
        let policy = response
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            policy.contains("frame-src blob: https://*.apps.example.net;"),
            "{policy}"
        );

        // With a conflicting OIDC provider on the same site, framing is omitted again.
        config
            .oidc_providers
            .push(aruna_core::structs::identity::realm::OidcProviderConfig {
                id: "idp".into(),
                issuer: "https://auth.example.net/realms/main".into(),
                audience: "client".into(),
                discovery_url: "https://auth.example.net/.well-known/openid-configuration".into(),
            });
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE.to_string(),
                key: realm_id.as_bytes().to_vec().into(),
                value: config.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;
        let blocked = make_router()
            .oneshot(request(Method::GET, "/"))
            .await
            .unwrap();
        let blocked_csp = blocked
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(!blocked_csp.contains("apps.example.net"), "{blocked_csp}");
    }

    #[tokio::test]
    async fn lists_connect_origins() {
        let tempdir = tempdir().unwrap();
        let (router, _state_dir, discovery_origin) =
            setup_serving_node(&tempdir.path().join("portal")).await;

        let response = router.oneshot(request(Method::GET, "/")).await.unwrap();

        let policy = response
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let connect_src = policy
            .split("; ")
            .find(|directive| directive.starts_with("connect-src "))
            .unwrap();
        assert!(connect_src.contains("'self'"), "{connect_src}");
        assert!(connect_src.contains("https://s3.test"), "{connect_src}");
        assert!(connect_src.contains("https://issuer.test"), "{connect_src}");
        assert!(connect_src.contains(&discovery_origin), "{connect_src}");
        assert!(connect_src.contains("https://tokens.test"), "{connect_src}");
        assert!(connect_src.contains("https://peer.test"), "{connect_src}");
        assert!(connect_src.contains(TEST_API_URL), "{connect_src}");

        let img_src = policy
            .split("; ")
            .find(|directive| directive.starts_with("img-src "))
            .unwrap();
        assert!(img_src.contains("blob:"), "{img_src}");
        assert!(img_src.contains("https://s3.test"), "{img_src}");
        assert!(img_src.contains(TEST_API_URL), "{img_src}");
    }

    #[tokio::test]
    async fn api_routes_baseline() {
        // API and swagger get the anti-clickjacking baseline, but not the strict portal CSP.
        let (router, _state_dir) = setup_api_router().await;

        for path in ["/api/v1/system/info", "/api-docs/openapi.json"] {
            let response = router
                .clone()
                .oneshot(request(Method::GET, path))
                .await
                .unwrap();

            let headers = response.headers();
            assert_eq!(
                headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
                "nosniff",
                "{path}"
            );
            assert_eq!(
                headers.get(header::X_FRAME_OPTIONS).unwrap(),
                "DENY",
                "{path}"
            );
            let policy = headers
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap_or_else(|| panic!("{path} has no policy"))
                .to_str()
                .unwrap();
            assert!(
                policy.contains("frame-ancestors 'none'"),
                "{path}: {policy}"
            );
            assert!(!policy.contains("script-src"), "{path}: {policy}");
        }
    }
}
