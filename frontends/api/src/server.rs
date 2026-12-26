//! Builds and runs the REST server: router, security headers, timeouts and listener.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::cors::CorsConfig;
use crate::csp::baseline_security_headers;
use crate::error::ServerSetupError;
use crate::forwarded::DirectOrigin;
use crate::https::check_host;
use crate::https::listener::CombinedListener;
use crate::openapi::ApiDoc;
use crate::routes::{iceberg_router, rest_router};
use crate::server::state::ServerState;
pub use aruna_api_core::server::state;
use aruna_core::listener::HostRoute;
use axum::extract::{DefaultBodyLimit, MatchedPath, Request};
use axum::http::{Method, StatusCode};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Redirect, Response};
use axum::serve::Listener;
use axum::{Extension, Router};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use utoipa_swagger_ui::SwaggerUi;

// Backstop for handler response creation; interactive operations use tighter deadlines.
// Streaming bodies are unbounded, and handler-owned request bodies use exempt routes.
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

// Body-streaming routes: upload duration counts against the handler, so a
// deadline here truncates legitimate slow transfers.
const TIMEOUT_EXEMPT_ROUTES: &[&str] = &[
    "/metadata/rocrate/uploads",
    "/git/{repository}/info/lfs/objects/{oid}",
    "/git/{repository}/{service}",
    "/shares/visit/uploads",
    "/edge/v1/applets/{applet_id}/uploads",
    "/data/vfs/smb/tunnel",
    "/federation/imports",
    "/federation/exports/{job_id}/push",
    // Table work runs several workers in a row, each with its own deadline of up to 300 s;
    // a cut between two of them leaves a table created, collected or committed in part.
    "/data/buckets/{bucket}/tables/import/preview",
    "/data/buckets/{bucket}/tables/{namespace}/{table}/import",
    "/data/buckets/{bucket}/tables/{namespace}/{table}/collect",
    "/data/buckets/{bucket}/tables/{namespace}/{table}/releases",
    "/data/buckets/{bucket}/tables/{namespace}/{table}/ingest",
    "/data/buckets/{bucket}/tables/{namespace}/{table}/compact",
    "/data/sql/jobs",
    "/{prefix}/namespaces/{namespace}/tables/{table}",
];

#[derive(Clone, Debug)]
pub struct Server {
    state: Arc<ServerState>,
    config: ServerConfig,
    api_public_url: Option<String>,
    mcp_enabled: bool,
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub http_addr: SocketAddr,
    pub max_body_size: usize,
    pub cors: CorsConfig,
}

impl Server {
    pub fn new(state: Arc<ServerState>, config: ServerConfig) -> Self {
        Self {
            state,
            config,
            api_public_url: None,
            mcp_enabled: true,
        }
    }

    pub fn with_public_url(mut self, api_public_url: Option<String>) -> Self {
        self.api_public_url = api_public_url;
        self
    }

    pub fn with_mcp_enabled(mut self, mcp_enabled: bool) -> Self {
        self.mcp_enabled = mcp_enabled;
        self
    }

    pub fn build_router(&self) -> Router {
        // Build the main API router
        let api_v1 = Router::new()
            .merge(rest_router(self.state.clone()))
            .layer(from_fn(rest_timeout));

        // Build the root router with body size limit for REST API

        let iceberg = iceberg_router(self.state.clone()).layer(from_fn(rest_timeout));
        let mut router = Router::new()
            .nest("/api/v1", api_v1)
            .nest("/iceberg/v1", iceberg)
            .layer(DefaultBodyLimit::max(self.config.max_body_size))
            .merge(swagger_ui());
        if self.mcp_enabled {
            router = router.merge(crate::mcp::router(
                self.state.clone(),
                &self.config.cors,
                self.api_public_url.as_deref(),
            ));
        }
        // After every merge: a merge swaps the fallback in unwrapped, so the
        // redirect and headers must be layered over the final router.
        let mut router = router
            .layer(from_fn(redirect_swagger))
            .layer(from_fn(baseline_security_headers));
        if let Some(cors_layer) = self.config.cors.rest_layer() {
            router = router.layer(cors_layer);
        }
        // The IP limiter runs before CORS, auth, and extraction so an invalid or
        // expensive attempt still consumes IP capacity.
        let router = router.layer(from_fn_with_state(
            self.state.clone(),
            crate::rate_limit::ip_middleware,
        ));
        // Outermost, so the limiter's refusals and the deadline's timeouts are counted too.
        router.layer(from_fn_with_state(
            self.state.clone(),
            crate::telemetry::request_metrics_middleware,
        ))
    }

    pub async fn run(self, shutdown: CancellationToken) -> Result<(), ServerSetupError> {
        let listener = TcpListener::bind(self.config.http_addr).await?;
        self.run_with_listener(listener, shutdown).await
    }

    /// Serves until `shutdown` is cancelled: the listener stops accepting and
    /// requests already in flight run to completion before this returns.
    pub async fn run_with_listener(
        self,
        listener: impl Into<CombinedListener>,
        shutdown: CancellationToken,
    ) -> Result<(), ServerSetupError> {
        let listener = listener.into();
        let bound_addr = Listener::local_addr(&listener)?;
        self.state
            .register_rest_public(bound_addr, self.api_public_url.as_deref())
            .await;
        if self.mcp_enabled {
            self.state.register_mcp_interface().await;
        }
        let abort_requests = CancellationToken::new();
        let request_abort = abort_requests.clone();
        let _abort_requests = abort_requests.drop_guard();
        let router = self
            .build_router()
            .layer(from_fn(move |request: Request, next: Next| {
                let request_abort = request_abort.clone();
                async move {
                    tokio::select! {
                        biased;
                        _ = request_abort.cancelled() => {
                            StatusCode::SERVICE_UNAVAILABLE.into_response()
                        }
                        response = next.run(request) => response,
                    }
                }
            }));

        // TLS connections get the route's host check; plain ones keep today's router.
        // TLS requests build absolute URLs from the configured API origin, never from `Host`.
        let tls_router = listener.host_check().map(|check| {
            let tls = router.clone();
            let tls = match check.routes().origin(HostRoute::Rest) {
                Some(origin) => tls.layer(Extension(DirectOrigin::new(origin))),
                None => tls,
            };
            tls.layer(from_fn_with_state(check, check_host))
        });
        crate::https::listener::serve_routers(listener, router, tls_router, shutdown)
            .await
            .map_err(|e| ServerSetupError::Runtime(e.to_string()))?;

        Ok(())
    }
}

pub(crate) fn is_exempt(matched: Option<&str>) -> bool {
    matched.is_some_and(|path| {
        TIMEOUT_EXEMPT_ROUTES
            .iter()
            .any(|route| path == *route || path.ends_with(route))
    })
}

async fn rest_timeout(request: Request, next: Next) -> Response {
    let matched = request.extensions().get::<MatchedPath>();
    if is_exempt(matched.map(MatchedPath::as_str)) {
        return next.run(request).await;
    }
    match tokio::time::timeout(REST_REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => StatusCode::REQUEST_TIMEOUT.into_response(),
    }
}

/// Creates Swagger UI for the REST/Admin and S3 OpenAPI specifications.
/// Serves them at `/api-docs/openapi.json` and `/api-docs/s3-openapi.json`.
pub fn swagger_ui() -> SwaggerUi {
    SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi())
}

async fn redirect_swagger(request: Request, next: Next) -> Response {
    let is_alias = matches!(request.uri().path(), "/" | "/api/v1" | "/swagger");
    if (request.method() == Method::GET || request.method() == Method::HEAD) && is_alias {
        return Redirect::temporary("/swagger-ui/").into_response();
    }

    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::{Server, ServerConfig, TIMEOUT_EXEMPT_ROUTES, is_exempt};
    use aruna_core::listener::MAX_BODY_SIZE;
    use axum::Router;
    use axum::body::Body;
    use axum::extract::MatchedPath;
    use axum::http::{Method, Request, StatusCode, header};
    use axum::middleware::{Next, from_fn};
    use axum::routing::{get, post};
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;

    #[tokio::test]
    async fn limiter_precedes_auth() {
        // An unauthenticated request must consume IP capacity: the gate sits
        // outside auth, so router edits that move it inward break this.
        use crate::rate_limit::ApiRateLimits;
        use crate::server::state::ServerState;
        use aruna_core::structs::identity::auth::NodeCapabilities;
        use aruna_core::structs::identity::realm::RealmId;

        let storage = aruna_storage::storage::memory::MemoryStorage::open();
        let realm_id = RealmId::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[5u8; 32])
                .verifying_key()
                .to_bytes(),
        );
        let node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
        let driver_ctx = Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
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
            .await
            .with_rate_limits(ApiRateLimits::for_test(2)),
        );

        let router = Server::new(
            state,
            ServerConfig {
                http_addr: "127.0.0.1:0".parse().unwrap(),
                max_body_size: MAX_BODY_SIZE,
                cors: crate::cors::CorsConfig::default(),
            },
        )
        .build_router();

        let request = || {
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/access/credentials")
                .body(Body::empty())
                .unwrap()
        };
        let first = router.clone().oneshot(request()).await.unwrap();
        assert_ne!(first.status(), StatusCode::TOO_MANY_REQUESTS);
        let _second = router.clone().oneshot(request()).await.unwrap();
        let third = router.oneshot(request()).await.unwrap();
        assert_eq!(third.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn mcp_root_redirects() {
        // The MCP router's guards are route layers: they must never claim the
        // merged fallback, or `/` answers 401 instead of the swagger redirect.
        use crate::server::state::ServerState;
        use aruna_core::structs::identity::auth::NodeCapabilities;
        use aruna_core::structs::identity::realm::RealmId;

        let storage = aruna_storage::storage::memory::MemoryStorage::open();
        let realm_id = RealmId::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[5u8; 32])
                .verifying_key()
                .to_bytes(),
        );
        let node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
        let driver_ctx = Arc::new(aruna_runner::driver::DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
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

        let router = Server::new(
            state,
            ServerConfig {
                http_addr: "127.0.0.1:0".parse().unwrap(),
                max_body_size: MAX_BODY_SIZE,
                cors: crate::cors::CorsConfig::default(),
            },
        )
        .with_mcp_enabled(true)
        .build_router();

        let root = router
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(root.status(), StatusCode::TEMPORARY_REDIRECT);

        let unknown = router
            .oneshot(
                Request::builder()
                    .uri("/definitely-missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn root_redirects_swagger() {
        // The portal has its own listener, so the API origin no longer depends
        // on a Host header to decide that `/` belongs to swagger.
        let router = Router::new()
            .route("/swagger-ui/", get(|| async { StatusCode::OK }))
            .layer(from_fn(super::redirect_swagger));

        for path in ["/", "/api/v1", "/swagger"] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header(header::HOST, "portal.test")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT, "{path}");
            assert_eq!(
                response.headers().get(header::LOCATION).unwrap(),
                "/swagger-ui/"
            );
        }
    }

    #[test]
    fn matches_exempt_route() {
        assert!(is_exempt(Some("/metadata/rocrate/uploads")));
        assert!(is_exempt(Some("/api/v1/metadata/rocrate/uploads")));
        assert!(is_exempt(Some(
            "/api/v1/edge/v1/applets/{applet_id}/uploads"
        )));
        // Both move a whole crate between two realms, with a limit of their own.
        assert!(is_exempt(Some("/api/v1/federation/imports")));
        assert!(is_exempt(Some("/api/v1/federation/exports/{job_id}/push")));
        assert!(!is_exempt(Some("/api/v1/federation/exports")));
        assert!(!is_exempt(Some("/api/v1/metadata/rocrate/imports")));
        assert!(!is_exempt(None));
    }

    #[test]
    fn table_work_exempt() {
        // The workers behind these routes may run 300 s each, and an import reads its upload.
        for route in [
            "/api/v1/data/buckets/{bucket}/tables/import/preview",
            "/api/v1/data/buckets/{bucket}/tables/{namespace}/{table}/import",
            "/api/v1/data/buckets/{bucket}/tables/{namespace}/{table}/collect",
            "/api/v1/data/buckets/{bucket}/tables/{namespace}/{table}/releases",
            "/api/v1/data/buckets/{bucket}/tables/{namespace}/{table}/ingest",
            "/api/v1/data/buckets/{bucket}/tables/{namespace}/{table}/compact",
            "/api/v1/data/sql/jobs",
            "/iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}",
        ] {
            assert!(is_exempt(Some(route)), "{route}");
        }
        assert!(!is_exempt(Some("/api/v1/data/buckets/{bucket}/sql")));
    }

    #[tokio::test]
    async fn nested_matched_path() {
        // The timeout layer sits inside the /api/v1 nest and must still see the
        // route template that drives the exemption.
        let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let probe = seen.clone();
        let inner = Router::new()
            .route(TIMEOUT_EXEMPT_ROUTES[0], post(|| async { StatusCode::OK }))
            .layer(from_fn(move |request: Request<Body>, next: Next| {
                let probe = probe.clone();
                async move {
                    let matched = request
                        .extensions()
                        .get::<MatchedPath>()
                        .map(|matched| matched.as_str().to_string());
                    *probe.lock().unwrap() = matched;
                    next.run(request).await
                }
            }));

        let response = Router::new()
            .nest("/api/v1", inner)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/metadata/rocrate/uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(is_exempt(seen.lock().unwrap().as_deref()));
    }

    #[tokio::test]
    async fn counts_limiter_refusals() {
        // The address limiter answers before any traced route layer; its 429 is still counted
        // once, under the route it refused, and the admitted request is not counted twice.
        use crate::rate_limit::ApiRateLimits;
        let (state, router) = node_router(false, ApiRateLimits::new(1, 1, 60, 60)).await;
        let request = || {
            Request::builder()
                .uri("/api/v1/system/info")
                .body(Body::empty())
                .unwrap()
        };
        let admitted = router.clone().oneshot(request()).await.unwrap();
        let refused = router.oneshot(request()).await.unwrap();
        assert_ne!(admitted.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);

        let body = state.metrics().render();
        let counted = |code: u16| {
            format!(
                "aruna_http_requests_total\
                 {{interface=\"rest\",method=\"GET\",code=\"{code}\"}} 1"
            )
        };
        assert!(
            body.contains(&counted(admitted.status().as_u16())),
            "{body}"
        );
        assert!(body.contains(&counted(429)), "{body}");
        let duration = "aruna_http_request_duration_seconds_count\
                        {interface=\"rest\",op=\"/api/v1/system/info\"} 2";
        assert!(body.contains(duration), "{body}");
    }

    #[tokio::test(start_paused = true)]
    async fn counts_request_timeouts() {
        // The body never ends, so the handler waits until the deadline answers 408 in its place.
        use crate::rate_limit::ApiRateLimits;
        let (state, router) = node_router(true, ApiRateLimits::default()).await;
        let (_writer, reader) = tokio::io::duplex(1);
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/access/onboarding/bootstrap")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(tokio_util::io::ReaderStream::new(reader)))
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);

        let body = state.metrics().render();
        let timeout = "aruna_http_requests_total\
                       {interface=\"rest\",method=\"POST\",code=\"408\"} 1";
        assert!(body.contains(timeout), "{body}");
        let duration = "aruna_http_request_duration_seconds_count\
                        {interface=\"rest\",op=\"/api/v1/access/onboarding/bootstrap\"} 1";
        assert!(body.contains(duration), "{body}");
    }

    #[tokio::test]
    async fn rejections_answer_json() {
        use crate::rate_limit::ApiRateLimits;
        let (_, router) = node_router(false, ApiRateLimits::default()).await;
        let peer = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
        let answer = async |method: Method, uri: &str, content_type: &str, body: &str| {
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::CONTENT_TYPE, content_type)
                .extension(axum::extract::ConnectInfo(peer))
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            let status = response.status().as_u16();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let body: serde_json::Value = serde_json::from_str(&text).expect(&text);
            (status, body)
        };
        let json = "application/json";

        let (status, body) = answer(Method::GET, "/api/v1/metadata?limit=abc", json, "").await;
        assert_eq!((status, body["code"].as_str()), (400, Some("Bad request")));
        assert!(body["error"].as_str().unwrap().contains("limit"), "{body}");

        let resolve = "/api/v1/resolve/example?here=invalid";
        let (status, body) = answer(Method::GET, resolve, json, "").await;
        assert_eq!((status, &body["status_code"]), (400, &400.into()));

        let tasks = "/api/v1/ga4gh/tes/v1/tasks";
        for (content_type, expected) in [(json, 400), ("text/plain", 415)] {
            let (status, body) =
                answer(Method::POST, tasks, content_type, r#"{"executors":1}"#).await;
            assert_eq!((status, &body["status_code"]), (expected, &expected.into()));
            assert!(body["msg"].is_string(), "{body}");
        }
    }

    /// A text and a Git push of the documented size pass the transport and reach their routes.
    #[tokio::test]
    async fn takes_full_bodies() {
        use crate::rate_limit::ApiRateLimits;
        use aruna_core::structs::identity::auth::{Actor, SessionKind};
        use aruna_core::user::id::UserId;
        use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
        use aruna_ops_identity::session::create::{CreateSessionConfig, CreateSessionOperation};
        use aruna_runner::driver::drive;
        let (state, router) = node_router(true, ApiRateLimits::default()).await;
        let realm_id = state.get_realm_id();
        let realm = CreateRealmConfig {
            actor: Actor {
                node_id: state.get_node_id(),
                user_id: UserId::nil(realm_id),
                realm_id,
            },
            realm_description: "Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        };
        drive(CreateRealmOperation::new(realm), &state.get_ctx())
            .await
            .unwrap();
        let now = aruna_core::time::unix_timestamp_secs();
        let session = CreateSessionOperation::new(CreateSessionConfig {
            time: now,
            expiry: now + 600,
            user_id: UserId::local(ulid::Ulid::from_bytes([9u8; 16]), realm_id),
            realm_id,
            node_capabilities: state.node_capabilities().clone(),
            kind: SessionKind::Portal,
            label: None,
            name: None,
            restrictions: None,
            via: None,
            auth_time: None,
            cutoff: None,
        });
        let created = drive(session, &state.get_ctx()).await.unwrap();
        let bearer = format!("Bearer {}", created.token.expose());
        let text_body = serde_json::json!({
            "key": "a.txt",
            "text": "a".repeat(1024 * 1024),
        })
        .to_string();
        let text_request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/data/buckets/missing/objects/text")
            .header(header::AUTHORIZATION, &bearer)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(text_body))
            .unwrap();
        let text_response = router.clone().oneshot(text_request).await.unwrap();
        assert_eq!(text_response.status(), StatusCode::NOT_FOUND);
        let push_uri = format!("/api/v1/metadata/{}/git/push", ulid::Ulid::nil());
        let push_request = Request::builder()
            .method(Method::POST)
            .uri(push_uri)
            .header(header::AUTHORIZATION, &bearer)
            .body(Body::from(vec![0u8; 4 * 1024 * 1024]))
            .unwrap();
        let push_response = router.oneshot(push_request).await.unwrap();
        assert_eq!(push_response.status(), StatusCode::BAD_REQUEST);
    }

    /// The composed router of a fresh in-memory node, a management node when `management` is set.
    async fn node_router(
        management: bool,
        limits: crate::rate_limit::ApiRateLimits,
    ) -> (Arc<crate::server::state::ServerState>, Router) {
        use aruna_core::structs::identity::auth::NodeCapabilities;
        use aruna_core::structs::identity::realm::RealmId;
        let key = ed25519_dalek::SigningKey::from_bytes(&[5u8; 32]);
        let realm_id = RealmId::from_bytes(key.verifying_key().to_bytes());
        let capabilities = match management {
            true => NodeCapabilities::management_node(key).unwrap(),
            false => NodeCapabilities::user_node(realm_id).unwrap(),
        };
        let storage = aruna_storage::storage::memory::MemoryStorage::open();
        let state = crate::tests::routes::test_state(
            Arc::new(aruna_runner::testing::test_context(storage)),
            realm_id,
            iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
            capabilities,
        )
        .await;
        let state = Arc::new(state.with_rate_limits(limits));
        let config = ServerConfig {
            http_addr: "127.0.0.1:0".parse().unwrap(),
            max_body_size: MAX_BODY_SIZE,
            cors: crate::cors::CorsConfig::default(),
        };
        (state.clone(), Server::new(state, config).build_router())
    }
}
