//! Tests the portal listener: assets, compression, fallback, config values and headers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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

    let response = serve_portal_request(&state, request(Method::GET, "/groups/test-group")).await;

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

    let response = serve_portal_request(&state, request(Method::GET, "/assets/missing.js")).await;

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
    let registry = aruna_compute::registry::ExecutorRegistry::new().with_workflow(Arc::new(Idle));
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
            key_space: REALM_CONFIG_KEYSPACE,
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
            key_space: REALM_CONFIG_KEYSPACE,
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
            key_space: REALM_CONFIG_KEYSPACE,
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
            key_space: REALM_CONFIG_KEYSPACE,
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
