//! Tests that the relay middleware forwards to a management node, whatever hop header a client
//! sends, and refuses a call that would circle.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::auth::handle_token;
use crate::error::TokenError;
use crate::routes::management_relay::{RELAY_HOP_HEADER, healthy_first, relay_middleware};
use crate::server::state::ServerState;
use aruna_core::keyspaces::{MANAGEMENT_URL_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, SessionKind};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::user::id::UserId;
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_ops_identity::session::create::{CreateSessionConfig, CreateSessionOperation};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum::routing::post;
use ed25519_dalek::SigningKey;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt;
use ulid::Ulid;

struct Fixture {
    _dir: TempDir,
    state: Arc<ServerState>,
}

async fn write_row(state: &ServerState, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    crate::tests::routes::write_fixture(state, key_space, key.into(), value.into()).await;
}

async fn setup(installed: Vec<String>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes(
        SigningKey::from_bytes(&[7u8; 32])
            .verifying_key()
            .to_bytes(),
    );
    let node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let owner = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
    let state = Arc::new(
        ServerState::new(
            Arc::new(DriverContext {
                storage_handle: storage,
                net_handle: None,
                blob_handle: None,
                graph_handle: None,
                task_handle: Some(TaskHandle::new()),
                compute_handle: None,
                outbound_handle: None,
                vfs_handle: None,
                jobs_runtime: None,
                query_handle: None,
            }),
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await,
    );
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::User { owner });
    write_row(
        &state,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    )
    .await;
    if !installed.is_empty() {
        write_row(
            &state,
            MANAGEMENT_URL_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            postcard::to_allocvec(&installed).unwrap(),
        )
        .await;
    }
    Fixture { _dir: dir, state }
}

fn relay_app(state: Arc<ServerState>) -> Router {
    Router::new()
        .route("/access/token", get(|| async { StatusCode::IM_A_TEAPOT }))
        .layer(from_fn_with_state(state.clone(), relay_middleware))
        .with_state(state)
}

async fn fake_upstream() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new().fallback(|| async {
        (
            [(header::CONTENT_TYPE, "application/json")],
            "{\"relayed\":true}",
        )
    });
    let handle = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .await
            .unwrap();
    });
    (format!("http://{address}"), handle)
}

fn token_request() -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri("/access/token")
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn relays_to_management() {
    let (upstream, handle) = fake_upstream().await;
    let fixture = setup(vec![upstream]).await;
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&body[..], b"{\"relayed\":true}");
    handle.abort();
}

#[tokio::test]
async fn stopped_management_skipped() {
    // An ingress answers 503 for a stopped management node; the next one mints the token.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stopped = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(|| async { StatusCode::SERVICE_UNAVAILABLE });
    let ingress = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .await
            .unwrap();
    });
    let (upstream, handle) = fake_upstream().await;
    let fixture = setup(vec![stopped.clone(), upstream.clone()]).await;
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&body[..], b"{\"relayed\":true}");
    // The ingress may wait for the stopped node first, so the next call skips it until last.
    let cache = fixture.state.management_url_cache().read().await;
    assert_eq!(
        healthy_first(cache.urls.clone(), &cache.failed),
        [upstream, stopped]
    );
    drop(cache);
    ingress.abort();
    handle.abort();
}

#[tokio::test]
async fn refused_target_demoted() {
    // A bound socket that never listens keeps its port reserved while connections are refused.
    let reserved = tokio::net::TcpSocket::new_v4().unwrap();
    reserved.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let refused = format!("http://{}", reserved.local_addr().unwrap());
    let (upstream, handle) = fake_upstream().await;
    let fixture = setup(vec![refused.clone(), upstream.clone()]).await;
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    // The next call tries the healthy target first and the refused one only after it.
    let cache = fixture.state.management_url_cache().read().await;
    let order = healthy_first(cache.urls.clone(), &cache.failed);
    assert_eq!(order, [upstream, refused]);
    drop(cache);
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(reserved);
    handle.abort();
}

#[tokio::test]
async fn relays_preconditions() {
    // Precondition headers reach the management node and its `ETag` comes back.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(|headers: HeaderMap| async move {
        let unset = headers[header::IF_NONE_MATCH].to_str().unwrap().to_string();
        ([(header::ETAG, headers[header::IF_MATCH].clone())], unset)
    });
    let handle = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .await
            .unwrap();
    });
    let fixture = setup(vec![upstream]).await;
    let request = Request::builder()
        .method("GET")
        .uri("/access/token")
        .header(header::IF_MATCH, "\"abc\"")
        .header(header::IF_NONE_MATCH, "*")
        .body(Body::empty())
        .unwrap();
    let response = relay_app(fixture.state.clone())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.headers()[header::ETAG], "\"abc\"");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&body[..], b"*");
    handle.abort();
}

#[tokio::test]
async fn keeps_api_prefix() {
    // In production the relay runs inside the `/api/v1` nest; the target still needs the prefix.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(|uri: axum::http::Uri| async move { uri.path().to_string() });
    let handle = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .await
            .unwrap();
    });
    let fixture = setup(vec![upstream]).await;
    let request = Request::builder()
        .method("GET")
        .uri("/api/v1/access/token")
        .body(Body::empty())
        .unwrap();
    let response = Router::new()
        .nest("/api/v1", relay_app(fixture.state.clone()))
        .oneshot(request)
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&body[..], b"/api/v1/access/token");
    handle.abort();
}

/// A reply cut off after the management node answered may already be applied: `relay_failed`.
#[tokio::test]
async fn truncated_reply_failed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0u8; 1024];
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = stream.read(&mut buffer).await.unwrap();
            assert!(read > 0, "the relay closed before its request ended");
            request.extend_from_slice(&buffer[..read]);
        }
        let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npartial";
        stream.write_all(reply).await.unwrap();
    });
    let fixture = setup(vec![format!("http://{address}")]).await;
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: crate::error::ErrorResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(body.code.as_deref(), Some("relay_failed"));
    handle.await.unwrap();
}

#[tokio::test]
async fn no_management_target() {
    // A resolved realm config with no reachable management node answers 503.
    let fixture = setup(Vec::new()).await;
    let response = relay_app(fixture.state.clone())
        .oneshot(token_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn late_target_found() {
    // A node that just joined learns the management nodes after its first requests.
    let fixture = setup(Vec::new()).await;
    let app = relay_app(fixture.state.clone());
    let response = app.clone().oneshot(token_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let (upstream, handle) = fake_upstream().await;
    write_row(
        &fixture.state,
        MANAGEMENT_URL_KEYSPACE,
        fixture.state.get_realm_id().as_bytes().to_vec(),
        postcard::to_allocvec(&vec![upstream]).unwrap(),
    )
    .await;
    let response = app.oneshot(token_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    handle.abort();
}

#[tokio::test]
async fn client_hop_ignored() {
    // A device passes registration, merges and attaches on even when a client claims a hop;
    // the management node sees the claimed hop with this node appended.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(|headers: HeaderMap| async move {
        headers[RELAY_HOP_HEADER].to_str().unwrap().to_string()
    });
    let handle = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .await
            .unwrap();
    });
    let fixture = setup(vec![upstream]).await;
    let local = || async { StatusCode::IM_A_TEAPOT };
    let routes = [
        "/access/users/register",
        "/access/users/me/merge",
        "/access/users/me/subjects",
    ];
    let mut device = Router::new();
    for route in routes {
        device = device.route(route, post(local));
    }
    let device = device
        .layer(from_fn_with_state(fixture.state.clone(), relay_middleware))
        .with_state(fixture.state.clone());
    for route in routes {
        let request = Request::builder()
            .method("POST")
            .uri(route)
            .header(RELAY_HOP_HEADER, "peer")
            .body(Body::empty())
            .unwrap();
        let response = device.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{route}");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let own = fixture.state.get_node_id();
        assert_eq!(body, format!("peer,{own}").as_bytes(), "{route}");
    }
    handle.abort();
}

#[tokio::test]
async fn circling_call_refused() {
    // A call that already passed this node would circle, so it is refused, never answered here.
    let fixture = setup(vec!["http://127.0.0.1:1".to_string()]).await;
    let passed = format!("peer,{}", fixture.state.get_node_id());
    let request = Request::builder()
        .method("GET")
        .uri("/access/token")
        .header(RELAY_HOP_HEADER, passed)
        .body(Body::empty())
        .unwrap();
    let response = relay_app(fixture.state.clone())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// A management node of the fixture's realm behind its REST router, and its address.
async fn serve_manager(seed: u8) -> (Arc<ServerState>, String, tokio::task::JoinHandle<()>) {
    let (_dir, storage) = crate::tests::routes::test_storage();
    let context = Arc::new(aruna_runner::testing::test_context(storage));
    let signing_key = SigningKey::from_bytes(&[7u8; 32]);
    let realm_id = RealmId::from_bytes(signing_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::from_bytes(&[seed; 32]).public();
    let realm = CreateRealmConfig {
        actor: Actor {
            node_id,
            user_id: UserId::nil(realm_id),
            realm_id,
        },
        realm_description: "Realm".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    drive(CreateRealmOperation::new(realm), &context)
        .await
        .unwrap();
    let capabilities = NodeCapabilities::management_node(signing_key).unwrap();
    let state = crate::tests::routes::test_state(context, realm_id, node_id, capabilities).await;
    let state = Arc::new(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = crate::routes::rest_router(state.clone());
    let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (state, url, handle)
}

// Ending a session through a device ends it on the management node that issued it, also when
// another one is asked first.
#[tokio::test]
async fn device_ends_session() {
    let (_, other_url, other_task) = serve_manager(10).await;
    let (issuer, issuer_url, issuer_task) = serve_manager(11).await;
    let fixture = setup(vec![other_url, issuer_url]).await;
    let now = aruna_core::time::unix_timestamp_secs();
    let realm_id = issuer.get_realm_id();
    let config = CreateSessionConfig {
        time: now,
        expiry: now + 600,
        user_id: UserId::local(Ulid::from_bytes([9u8; 16]), realm_id),
        realm_id,
        node_capabilities: issuer.node_capabilities().clone(),
        kind: SessionKind::Portal,
        label: None,
        name: None,
        restrictions: None,
        via: None,
        auth_time: None,
        cutoff: None,
    };
    let mut created = Vec::new();
    for _ in 0..3 {
        let create = CreateSessionOperation::new(config.clone());
        created.push(drive(create, &issuer.get_ctx()).await.unwrap());
    }
    let (ended, later, kept) = (&created[0], &created[1], &created[2]);
    let end = async |sid: &str, token: &str| {
        let request = Request::builder()
            .method("DELETE")
            .uri(format!("/access/sessions/{sid}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let device = crate::routes::rest_router(fixture.state.clone());
        device.oneshot(request).await.unwrap().status()
    };

    let status = end(&ended.session.sid, ended.token.expose()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let refused = handle_token(&issuer, ended.token.expose()).await;
    assert!(
        matches!(refused, Err(TokenError::TokenBlacklisted)),
        "the ended session still works: {refused:?}"
    );
    // A session no management node holds is not reported as ended.
    let unknown = Ulid::from_bytes([1u8; 16]).to_string();
    let status = end(&unknown, kept.token.expose()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Nor is it reported as gone while the realm names a management node without an address.
    let mut answers = Vec::new();
    for managers in [&[10u8, 11][..], &[10, 11, 12]] {
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        for seed in managers {
            let node_id = iroh::SecretKey::from_bytes(&[*seed; 32]).public();
            config.ensure_node(node_id, RealmNodeKind::Management);
        }
        let actor = Actor {
            node_id: fixture.state.get_node_id(),
            user_id: UserId::nil(realm_id),
            realm_id,
        };
        let (key, config) = (realm_id.as_bytes().to_vec(), config.to_bytes(&actor));
        write_row(&fixture.state, REALM_CONFIG_KEYSPACE, key, config.unwrap()).await;
        *fixture.state.management_url_cache().write().await = Default::default();
        answers.push(end(&unknown, kept.token.expose()).await);
    }
    let unsure = StatusCode::SERVICE_UNAVAILABLE;
    assert_eq!(answers, [StatusCode::NOT_FOUND, unsure]);
    let status = end(&later.session.sid, later.token.expose()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    issuer_task.abort();
    other_task.abort();
}

// A device runs no document sync: its listing shows the names a realm node last served it.
#[tokio::test]
async fn device_lists_names() {
    let fixture = setup(Vec::new()).await;
    let state = &fixture.state;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let names = std::collections::BTreeMap::from([(node_id, "Lab laptop".to_string())]);
    write_row(
        state,
        aruna_core::keyspaces::NODE_NAME_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        postcard::to_allocvec(&names).unwrap(),
    )
    .await;
    let place = aruna_core::structs::identity::realm::NodePlace {
        name: Some("Giessen".to_string()),
        coordinates: aruna_core::structs::identity::realm::NodeCoordinates::from_degrees(50.5, 8.6),
    };
    let places = std::collections::BTreeMap::from([(node_id, place)]);
    write_row(
        state,
        aruna_core::keyspaces::NODE_PLACE_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        postcard::to_allocvec(&places).unwrap(),
    )
    .await;
    let owner = aruna_core::structs::identity::auth::AuthContext {
        user_id: UserId::local(Ulid::from_bytes([9u8; 16]), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };

    let info = crate::routes::info::run_realm_info(state, Some(owner))
        .await
        .unwrap();

    let device = info
        .nodes
        .iter()
        .find(|node| node.node_id == node_id.to_string())
        .unwrap();
    assert_eq!(device.display_name.as_deref(), Some("Lab laptop"));
    assert_eq!(device.place.as_deref(), Some("Giessen"));
    let coordinates = device.coordinates.unwrap();
    assert_eq!((coordinates.lat, coordinates.lon), (50.5, 8.6));
}

#[tokio::test]
async fn registration_refuses_redirect() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let sink_hit = Arc::new(AtomicBool::new(false));
    let sink_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink_listener.local_addr().unwrap();
    let sink_flag = sink_hit.clone();
    let sink_handle = tokio::spawn(async move {
        if sink_listener.accept().await.is_ok() {
            sink_flag.store(true, Ordering::SeqCst);
        }
    });

    let redirect_target = format!("http://{sink_addr}/steal");
    let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redirect_url = format!("http://{}", redirect_listener.local_addr().unwrap());
    let location = redirect_target.clone();
    let redirect_app = Router::new().fallback(move || {
        let location = location.clone();
        async move {
            (
                StatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, location)],
            )
        }
    });
    let redirect_handle = tokio::spawn(async move {
        axum::serve(redirect_listener, redirect_app.into_make_service())
            .await
            .unwrap();
    });

    let fixture = setup(vec![redirect_url]).await;
    let app = Router::new()
        .route(
            "/access/users/register",
            post(|| async { StatusCode::IM_A_TEAPOT }),
        )
        .layer(from_fn_with_state(fixture.state.clone(), relay_middleware))
        .with_state(fixture.state.clone());
    let request = Request::builder()
        .method("POST")
        .uri("/access/users/register")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{\"access_token\":\"secret-token\"}"))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let parsed: crate::error::ErrorResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed.code.as_deref(), Some("relay_failed"));
    assert!(
        !sink_hit.load(Ordering::SeqCst),
        "redirect sink must never receive registration body"
    );
    redirect_handle.abort();
    sink_handle.abort();
}
