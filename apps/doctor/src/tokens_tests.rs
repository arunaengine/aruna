//! Tests token revocation and delegation, OIDC token requests and bootstrap token creation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    DoctorValidationState, TokenView, Valid, build_token_view, create_bootstrap_token,
    create_oidc_token, load_oidc_providers, password_grant_body, recover_initial_admin,
    request_oidc_token, view_token,
};
use crate::error::CliError;
use crate::tests::fixtures::{env_lock, first_start, node_env};
use aruna::bootstrap::ensure_onboarding_secret;
use aruna::inbound::initialize_net_holder;
use aruna::tasks::incoming::restore::start_task_queues;
use aruna_api::auth::OidcValidator;
use aruna_api::routes::onboarding::ListSecretsResponse;
use aruna_api::server::state::ServerState;
use aruna_api::server::{Server, ServerConfig};
use aruna_core::auth::{bearer_token_hash, user_cutoff_expiry, user_cutoff_hash};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keys::generate_signing_key;
use aruna_core::keyspaces::{FEDERATION_KEYSPACE, REALM_CONFIG_KEYSPACE, USER_KEYSPACE};
use aruna_core::onboarding::OnboardingSecret;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, SessionKind, TokenClaims};
use aruna_core::structs::identity::realm::{
    OidcProviderConfig, RealmConfigDocument, RealmId, TokenRevocation,
};
use aruna_core::structs::identity::user::User;
use aruna_core::testing::EnvGuard;
use aruna_core::user::id::UserId;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::extract::State;
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::Engine;
use byteview::ByteView;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use ed25519_dalek::{Signer, SigningKey};
use jsonwebtoken::{Algorithm, EncodingKey, Header, dangerous::insecure_decode};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use ulid::Ulid;

#[derive(Clone)]
struct OidcTestState {
    discovery_url: String,
    expected_client_id: String,
    expected_username: String,
    expected_password: String,
    issued_id_token: String,
}

#[derive(Deserialize)]
struct TokenForm {
    grant_type: String,
    client_id: String,
    username: String,
    password: String,
    scope: String,
}

#[derive(Clone)]
struct OidcProviderState {
    issuer: String,
    token_endpoint: String,
    jwks_uri: String,
    jwks: serde_json::Value,
    token: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct TestOidcClaims {
    sub: String,
    iss: String,
    aud: String,
    exp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

struct TestNode {
    _temp_dir: TempDir,
    base_url: String,
    context: Arc<DriverContext>,
    net: NetHandle,
    realm_id: RealmId,
    server_task: JoinHandle<()>,
}

async fn discovery(State(state): State<Arc<OidcTestState>>) -> Json<HashMap<&'static str, String>> {
    Json(HashMap::from([(
        "token_endpoint",
        format!("{}/token", state.discovery_url),
    )]))
}

async fn token(
    State(state): State<Arc<OidcTestState>>,
    Form(form): Form<TokenForm>,
) -> Json<HashMap<&'static str, String>> {
    assert_eq!(form.grant_type, "password");
    assert_eq!(form.client_id, state.expected_client_id);
    assert_eq!(form.username, state.expected_username);
    assert_eq!(form.password, state.expected_password);
    assert_eq!(form.scope, "openid profile");

    Json(HashMap::from([
        ("access_token", "oidc-access-token".to_string()),
        ("id_token", state.issued_id_token.clone()),
    ]))
}

async fn oidc_discovery(State(state): State<OidcProviderState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "issuer": state.issuer,
        "jwks_uri": state.jwks_uri,
        "token_endpoint": state.token_endpoint,
    }))
}

async fn oidc_jwks(State(state): State<OidcProviderState>) -> Json<serde_json::Value> {
    Json(state.jwks)
}

async fn oidc_password_token(
    State(state): State<OidcProviderState>,
    Form(form): Form<TokenForm>,
) -> Json<HashMap<&'static str, String>> {
    assert_eq!(form.grant_type, "password");
    assert_eq!(form.client_id, "aruna-api");
    assert_eq!(form.username, "alice");
    assert_eq!(form.password, "alice-password");
    assert_eq!(form.scope, "openid profile");

    Json(HashMap::from([
        ("access_token", state.token.clone()),
        ("id_token", state.token.clone()),
    ]))
}

async fn spawn_oidc_provider(
    issuer: &str,
    kid: &str,
    signing_key: &SigningKey,
    token: String,
) -> (OidcProviderConfig, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let token_endpoint = format!("{base_url}/token");
    let jwks_uri = format!("{base_url}/jwks.json");
    let discovery_url = format!("{base_url}/.well-known/openid-configuration");
    let jwks = serde_json::json!({
        "keys": [{
            "kty": "OKP",
            "alg": "EdDSA",
            "use": "sig",
            "kid": kid,
            "crv": "Ed25519",
            "x": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signing_key.verifying_key().to_bytes()),
        }]
    });
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(oidc_discovery))
        .route("/jwks.json", get(oidc_jwks))
        .route("/token", post(oidc_password_token))
        .with_state(OidcProviderState {
            issuer: issuer.to_string(),
            token_endpoint,
            jwks_uri: jwks_uri.clone(),
            jwks,
            token,
        });
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    (
        OidcProviderConfig {
            id: "main".to_string(),
            issuer: issuer.to_string(),
            audience: "aruna-api".to_string(),
            discovery_url,
        },
        task,
    )
}

fn sign_oidc_token(
    issuer: &str,
    kid: &str,
    signing_key: &SigningKey,
    subject: &str,
    name: Option<&str>,
) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some(kid.to_string());
    let claims = TestOidcClaims {
        sub: subject.to_string(),
        iss: issuer.to_string(),
        aud: "aruna-api".to_string(),
        exp: chrono::Utc::now().timestamp().max(0) as u64 + 600,
        name: name.map(str::to_string),
    };
    let key_pem = signing_key
        .to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .unwrap();
    jsonwebtoken::encode(
        &header,
        &claims,
        &EncodingKey::from_ed_pem(key_pem.as_bytes()).unwrap(),
    )
    .unwrap()
}

async fn read_user(context: &DriverContext, user_id: UserId) -> User {
    aruna_runner::testing::read_user(context, user_id).await
}

async fn read_realm_config(
    context: &DriverContext,
    realm_id: &aruna_core::structs::identity::realm::RealmId,
) -> RealmConfigDocument {
    match context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(realm_id.as_bytes().to_vec()),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => RealmConfigDocument::from_bytes(&bytes).unwrap(),
        other => panic!("unexpected realm config read result: {other:?}"),
    }
}

async fn spawn_test_node(provider: OidcProviderConfig, claim_admin: bool) -> TestNode {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await
    .unwrap();
    let task_handle = TaskHandle::new();
    let jobs_runtime = aruna_runner::jobs::runtime::JobsRuntime::new();
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(task_handle.clone()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: Some(jobs_runtime.clone()),
        query_handle: None,
    });
    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    initialize_net_holder(
        context.clone(),
        aruna_core::structs::execution::job::input::RoCrateLimits::default(),
        Default::default(),
        jobs_runtime.clone(),
        &shutdown,
    );
    start_task_queues(context.clone(), task_handle, jobs_runtime, &shutdown).await;

    let realm_signing_key = generate_signing_key();
    let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes(
        realm_signing_key.verifying_key().to_bytes(),
    );
    let capabilities = NodeCapabilities::management_node(realm_signing_key).unwrap();
    let bootstrap_user = UserId::local(Ulid::generate(), realm_id);
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: Actor {
                node_id: net.node_id(),
                user_id: bootstrap_user,
                realm_id,
            },
            realm_description: "Test Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        context.as_ref(),
    )
    .await
    .unwrap();
    if claim_admin {
        drive(
            ClaimInitialOperation::new(ClaimInitialInput {
                actor: Actor {
                    node_id: net.node_id(),
                    user_id: bootstrap_user,
                    realm_id,
                },
            }),
            context.as_ref(),
        )
        .await
        .unwrap();
    }
    drive(
        AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id,
            node_id: net.node_id(),
            schedule_refresh: false,
        }),
        context.as_ref(),
    )
    .await
    .unwrap();

    let mut config = read_realm_config(context.as_ref(), &realm_id).await;
    config.oidc_providers.push(provider);
    match context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(realm_id.as_bytes().to_vec()),
            value: ByteView::from(
                config
                    .to_bytes(&Actor {
                        node_id: net.node_id(),
                        user_id: UserId::nil(realm_id),
                        realm_id,
                    })
                    .unwrap(),
            ),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected realm config write result: {other:?}"),
    }

    let state = Arc::new(
        ServerState::new(
            context.clone(),
            realm_id,
            net.node_id(),
            capabilities.clone(),
            // The bootstrap flow claims admin through this node, as the
            // initial production node does.
            true,
            Some(Arc::new(OidcValidator::new().unwrap())),
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Server::new(
        state,
        ServerConfig {
            http_addr: addr,
            max_body_size: aruna_core::listener::MAX_BODY_SIZE,
            cors: aruna_api::cors::CorsConfig::default(),
        },
    )
    .build_router();
    let server_task = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });

    TestNode {
        _temp_dir: temp_dir,
        context,
        base_url: format!("http://{addr}"),
        net,
        realm_id,
        server_task,
    }
}

fn set_oidc_env(base_url: &str, provider: &OidcProviderConfig) -> EnvGuard {
    EnvGuard::set(&[
        (
            "SOCKET_ADDRESS",
            base_url.trim_start_matches("http://").to_string(),
        ),
        ("OIDC_PROVIDER_IDS", provider.id.clone()),
        ("OIDC_MAIN_ISSUER", provider.issuer.clone()),
        ("OIDC_MAIN_AUDIENCE", provider.audience.clone()),
        ("OIDC_MAIN_DISCOVERY_URL", provider.discovery_url.clone()),
    ])
}

fn decode_token_claims(token: &str) -> TokenClaims {
    insecure_decode::<TokenClaims>(token).unwrap().claims
}

fn aruna_token_fixture() -> (SigningKey, RealmId, UserId) {
    let signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(signing_key.verifying_key().to_bytes());
    let user_id = UserId::local(Ulid::generate(), realm_id);
    (signing_key, realm_id, user_id)
}

fn aruna_token_claims(realm_id: RealmId, user_id: UserId) -> TokenClaims {
    aruna_test_harness::tokens::token_claims(realm_id, user_id)
}

fn sign_aruna_token(signing_key: &SigningKey, claims: &TokenClaims) -> String {
    let key_pem = signing_key
        .to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF)
        .unwrap();
    jsonwebtoken::encode(
        &Header::new(Algorithm::EdDSA),
        claims,
        &EncodingKey::from_ed_pem(key_pem.as_bytes()).unwrap(),
    )
    .unwrap()
}

/// Stores the config of `realm_id` with `revoked`, the revocation state the node judges by.
async fn store_config(context: &DriverContext, realm_id: RealmId, revoked: Vec<TokenRevocation>) {
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.revoked_tokens = revoked;
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let written = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(realm_id.as_bytes().to_vec()),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        written,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

/// A cutoff of every credential of `user_id` issued before `cutoff`.
fn user_cutoff(user_id: UserId, cutoff: u64) -> TokenRevocation {
    TokenRevocation {
        token_hash: user_cutoff_hash(&user_id),
        expires_at: user_cutoff_expiry(cutoff),
    }
}

/// A federated session token of `claims`, signed by `signing_key`.
fn federated_token(signing_key: &SigningKey, mut claims: TokenClaims) -> String {
    claims.sid = Some(Ulid::generate().to_string());
    claims.session_kind = Some(SessionKind::Federated);
    sign_aruna_token(signing_key, &claims)
}

fn public_key_base64(signing_key: &SigningKey) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signing_key.verifying_key().to_bytes())
}

async fn assert_onboarding_refused(node: &TestNode, token: &str) -> Result<(), Box<dyn Error>> {
    let response = reqwest::Client::new()
        .get(format!(
            "{}/api/v1/access/onboarding/secrets",
            node.base_url
        ))
        .bearer_auth(token)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    Ok(())
}

async fn list_onboarding(
    node: &TestNode,
    token: &str,
) -> Result<reqwest::StatusCode, Box<dyn Error>> {
    let response = reqwest::Client::new()
        .get(format!(
            "{}/api/v1/access/onboarding/secrets",
            node.base_url
        ))
        .bearer_auth(token)
        .send()
        .await?;
    let status = response.status();
    if status == reqwest::StatusCode::OK {
        let body: ListSecretsResponse = response.json().await?;
        assert!(!body.secrets.is_empty());
    }
    Ok(status)
}

#[tokio::test]
async fn revoked_token_blacklisted() {
    let (realm_signing_key, realm_id, user_id) = aruna_token_fixture();
    let claims = aruna_token_claims(realm_id, user_id);
    let token = sign_aruna_token(&realm_signing_key, &claims);
    let mut state = DoctorValidationState::default();
    state.trusted_realms.insert(realm_id);
    state.revoked_token_hashes.insert(bearer_token_hash(&token));
    let context = DriverContext::storage_only(MemoryStorage::open());
    let revoked = TokenRevocation {
        token_hash: bearer_token_hash(&token),
        expires_at: claims.exp,
    };
    store_config(&context, realm_id, vec![revoked]).await;

    let view = build_token_view(&token, &state, &context).await.unwrap();

    assert_eq!(view.claims.sub, user_id.to_string());
    assert!(view.is_blacklisted);
    match view.valid {
        Valid::False { reason } => assert!(reason.contains("revoked")),
        Valid::True => panic!("revoked token should be invalid"),
    }
}

#[tokio::test]
async fn delegated_token_valid() {
    let (realm_signing_key, realm_id, user_id) = aruna_token_fixture();
    let issuer_signing_key = generate_signing_key();
    let issuer_pubkey = public_key_base64(&issuer_signing_key);
    let mut claims = aruna_token_claims(realm_id, user_id);
    claims.issuer_pubkey = Some(issuer_pubkey.clone());
    claims.delegation_signature =
        Some(realm_signing_key.sign(issuer_pubkey.as_bytes()).to_string());
    let token = sign_aruna_token(&issuer_signing_key, &claims);
    let mut state = DoctorValidationState::default();
    state.trusted_realms.insert(realm_id);
    let context = DriverContext::storage_only(MemoryStorage::open());
    store_config(&context, realm_id, Vec::new()).await;

    let view = build_token_view(&token, &state, &context).await.unwrap();

    assert!(!view.is_blacklisted);
    assert!(matches!(view.valid, Valid::True));
}

#[tokio::test]
async fn cutoff_ends_token() {
    // An account-wide cutoff ends the token as on the node, though no token hash lists it.
    let (realm_signing_key, realm_id, user_id) = aruna_token_fixture();
    let claims = aruna_token_claims(realm_id, user_id);
    let token = sign_aruna_token(&realm_signing_key, &claims);
    let mut state = DoctorValidationState::default();
    state.trusted_realms.insert(realm_id);
    let context = DriverContext::storage_only(MemoryStorage::open());
    store_config(&context, realm_id, Vec::new()).await;
    let view = build_token_view(&token, &state, &context).await.unwrap();
    assert!(matches!(view.valid, Valid::True));

    let cutoff = user_cutoff(user_id, claims.iat + 1);
    store_config(&context, realm_id, vec![cutoff]).await;
    let view = build_token_view(&token, &state, &context).await.unwrap();
    assert!(!view.is_blacklisted);
    match view.valid {
        Valid::False { reason } => assert!(reason.contains("revoked")),
        Valid::True => panic!("a token issued before the cutoff should be invalid"),
    }
}

#[tokio::test]
async fn federated_session_judged() {
    // As on the node, only the realm this node serves opens a federated session.
    let (realm_signing_key, realm_id, user_id) = aruna_token_fixture();
    let (other_signing_key, other_realm, _) = aruna_token_fixture();
    let mut state = DoctorValidationState::default();
    state.trusted_realms.extend([realm_id, other_realm]);
    state.linked_realm = Some(realm_id);
    let context = DriverContext::storage_only(MemoryStorage::open());
    store_config(&context, realm_id, Vec::new()).await;

    let local = federated_token(&realm_signing_key, aruna_token_claims(realm_id, user_id));
    let view = build_token_view(&local, &state, &context).await.unwrap();
    assert!(matches!(view.valid, Valid::True));

    let foreign = federated_token(&other_signing_key, aruna_token_claims(other_realm, user_id));
    let view = build_token_view(&foreign, &state, &context).await.unwrap();
    match view.valid {
        Valid::False { reason } => assert!(reason.contains("not trusted")),
        Valid::True => panic!("another realm's federated session should be refused"),
    }
}

#[tokio::test]
async fn linked_login_judged() {
    // A linked login is valid only while this realm's stored link names the token's user and
    // no cutoff of the linked login ends it.
    let (realm_signing_key, realm_id, local) = aruna_token_fixture();
    let (_, _, via) = aruna_token_fixture();
    let mut claims = aruna_token_claims(realm_id, local);
    claims.via = Some(via.to_string());
    let issued = claims.iat;
    let token = federated_token(&realm_signing_key, claims);
    let mut state = DoctorValidationState::default();
    state.trusted_realms.insert(realm_id);
    state.linked_realm = Some(realm_id);
    let context = DriverContext::storage_only(MemoryStorage::open());
    store_config(&context, realm_id, Vec::new()).await;

    let view = build_token_view(&token, &state, &context).await.unwrap();
    match view.valid {
        Valid::False { reason } => assert!(reason.contains("revoked")),
        Valid::True => panic!("a login without a stored link should be invalid"),
    }

    let user = User {
        user_id: local,
        name: "ada".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: [via].into(),
        attributes: Default::default(),
    };
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        user_id: local,
        realm_id,
    };
    let claims = postcard::to_allocvec(&std::collections::BTreeSet::from([local])).unwrap();
    let rows = [
        (
            USER_KEYSPACE,
            local.to_bytes(),
            user.to_bytes(&actor).unwrap(),
        ),
        (
            FEDERATION_KEYSPACE,
            aruna_core::link::alias_claims_key(&via),
            claims,
        ),
    ];
    for (key_space, key, value) in rows {
        let written = context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }

    let view = build_token_view(&token, &state, &context).await.unwrap();
    assert!(matches!(view.valid, Valid::True));

    store_config(&context, realm_id, vec![user_cutoff(via, issued + 1)]).await;
    let view = build_token_view(&token, &state, &context).await.unwrap();
    match view.valid {
        Valid::False { reason } => assert!(reason.contains("revoked")),
        Valid::True => panic!("a cutoff of the linked login should end the token"),
    }
}

#[tokio::test]
async fn requests_oidc_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let state = Arc::new(OidcTestState {
        discovery_url: base_url.clone(),
        expected_client_id: "aruna-api".to_string(),
        expected_username: "alice".to_string(),
        expected_password: "alice-password".to_string(),
        issued_id_token: "oidc-id-token".to_string(),
    });
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .with_state(state);
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let provider = OidcProviderConfig {
        id: "main".to_string(),
        issuer: "http://issuer.example".to_string(),
        audience: "aruna-api".to_string(),
        discovery_url: format!("{base_url}/.well-known/openid-configuration"),
    };
    let token = request_oidc_token(
        &Client::new(),
        &provider,
        "alice",
        "alice-password",
        "openid profile",
    )
    .await
    .unwrap();

    assert_eq!(token, "oidc-id-token");
    server.abort();
}

#[tokio::test]
async fn uses_access_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let state = Arc::new(OidcTestState {
        discovery_url: base_url.clone(),
        expected_client_id: "aruna-api".to_string(),
        expected_username: "alice".to_string(),
        expected_password: "alice-password".to_string(),
        issued_id_token: "unused-id-token".to_string(),
    });
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route(
            "/token",
            post(
                |State(state): State<Arc<OidcTestState>>, Form(form): Form<TokenForm>| async move {
                    assert_eq!(form.client_id, state.expected_client_id);
                    Json(HashMap::from([(
                        "access_token",
                        "oidc-access-token".to_string(),
                    )]))
                },
            ),
        )
        .with_state(state);
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let provider = OidcProviderConfig {
        id: "main".to_string(),
        issuer: "http://issuer.example".to_string(),
        audience: "aruna-api".to_string(),
        discovery_url: format!("{base_url}/.well-known/openid-configuration"),
    };
    let token = request_oidc_token(
        &Client::new(),
        &provider,
        "alice",
        "alice-password",
        "openid profile",
    )
    .await
    .unwrap();

    assert_eq!(token, "oidc-access-token");
    server.abort();
}

#[test]
fn encodes_grant_body() {
    let body = password_grant_body(
        "aruna-api",
        "alice@example.com",
        "p@ss word",
        "openid profile",
    );

    assert_eq!(
        body,
        "grant_type=password&client_id=aruna-api&username=alice%40example.com&password=p%40ss+word&scope=openid+profile"
    );
}

#[tokio::test]
async fn loads_oidc_providers() {
    let _guard = env_lock().lock().await;
    let _env = EnvGuard::set(&[
        ("OIDC_PROVIDER_IDS", "main".to_string()),
        ("OIDC_MAIN_ISSUER", "https://issuer.example".to_string()),
        ("OIDC_MAIN_AUDIENCE", "aruna-api".to_string()),
        (
            "OIDC_MAIN_DISCOVERY_URL",
            "https://issuer.example/.well-known/openid-configuration".to_string(),
        ),
    ]);

    let providers = load_oidc_providers().unwrap();

    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].id, "main");
    assert_eq!(providers[0].audience, "aruna-api");
}

#[tokio::test]
async fn creates_oidc_token() -> Result<(), Box<dyn Error>> {
    let _guard = env_lock().lock().await;
    let issuer = "https://issuer.example";
    let kid = "main-key";
    let signing_key = generate_signing_key();
    let oidc_token = sign_oidc_token(issuer, kid, &signing_key, "subject-123", Some("Alice"));
    let (provider, oidc_task) = spawn_oidc_provider(issuer, kid, &signing_key, oidc_token).await;
    let node = spawn_test_node(provider.clone(), true).await;
    let _env = set_oidc_env(&node.base_url, &provider);

    let token = create_oidc_token(
        "alice".to_string(),
        "alice-password".to_string(),
        "openid profile".to_string(),
        false,
    )
    .await?;

    let claims = decode_token_claims(&token);
    let user_id = UserId::from_string(&claims.sub).unwrap();
    let user = read_user(node.context.as_ref(), user_id).await;
    assert_eq!(user.name, "Alice");
    assert_onboarding_refused(&node, &token).await?;

    node.server_task.abort();
    node.net.shutdown().await;
    oidc_task.abort();
    Ok(())
}

#[tokio::test]
async fn creates_bootstrap_token() -> Result<(), Box<dyn Error>> {
    let _guard = env_lock().lock().await;
    let issuer = "https://issuer.example";
    let kid = "main-key";
    let signing_key = generate_signing_key();
    let oidc_token = sign_oidc_token(issuer, kid, &signing_key, "subject-admin", Some("Admin"));
    let (provider, oidc_task) = spawn_oidc_provider(issuer, kid, &signing_key, oidc_token).await;
    let node = spawn_test_node(provider.clone(), false).await;
    let onboarding_secret = ensure_onboarding_secret(
        node.context.as_ref(),
        node.base_url.clone(),
        &[7u8; 32],
        node.realm_id,
    )
    .await?
    .encode()?;
    let _env = set_oidc_env(&node.base_url, &provider);

    let token = create_bootstrap_token(
        "alice".to_string(),
        "alice-password".to_string(),
        "openid profile".to_string(),
        onboarding_secret,
    )
    .await?;

    let claims = decode_token_claims(&token);
    let user_id = UserId::from_string(&claims.sub).unwrap();
    let user = read_user(node.context.as_ref(), user_id).await;
    assert_eq!(user.name, "Admin");
    let status = list_onboarding(&node, &token).await?;
    assert_eq!(status, reqwest::StatusCode::OK);

    node.server_task.abort();
    node.net.shutdown().await;
    oidc_task.abort();
    Ok(())
}

// The commands that need a node refuse a folder without its database and write nothing there, so
// a wrong DATABASE_DIR gets no new node identity.
#[tokio::test]
async fn refuses_empty_folder() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _env = node_folder(&dir);
    let database = dir.path().join("data");
    std::fs::create_dir(&database).unwrap();
    let path = database.to_str().unwrap();

    assert!(
        refused_at(recover_initial_admin().await, path),
        "recover-admin"
    );
    let viewed = view_token("token".to_string()).await;
    assert!(refused_at(viewed, path), "view-token");
    let secret = "secret".to_string();
    let bootstrap = create_bootstrap_token(String::new(), String::new(), String::new(), secret);
    assert!(
        refused_at(bootstrap.await, path),
        "create-token --bootstrap-secret"
    );
    let left = std::fs::read_dir(&database).unwrap().count();
    assert_eq!(left, 0, "a refused command leaves the folder empty");
}

// recover-admin accepts the store a node's first start left, and binds the secret to its realm.
#[tokio::test]
async fn recovers_node_secret() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _env = node_folder(&dir);
    let (config, storage) = first_start().await;
    storage.close().await;

    let secret = recover_initial_admin().await.unwrap();
    let secret = OnboardingSecret::decode(&secret).unwrap();
    assert_eq!(secret.realm_id, config.realm_id);
}

// view-token accepts the store a node's first start left and shows the token's claims.
#[tokio::test]
async fn views_node_token() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _env = node_folder(&dir);
    let (_, storage) = first_start().await;
    storage.close().await;

    let (signing_key, realm_id, user_id) = aruna_token_fixture();
    let token = sign_aruna_token(&signing_key, &aruna_token_claims(realm_id, user_id));
    let view: TokenView = serde_json::from_str(&view_token(token).await.unwrap()).unwrap();
    assert_eq!(view.claims.sub, user_id.to_string());
}

// create-token --bootstrap-secret without OIDC claims the admin of the realm on a node's store.
#[tokio::test]
async fn bootstraps_node_admin() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _env = node_folder(&dir);
    let (config, storage) = first_start().await;
    let context = DriverContext::storage_and_tasks(storage.clone());
    let actor = Actor {
        node_id: config.node_id,
        user_id: UserId::local(Ulid::generate(), config.realm_id),
        realm_id: config.realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor,
            realm_description: "Doctor Test Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    let secret = ensure_onboarding_secret(&context, String::new(), &[7u8; 32], config.realm_id)
        .await
        .unwrap()
        .encode()
        .unwrap();
    drop(context);
    storage.close().await;

    let token = create_bootstrap_token(String::new(), String::new(), String::new(), secret)
        .await
        .unwrap();
    let admin = UserId::from_string(&decode_token_claims(&token).sub).unwrap();
    assert_eq!(admin.realm_id, config.realm_id);
}

/// Whether `result` is the refusal of a folder without a node database at `path`.
fn refused_at(result: Result<String, CliError>, path: &str) -> bool {
    matches!(result, Err(CliError::MissingDatabase(named)) if named == path)
}

/// Points the environment at the node folders `data` and `blobs` in `dir`, without creating them.
fn node_folder(dir: &TempDir) -> EnvGuard {
    EnvGuard::set(&node_env(
        &dir.path().join("data"),
        &dir.path().join("blobs"),
    ))
}
