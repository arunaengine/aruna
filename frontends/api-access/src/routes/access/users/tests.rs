//! Tests user registration through OIDC and enrollment secrets, tokens, and profile reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::keys::generate_signing_key;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, SessionKind};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_runner::driver::drive;
use axum::extract::State;
use axum::http::StatusCode;
use std::sync::Arc;
use ulid::Ulid;

#[tokio::test]
async fn federated_profile_synthesized() {
    // A federated session sees its full id and token name, and cannot renew its token.
    use aruna_core::structs::identity::auth::{AuthContext, SessionRef};
    use axum::Extension;
    use axum::response::IntoResponse;
    let (_dir, storage) = crate::tests::routes::test_storage();
    let context = Arc::new(aruna_runner::testing::test_context(storage));
    let signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(signing_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::generate().public();
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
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
        }),
        &context,
    )
    .await
    .unwrap();
    let state = Arc::new(
        crate::tests::routes::test_state(
            context,
            realm_id,
            node_id,
            NodeCapabilities::management_node(signing_key).unwrap(),
        )
        .await,
    );
    let foreign = UserId::new(Ulid::generate(), RealmId::from_bytes([9; 32]));
    let auth = AuthContext {
        user_id: foreign,
        realm_id,
        path_restrictions: None,
        session: Some(SessionRef {
            sid: Ulid::generate().to_string(),
            kind: SessionKind::Federated,
            name: Some("Ada".to_string()),
            via: None,
        }),
    };
    let info = super::profile::build_user_response(&state, auth.clone())
        .await
        .unwrap();
    assert_eq!(info.user.user_id, foreign.to_string());
    assert_eq!(info.user.name, "Ada");
    assert!(info.user.attributes.is_empty());
    let error = super::token::get_token(
        State(state),
        axum::http::HeaderMap::new(),
        Extension(Some(auth)),
        axum::extract::Query(super::TokenQuery {
            expires_in_seconds: None,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn registers_with_userinfo() {
    use crate::error::JsonBody;
    use aruna_core::structs::identity::realm::OidcProviderConfig;
    use aruna_core::user::validation::{EMAIL_ATTRIBUTE, EMAIL_HASH_ATTRIBUTE, email_hash};
    use aruna_ops_identity::users::read_document::ReadUserOperation;
    use aruna_wire::users::RegisterUserRequest;
    use axum::http::{HeaderMap, HeaderValue, header};
    use axum::routing::get;
    use axum::{Json, Router};
    use base64::Engine;
    use ed25519_dalek::pkcs8::EncodePrivateKey;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use tokio::net::TcpListener;

    let oidc_key = generate_signing_key();
    let kid = "reg-key";
    let issuer = "https://idp.example";
    let jwks = serde_json::json!({
        "keys": [{
            "kty": "OKP",
            "alg": "EdDSA",
            "use": "sig",
            "kid": kid,
            "crv": "Ed25519",
            "x": base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(oidc_key.verifying_key().as_bytes()),
        }]
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let discovery_url = format!("http://{addr}/.well-known/openid-configuration");
    let discovery_doc = serde_json::json!({
        "issuer": issuer,
        "jwks_uri": format!("http://{addr}/jwks.json"),
        "userinfo_endpoint": format!("http://{addr}/userinfo"),
    });
    let router = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let doc = discovery_doc.clone();
                async move { Json(doc) }
            }),
        )
        .route(
            "/jwks.json",
            get(move || {
                let doc = jwks.clone();
                async move { Json(doc) }
            }),
        )
        .route(
            "/userinfo",
            get(|| async {
                Json(serde_json::json!({
                    "sub": "user-from-userinfo",
                    "name": "Alice Example",
                    "email": "alice@example.org",
                    "email_verified": true,
                }))
            }),
        );
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let (_dir, storage) = crate::tests::routes::test_storage();
    let context = Arc::new(aruna_runner::testing::test_context(storage));
    let realm_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::generate().public();
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: Actor {
                node_id,
                user_id: UserId::nil(realm_id),
                realm_id,
            },
            realm_description: "Realm".to_string(),
            oidc_providers: vec![OidcProviderConfig {
                id: "main".to_string(),
                issuer: issuer.to_string(),
                audience: "aruna-portal".to_string(),
                discovery_url,
            }],
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    let state = Arc::new(
        crate::server::state::ServerState::new(
            context.clone(),
            realm_id,
            node_id,
            NodeCapabilities::management_node(realm_key).unwrap(),
            false,
            Some(Arc::new(crate::auth::OidcValidator::new().unwrap())),
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    );

    let sign_minimal = |sub: &str| {
        let claims = serde_json::json!({
            "sub": sub,
            "iss": issuer,
            "aud": "aruna-portal",
            "exp": chrono::Utc::now().timestamp().max(0) as u64 + 600,
        });
        let pkcs8 = oidc_key.to_pkcs8_der().unwrap();
        let key = EncodingKey::from_ed_der(pkcs8.as_bytes());
        let mut jwt_header = Header::new(Algorithm::EdDSA);
        jwt_header.kid = Some(kid.to_string());
        encode(&jwt_header, &claims, &key).unwrap()
    };

    // First sign-in with minimal ID token + access_token populates name, email, and email-hash.
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", sign_minimal("user-from-userinfo"))).unwrap(),
    );
    let (status, Json(created)) = super::registration::register_user(
        State(state.clone()),
        headers.clone(),
        JsonBody(RegisterUserRequest {
            onboarding_secret: None,
            create_new: false,
            access_token: Some("oidc-access-token".to_string()),
        }),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created.name, "Alice Example");
    let user_id = UserId::from_string(&created.id).unwrap();
    let stored = drive(ReadUserOperation::new(user_id), &context)
        .await
        .unwrap();
    assert_eq!(
        stored.attributes.get(EMAIL_ATTRIBUTE).map(String::as_str),
        Some("alice@example.org")
    );
    assert_eq!(
        stored
            .attributes
            .get(EMAIL_HASH_ATTRIBUTE)
            .map(String::as_str),
        Some(email_hash("alice@example.org").as_str())
    );

    // Repeat registration returns the existing user unchanged.
    let (again_status, Json(again)) = super::registration::register_user(
        State(state.clone()),
        headers,
        JsonBody(RegisterUserRequest {
            onboarding_secret: None,
            create_new: false,
            access_token: None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(again_status, StatusCode::CREATED);
    assert_eq!(again.id, created.id);
    assert_eq!(again.name, "Alice Example");

    // Without access_token, a minimal ID token still registers cleanly with fallback name.
    let mut bare_headers = HeaderMap::new();
    bare_headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {}", sign_minimal("bare-subject"))).unwrap(),
    );
    let (bare_status, Json(bare)) = super::registration::register_user(
        State(state),
        bare_headers,
        JsonBody(RegisterUserRequest {
            onboarding_secret: None,
            create_new: false,
            access_token: None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(bare_status, StatusCode::CREATED);
    assert_eq!(bare.name, bare.id);

    server.abort();
}

#[tokio::test]
async fn admin_keeps_email() {
    // The initial administrator keeps the address the provider verified and can get emails.
    use crate::auth::{OidcIdentity, UnrestrictedAuth};
    use crate::error::JsonBody;
    use crate::routes::emails::{EmailRequest, set_email};
    use aruna_core::document::DocumentTarget;
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::handle::Handle;
    use aruna_core::onboarding::{
        OnboardingMode, OnboardingPurpose, OnboardingSecret, OnboardingSecretRecord,
    };
    use aruna_core::structs::execution::email::{RealmEmailProfile, SmtpTls};
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_ops_identity::document_repository::GetConfigOperation;
    use aruna_ops_identity::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
    use axum::response::IntoResponse;

    let (_dir, storage) = crate::tests::routes::test_storage();
    let context = Arc::new(aruna_runner::testing::test_context(storage));
    let realm_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::generate().public();
    let actor = Actor {
        node_id,
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: actor.clone(),
            realm_description: "Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    let mut config = drive(GetConfigOperation::new(realm_id), &context)
        .await
        .unwrap();
    config.email = Some(RealmEmailProfile {
        revision: Ulid::generate(),
        host: "smtp.example.org".to_string(),
        port: None,
        tls: SmtpTls::Starttls,
        username: None,
        from: "aruna@example.org".to_string(),
        password: None,
        changed_by: actor.user_id,
        changed_at_ms: 1,
    });
    let target = DocumentTarget::RealmConfig { realm_id };
    let write = StorageEffect::Write {
        key_space: target.storage_keyspace(),
        key: target.storage_key(),
        value: config.to_bytes(&actor).unwrap().into(),
        txn_id: None,
    };
    context
        .storage_handle
        .send_effect(Effect::Storage(write))
        .await;
    let enrollment_id = Ulid::generate();
    let secret = OnboardingSecret {
        seed_url: "http://127.0.0.1:3000".to_string(),
        enrollment_id,
        secret: [11u8; 32],
        mode: OnboardingMode::Server,
        realm_id,
        purpose: OnboardingPurpose::InitialAdministrator,
    };
    let record = OnboardingSecretRecord {
        enrollment_id,
        secret_hash: secret.secret_hash(),
        mode: OnboardingMode::Server,
        purpose: OnboardingPurpose::InitialAdministrator,
        expires_at: u64::MAX,
        claimed_node_id: None,
    };
    let create = CreateSecretOperation::new(CreateSecretInput { record });
    drive(create, &context).await.unwrap();
    let state = Arc::new(
        crate::server::state::ServerState::new(
            context.clone(),
            realm_id,
            node_id,
            NodeCapabilities::management_node(realm_key).unwrap(),
            true,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    );

    let identity = OidcIdentity {
        issuer: "https://idp.example".to_string(),
        subject_id: "first-admin".to_string(),
        display_name: Some("Ada".to_string()),
        auth_time: None,
        email: Some("ada@example.org".to_string()),
        verified_email: Some("ada@example.org".to_string()),
    };
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let encoded = secret.encode().unwrap();
    let admin =
        super::registration::register_admin(&state, encoded, identity, user_id, "Ada".to_string())
            .await
            .unwrap();
    let auth = AuthContext {
        user_id: admin.user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let request = JsonBody(EmailRequest {
        address: "ada@example.org".to_string(),
        categories: ["share.upload".to_string()].into(),
    });
    let set = set_email(State(state), UnrestrictedAuth(auth), request).await;
    assert_eq!(set.unwrap().into_response().status(), StatusCode::OK);
}

#[tokio::test]
async fn unavailable_provider_retries() {
    use aruna_core::structs::identity::realm::OidcProviderConfig;
    use axum::Router;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use ed25519_dalek::pkcs8::EncodePrivateKey;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new().route(
        "/.well-known/openid-configuration",
        get(|| async { StatusCode::SERVICE_UNAVAILABLE }),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let (_dir, storage) = crate::tests::routes::test_storage();
    let context = Arc::new(aruna_runner::testing::test_context(storage));
    let realm_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::generate().public();
    let issuer = "https://idp.example";
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: Actor {
                node_id,
                user_id: UserId::nil(realm_id),
                realm_id,
            },
            realm_description: "Realm".to_string(),
            oidc_providers: vec![OidcProviderConfig {
                id: "main".to_string(),
                issuer: issuer.to_string(),
                audience: "aruna-portal".to_string(),
                discovery_url: format!("http://{addr}/.well-known/openid-configuration"),
            }],
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    let state = Arc::new(
        crate::server::state::ServerState::new(
            context,
            realm_id,
            node_id,
            NodeCapabilities::management_node(realm_key).unwrap(),
            false,
            Some(Arc::new(crate::auth::OidcValidator::new().unwrap())),
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    );

    let oidc_key = generate_signing_key();
    let claims = serde_json::json!({
        "sub": "alice",
        "iss": issuer,
        "aud": "aruna-portal",
        "exp": chrono::Utc::now().timestamp().max(0) as u64 + 600,
    });
    let pkcs8 = oidc_key.to_pkcs8_der().unwrap();
    let key = EncodingKey::from_ed_der(pkcs8.as_bytes());
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some("k1".to_string());
    let token = encode(&header, &claims, &key).unwrap();

    // First failure is an HTTP error; the second hits the cooldown as ProviderUnavailable.
    for _ in 0..2 {
        let error = super::validate_oidc_provider(&state, &token)
            .await
            .unwrap_err();
        assert_eq!(
            error.into_response().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    let bad = super::validate_oidc_provider(&state, "not-a-jwt")
        .await
        .unwrap_err();
    assert_eq!(bad.into_response().status(), StatusCode::UNAUTHORIZED);

    server.abort();
}
