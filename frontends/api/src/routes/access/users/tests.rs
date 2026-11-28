//! Tests user registration through OIDC and enrollment secrets, tokens, and profile reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::enrollment_status;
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

// An unclaimed enrollment past its expiry is dead: reporting it as pending
// would show an enrollment in flight that can never complete.
#[test]
fn reports_expired_enrollment() {
    assert_eq!(enrollment_status(false, 100, 99), "pending");
    assert_eq!(enrollment_status(false, 100, 100), "expired");
    assert_eq!(enrollment_status(false, 100, 101), "expired");
    assert_eq!(enrollment_status(true, 100, 101), "claimed");
}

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
    let info = super::build_user_response(&state, auth.clone())
        .await
        .unwrap();
    assert_eq!(info.user.user_id, foreign.to_string());
    assert_eq!(info.user.name, "Ada");
    assert!(info.user.attributes.is_empty());
    let error = super::get_token(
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
    let (status, Json(created)) = super::register_user(
        State(state.clone()),
        headers.clone(),
        Json(RegisterUserRequest {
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
    let (again_status, Json(again)) = super::register_user(
        State(state.clone()),
        headers,
        Json(RegisterUserRequest {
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
    let (bare_status, Json(bare)) = super::register_user(
        State(state),
        bare_headers,
        Json(RegisterUserRequest {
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
