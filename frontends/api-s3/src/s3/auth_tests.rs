//! Tests S3 request authorization: policy outages, sessions, cutoffs, revocation and nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

#[test]
fn policy_outages_retryable() {
    // A policy that denies reads like any denial; unreadable policy state may clear.
    let code = |error| map_authorize_error(error).code().as_str().to_string();
    let down = AuthorizeError::Policy(PolicyEnforcementError::Unavailable("down".into()));
    assert_eq!(code(down), "ServiceUnavailable");
    let denied = AuthorizeError::Policy(PolicyEnforcementError::Denied {
        name: "closed".into(),
        reason: "no".into(),
    });
    assert_eq!(code(denied), "AccessDenied");
}

#[test]
fn queries_keep_session() {
    // A query is authorized with the session its caller was admitted with, so policies on
    // the session kind hold for its reads; another user is refused.
    let realm = aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]);
    let user = UserId::local(ulid::Ulid::from_parts(1, 1), realm);
    let mut admitted = AuthContext::new(user, realm);
    admitted.session = Some(aruna_core::structs::identity::auth::SessionRef {
        sid: "session".to_string(),
        kind: aruna_core::structs::identity::auth::SessionKind::Assistant,
        name: None,
        via: None,
    });
    let grant = QueryGrant {
        auth: admitted.clone(),
        reads: Vec::new(),
        write: None,
        expires_at_ms: u64::MAX,
        owner: aruna_core::query::GrantOwner::Node,
    };
    let built = AuthContext::new(user, realm);
    assert_eq!(
        query_context(built.clone(), Some(&grant)).ok(),
        Some(admitted)
    );
    assert_eq!(query_context(built.clone(), None).ok(), Some(built));
    let other = UserId::local(ulid::Ulid::from_parts(2, 2), realm);
    assert!(query_context(AuthContext::new(other, realm), Some(&grant)).is_err());
}

#[test]
fn payloads_fit_operations() {
    assert!(payload_fits(
        "PutObject",
        &Payload::Framed { checksum: None }
    ));
    assert!(!payload_fits("PutObject", &Payload::Empty));
    assert!(payload_fits(
        "CompleteMultipartUpload",
        &Payload::Digest([1; 32])
    ));
    assert!(!payload_fits(
        "CompleteMultipartUpload",
        &Payload::Framed { checksum: None }
    ));
    assert!(payload_fits("DeleteObject", &Payload::Empty));
    assert!(!payload_fits(
        "DeleteObject",
        &Payload::Framed { checksum: None }
    ));
}
use aruna_storage::storage::memory::MemoryStorage;

fn provider() -> AuthProvider {
    let storage = MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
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
    AuthProvider {
        driver_ctx,
        realm_id: RealmId([1u8; 32]),
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        encryption_key: CredentialEncryptionKey::derive(&[7u8; 32]),
        rate_limits: Arc::new(crate::rate_limit::ApiRateLimits::default()),
        query_keys: QueryKeys::default(),
        query_access: false,
    }
}

async fn store_access(provider: &AuthProvider, access: &UserAccess) {
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::USER_ACCESS_KEYSPACE;
    provider
        .driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: USER_ACCESS_KEYSPACE,
            key: access.access_key.as_bytes().into(),
            value: access.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

async fn store_session(provider: &AuthProvider, session: &S3Session) {
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::S3_SESSION_KEYSPACE;
    provider
        .driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_SESSION_KEYSPACE,
            key: session.access_key.as_bytes().into(),
            value: session.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

/// Stores the realm config with the provider's node as a member, so it may issue keys.
async fn store_realm(
    provider: &AuthProvider,
    mut config: aruna_core::structs::identity::realm::RealmConfigDocument,
) {
    use aruna_core::document::DocumentTarget;
    use aruna_core::effects::StorageEffect;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    config.ensure_node(provider.node_id, RealmNodeKind::Server);
    let target = DocumentTarget::RealmConfig {
        realm_id: provider.realm_id,
    };
    let actor = Actor {
        node_id: provider.node_id,
        user_id: UserId::nil(provider.realm_id),
        realm_id: provider.realm_id,
    };
    provider
        .driver_ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
}

fn issued_access(provider: &AuthProvider, issued_by: [u8; 32]) -> UserAccess {
    use ulid::Ulid;
    let mut access = UserAccess {
        access_key: UserAccess::build_access_key(&Ulid::generate().to_string()).unwrap(),
        user_identity: UserId::local(Ulid::generate(), provider.realm_id),
        group_id: Ulid::generate(),
        secret: EncryptedS3Secret::empty(),
        expiry: SystemTime::now() + std::time::Duration::from_secs(3600),
        path_restrictions: None,
        issued_by,
        revoked_at: None,
        session: None,
    };
    access
        .encrypt_secret(
            &CredentialEncryptionKey::derive(&[7u8; 32]),
            "plaintext-secret",
            [3; 24],
        )
        .unwrap();
    access
}

fn issued_session(provider: &AuthProvider, issued_by: [u8; 32], expiry: SystemTime) -> S3Session {
    use ulid::Ulid;
    let mut session = S3Session {
        access_key: S3Session::build_access_key(&Ulid::generate().to_string()).unwrap(),
        user_identity: UserId::local(Ulid::generate(), provider.realm_id),
        group_id: Ulid::generate(),
        secret: EncryptedS3Secret::empty(),
        token_hash: S3Session::hash_token("temporary-token"),
        expiry,
        path_restrictions: None,
        issued_by,
        last_used_at: None,
        previous: None,
        session: None,
    };
    session
        .encrypt_secret(
            &CredentialEncryptionKey::derive(&[7u8; 32]),
            "temporary-secret",
            [3; 24],
        )
        .unwrap();
    session
}

#[tokio::test]
async fn cutoff_denies_older() {
    // A user cutoff denies S3 keys issued before it and keeps later keys usable.
    use aruna_core::auth::{user_cutoff_expiry, user_cutoff_hash};
    use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
    use aruna_core::structs::identity::s3_session::SESSION_ACCESS_PREFIX;
    use ulid::Ulid;
    let provider = provider();
    let user = UserId::local(Ulid::generate(), provider.realm_id);
    let cutoff = aruna_clock::unix_timestamp_secs() + 60;
    let mut config = RealmConfigDocument::new(provider.realm_id, Vec::new(), 3);
    config.revoked_tokens.push(TokenRevocation {
        token_hash: user_cutoff_hash(&user),
        expires_at: user_cutoff_expiry(cutoff),
    });
    store_realm(&provider, config).await;
    let node = *provider.node_id.as_bytes();
    let older = Ulid::generate().to_string();
    let later = Ulid::from_parts((cutoff + 1) * 1000, 0).to_string();

    for key in [older.clone(), format!("{SESSION_ACCESS_PREFIX}{older}")] {
        let error = provider.admit_owner(&key, &user, node, false).await;
        let error = error.unwrap_err();
        assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);
    }
    provider
        .admit_owner(&later, &user, node, false)
        .await
        .unwrap();
    let other = UserId::local(Ulid::generate(), provider.realm_id);
    provider
        .admit_owner(&older, &other, node, false)
        .await
        .unwrap();
}

#[tokio::test]
async fn deactivated_owner_refused() {
    // With no cutoff stored, as once it left the revocation set after 366 days, a deactivated
    // owner's credential is still refused and deleted.
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::USER_KEYSPACE;
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    use aruna_core::structs::identity::user::User;
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
    let provider = provider();
    let config = RealmConfigDocument::new(provider.realm_id, Vec::new(), 3);
    store_realm(&provider, config).await;
    let node = *provider.node_id.as_bytes();
    let refused = issued_access(&provider, node);
    let active = issued_access(&provider, node);
    let owner = refused.user_identity;
    let user = User {
        user_id: owner,
        name: "former".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(DEACTIVATED_ATTRIBUTE.to_string(), "admin".to_string())].into(),
    };
    let write = StorageEffect::Write {
        key_space: USER_KEYSPACE,
        key: owner.to_bytes().into(),
        value: postcard::to_allocvec(&user).unwrap().into(),
        txn_id: None,
    };
    provider
        .driver_ctx
        .storage_handle
        .send_storage_effect(write)
        .await;
    for access in [&refused, &active] {
        store_access(&provider, access).await;
    }

    let error = provider
        .admit_owner(&refused.access_key, &owner, node, true)
        .await
        .unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);
    let gone = provider.query_user_access(&refused.access_key).await;
    assert_eq!(
        gone.unwrap_err().code(),
        &s3s::S3ErrorCode::InvalidAccessKeyId
    );

    let owner = active.user_identity;
    provider
        .admit_owner(&active.access_key, &owner, node, true)
        .await
        .unwrap();
    assert!(provider.query_user_access(&active.access_key).await.is_ok());
}

#[tokio::test]
async fn rejects_legacy_key() {
    // Legacy `{ulid}@{ulid}:workspace-{ulid}` ids must fail before any lookup.
    let provider = provider();
    let legacy = "01ARZ3NDEKTSV4RRFFQ69G5FAV@01ARZ3NDEKTSV4RRFFQ69G5FAW:workspace-01ARZ3";
    let error = provider.get_secret_key(legacy).await.unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
}

#[tokio::test]
async fn revoked_spends_nothing() {
    // A revoked credential must be rejected before it charges the owner's
    // shared rate budget, so a replayed revoked key cannot starve the owner.
    let mut provider = provider();
    provider.rate_limits = Arc::new(crate::rate_limit::ApiRateLimits::for_test(1));

    let live = issued_access(&provider, *provider.node_id.as_bytes());
    let revoked = UserAccess {
        revoked_at: Some(SystemTime::now()),
        ..live.clone()
    };
    let Err(error) = provider.admit_credential(&revoked) else {
        panic!("revoked credential admitted");
    };
    assert_eq!(error.code(), &s3s::S3ErrorCode::AccessDenied);

    assert!(provider.admit_credential(&live).is_ok());
}

// A key stored before keys named a session is its row alone: it admits its owner as before.
#[tokio::test]
async fn earlier_key_admits() {
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    let provider = provider();
    let node = *provider.node_id.as_bytes();
    let config = RealmConfigDocument::new(provider.realm_id, Vec::new(), 3);
    store_realm(&provider, config).await;
    let access = issued_access(&provider, node);
    assert_eq!(
        access.to_bytes().unwrap(),
        postcard::to_allocvec(&access).unwrap()
    );
    store_access(&provider, &access).await;
    let key = &access.access_key;
    let secret = provider.get_secret_key(key).await.unwrap();
    assert_eq!(secret.expose(), "plaintext-secret");
    let stored = provider.query_user_access(key).await.unwrap();
    assert_eq!(stored, access);
    provider.admit_credential(&stored).unwrap();
    let owner = &stored.user_identity;
    provider.admit_owner(key, owner, node, true).await.unwrap();
}

#[tokio::test]
async fn decrypts_on_issuer() {
    let provider = provider();

    let local = issued_access(&provider, *provider.node_id.as_bytes());
    store_access(&provider, &local).await;
    let secret = provider.get_secret_key(&local.access_key).await.unwrap();
    assert_eq!(secret.expose(), "plaintext-secret");

    // A record issued by another node (a copied DB) yields no usable secret.
    let foreign = issued_access(&provider, [9u8; 32]);
    store_access(&provider, &foreign).await;
    let error = provider
        .get_secret_key(&foreign.access_key)
        .await
        .unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
}

#[tokio::test]
async fn token_required_exact() {
    let provider = provider();
    let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000);
    let session = issued_session(
        &provider,
        *provider.node_id.as_bytes(),
        now + std::time::Duration::from_secs(600),
    );
    let uri = Uri::from_static("/");

    let missing = request_token_hash(&HeaderMap::new(), &uri).unwrap_err();
    assert_eq!(
        missing.code(),
        &s3s::S3ErrorCode::MissingAuthenticationToken
    );

    let mut headers = HeaderMap::new();
    headers.insert("x-amz-security-token", "wrong-token".parse().unwrap());
    let mismatch = request_token_hash(&headers, &uri).unwrap();
    let Err(error) = provider.admit_session(&session, &mismatch, now) else {
        panic!("mismatched session token admitted");
    };
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidToken);

    headers.insert("x-amz-security-token", "temporary-token".parse().unwrap());
    let exact = request_token_hash(&headers, &uri).unwrap();
    assert!(provider.admit_session(&session, &exact, now).is_ok());
    let Err(expired) = provider.admit_session(&session, &exact, session.expiry) else {
        panic!("expired session admitted");
    };
    assert_eq!(expired.code(), &s3s::S3ErrorCode::ExpiredToken);
}

#[tokio::test]
async fn session_never_degrades() {
    let provider = provider();
    let mut long_lived = issued_access(&provider, *provider.node_id.as_bytes());
    long_lived.access_key =
        S3Session::build_access_key(&ulid::Ulid::generate().to_string()).unwrap();
    long_lived.secret = EncryptedS3Secret::empty();
    long_lived
        .encrypt_secret(&provider.encryption_key, "long-lived-secret", [3; 24])
        .unwrap();
    store_access(&provider, &long_lived).await;

    let error = provider
        .get_secret_key(&long_lived.access_key)
        .await
        .unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
}

#[test]
fn query_token_supported() {
    let headers = HeaderMap::new();
    let uri = Uri::from_static("/?X-Amz-Security-Token=temporary-token");
    assert_eq!(
        request_token_hash(&headers, &uri).unwrap(),
        S3Session::hash_token("temporary-token")
    );

    let duplicate = Uri::from_static("/?X-Amz-Security-Token=one&X-Amz-Security-Token=two");
    let error = request_token_hash(&headers, &duplicate).unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidToken);
}

#[tokio::test]
async fn refreshed_keeps_signed() {
    // A request signed before a refresh carries the old token and verifies with the old secret.
    use aruna_core::structs::identity::s3_session::PreviousCredential;
    let provider = provider();
    let now = SystemTime::now();
    let node = *provider.node_id.as_bytes();
    let mut old = issued_session(&provider, node, now + std::time::Duration::from_secs(120));
    old.token_hash = S3Session::hash_token("previous-token");
    old.encrypt_secret(
        &CredentialEncryptionKey::derive(&[7u8; 32]),
        "previous-secret",
        [3; 24],
    )
    .unwrap();
    let mut session = S3Session {
        expiry: now + std::time::Duration::from_secs(3_600),
        ..old.clone()
    };
    session.token_hash = S3Session::hash_token("temporary-token");
    session
        .encrypt_secret(
            &CredentialEncryptionKey::derive(&[7u8; 32]),
            "temporary-secret",
            [3; 24],
        )
        .unwrap();
    session.previous = Some(PreviousCredential {
        secret: old.secret,
        token_hash: old.token_hash.clone(),
        expiry: old.expiry,
    });
    store_session(&provider, &session).await;

    for (token, expected) in [
        (Some(old.token_hash.clone()), "previous-secret"),
        (Some(session.token_hash.clone()), "temporary-secret"),
        (None, "temporary-secret"),
    ] {
        let secret = with_request_token(token, provider.get_secret_key(&session.access_key))
            .await
            .unwrap();
        assert_eq!(secret.expose(), expected);
    }
    assert!(
        provider
            .admit_session(&session, &old.token_hash, now)
            .is_ok()
    );
}

#[tokio::test]
async fn wrong_node_rejects() {
    let provider = provider();
    let expiry = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(2_000);
    let local = issued_session(&provider, *provider.node_id.as_bytes(), expiry);
    store_session(&provider, &local).await;
    assert_eq!(
        provider
            .get_secret_key(&local.access_key)
            .await
            .unwrap()
            .expose(),
        "temporary-secret"
    );
    let foreign = issued_session(&provider, [9u8; 32], expiry);
    store_session(&provider, &foreign).await;

    let error = provider
        .get_secret_key(&foreign.access_key)
        .await
        .unwrap_err();
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
    let Err(error) = provider.admit_session(
        &foreign,
        &S3Session::hash_token("temporary-token"),
        SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000),
    ) else {
        panic!("foreign session admitted");
    };
    assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidAccessKeyId);
}

/// One credential part a request may carry, so properties can mix credential forms freely.
#[derive(Clone, Debug)]
enum Part {
    QueryToken(String),
    HeaderToken(String),
    /// Presigned SigV4 query parameters for the access key.
    Presigned(String),
    /// SigV2 query parameters for the access key.
    Legacy(String),
    /// A SigV4 Authorization header for the access key, signing the token header or not.
    Signed(String, bool),
    /// A SigV2 Authorization header for the access key.
    Version2(String),
}

fn access_key() -> impl proptest::strategy::Strategy<Value = String> {
    use proptest::prelude::*;
    prop_oneof![
        Just("ASIA01JD8Z5Q4N0000000000000000".to_string()),
        Just("AKIALONGLIVEDKEY0001".to_string()),
        "[A-Z0-9]{4,24}",
    ]
}

fn credential_part() -> impl proptest::strategy::Strategy<Value = Part> {
    use proptest::prelude::*;
    let token = "[0-9a-f]{8,64}";
    prop_oneof![
        token.prop_map(Part::QueryToken),
        token.prop_map(Part::HeaderToken),
        access_key().prop_map(Part::Presigned),
        access_key().prop_map(Part::Legacy),
        (access_key(), any::<bool>()).prop_map(|(key, signs)| Part::Signed(key, signs)),
        access_key().prop_map(Part::Version2),
    ]
}

/// The headers and URI of a request carrying `parts` in order.
fn credential_request(parts: &[Part]) -> (HeaderMap, Uri) {
    let mut headers = HeaderMap::new();
    let mut query = Vec::new();
    let signature = "0".repeat(64);
    for part in parts {
        match part {
            Part::QueryToken(token) => query.push(format!("X-Amz-Security-Token={token}")),
            Part::HeaderToken(token) => {
                headers.append(TOKEN_HEADER, http::HeaderValue::from_str(token).unwrap());
            }
            Part::Presigned(key) => {
                query.push("X-Amz-Algorithm=AWS4-HMAC-SHA256".to_string());
                query.push(format!(
                    "X-Amz-Credential={key}%2F20261005%2Fus-east-1%2Fs3%2Faws4_request"
                ));
                query.push(format!("X-Amz-Signature={signature}"));
            }
            Part::Legacy(key) => {
                query.push(format!("AWSAccessKeyId={key}"));
                query.push("Signature=c2lnbmF0dXJl".to_string());
            }
            Part::Signed(key, signs) => {
                let names = if *signs {
                    "host;x-amz-date;x-amz-security-token"
                } else {
                    "host;x-amz-date"
                };
                let value = format!(
                    "AWS4-HMAC-SHA256 Credential={key}/20261005/us-east-1/s3/aws4_request, \
                     SignedHeaders={names}, Signature={signature}"
                );
                let value = http::HeaderValue::from_str(&value).unwrap();
                headers.append(http::header::AUTHORIZATION, value);
            }
            Part::Version2(key) => {
                let value =
                    http::HeaderValue::from_str(&format!("AWS {key}:c2lnbmF0dXJl")).unwrap();
                headers.append(http::header::AUTHORIZATION, value);
            }
        }
    }
    let uri = if query.is_empty() {
        "/bucket/key".to_string()
    } else {
        format!("/bucket/key?{}", query.join("&"))
    };
    (headers, uri.parse().unwrap())
}

proptest::proptest! {
    #![proptest_config(crate::tests::seeded(512))]

    // Credential forms never mix: a query token beside a header token or SigV2 parameters is
    // refused, and a request both guards admit is served by exactly the one token it carries.
    #[test]
    fn credential_forms_exclusive(
        parts in proptest::collection::vec(credential_part(), 0..5),
    ) {
        let (headers, uri) = credential_request(&parts);
        let refused = query_token_refused(&headers, &uri) || header_token_refused(&headers, &uri);
        let query_tokens: Vec<&String> = parts
            .iter()
            .filter_map(|part| match part {
                Part::QueryToken(token) => Some(token),
                _ => None,
            })
            .collect();
        let header_tokens: Vec<&String> = parts
            .iter()
            .filter_map(|part| match part {
                Part::HeaderToken(token) => Some(token),
                _ => None,
            })
            .collect();
        let legacy = parts.iter().any(|part| matches!(part, Part::Legacy(_)));
        if !query_tokens.is_empty() && (!header_tokens.is_empty() || legacy) {
            proptest::prop_assert!(refused, "mixed credential forms admitted");
        }
        let tokens: Vec<&String> = query_tokens.iter().chain(&header_tokens).copied().collect();
        if !refused && !tokens.is_empty() {
            proptest::prop_assert_eq!(tokens.len(), 1);
            let expected = S3Session::hash_token(tokens[0]);
            proptest::prop_assert_eq!(request_token(&headers, &uri), Some(expected));
        }
        if !refused && !query_tokens.is_empty() {
            let session = parts.iter().any(|part| {
                matches!(part, Part::Presigned(key) | Part::Signed(key, _)
                    if S3Session::is_session_key(key))
            });
            proptest::prop_assert!(session, "a query token admitted without a session key");
        }
    }

    // No token or object key text appears in an error built while checking it, up to the
    // token and key decoders, nor in the formatted headers once they are hidden for logging.
    #[test]
    fn credentials_never_shown(token in "[0-9a-f]{63}[g-z]", key in "[A-Za-z0-9+/]{43}") {
        let mut headers = HeaderMap::new();
        for _ in 0..2 {
            headers.append(TOKEN_HEADER, http::HeaderValue::from_str(&token).unwrap());
        }
        headers.append(OBJECT_KEY_HEADER, http::HeaderValue::from_str(&key).unwrap());
        let uri: Uri = format!("/bucket/key?X-Amz-Security-Token={token}").parse().unwrap();
        let mut signed = HeaderMap::new();
        signed.insert(TOKEN_HEADER, http::HeaderValue::from_str(&token).unwrap());
        signed.insert(OBJECT_KEY_HEADER, http::HeaderValue::from_str(&key).unwrap());
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential=AKIALONGLIVEDKEY0001/20261005/us-east-1/s3/aws4_request, \
             SignedHeaders=host;x-amz-date;{TOKEN_HEADER};{OBJECT_KEY_HEADER}, Signature={}",
            "0a".repeat(32)
        );
        signed.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&authorization).unwrap(),
        );
        let plain: Uri = "/bucket/key".parse().unwrap();
        let errors = [
            request_token_hash(&headers, &uri).err(),
            credential_token(&headers, &uri, "TOKENKEY").err(),
            request_object_key(&headers, &uri, "PutObject").err(),
            credential_token(&signed, &plain, "TOKENKEY").err(),
            request_object_key(&signed, &plain, "GetObject").err(),
        ];
        for error in errors {
            let text = format!("{:?}", error.expect("each check refuses this request"));
            proptest::prop_assert!(!text.contains(&token) && !text.contains(&key), "{}", text);
        }
        hide_tokens(&mut headers);
        let shown = format!("{headers:?}");
        proptest::prop_assert!(!shown.contains(&token) && !shown.contains(&key), "{}", shown);
    }

    // A strict SigV4 Authorization value yields exactly its SignedHeaders list; any changed
    // or cut value yields nothing or a list of header names only.
    #[test]
    fn signed_names_strict(
        names in "[a-z0-9-]{1,12}(;[a-z0-9-]{1,12}){0,4}",
        key in "[A-Z0-9]{4,20}",
        at in proptest::prelude::any::<proptest::sample::Index>(),
        byte in proptest::prelude::any::<u8>(),
        cut in proptest::prelude::any::<proptest::sample::Index>(),
    ) {
        let value = format!(
            "AWS4-HMAC-SHA256 Credential={key}/20261005/us-east-1/s3/aws4_request, \
             SignedHeaders={names}, Signature={}",
            "0a".repeat(32)
        );
        proptest::prop_assert_eq!(signed_names(&value), Some(names.as_str()));
        let mut chars: Vec<char> = value.chars().collect();
        let index = at.index(chars.len());
        chars[index] = char::from(byte);
        let changed: String = chars.into_iter().collect();
        for candidate in [changed.as_str(), &value[..cut.index(value.len())]] {
            if let Some(list) = signed_names(candidate) {
                let header_name = |name: &str| {
                    !name.is_empty()
                        && name.bytes().all(|b| {
                            b.is_ascii_lowercase()
                                || b.is_ascii_digit()
                                || b"!#$%&'*+-.^_`|~".contains(&b)
                        })
                };
                proptest::prop_assert!(list.split(';').all(header_name), "{}", candidate);
            }
        }
    }
}
