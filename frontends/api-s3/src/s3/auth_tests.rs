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
