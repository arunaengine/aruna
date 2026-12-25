//! Tests S3 session minting limits, listing, secret hiding, and revocation behavior.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::UnrestrictedAuth;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_storage::storage::memory::MemoryStorage;
use axum::response::IntoResponse;
use tempfile::TempDir;

async fn setup_node() -> (TempDir, Arc<ServerState>, AuthContext) {
    let directory = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let state = Arc::new(
        ServerState::new(
            Arc::new(DriverContext {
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
            }),
            realm_id,
            iroh::SecretKey::generate().public(),
            NodeCapabilities::user_node(realm_id).unwrap(),
            false,
            None,
            JobsRuntime::new(),
        )
        .await,
    );
    let auth = AuthContext {
        user_id: UserId::new(Ulid::generate(), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    (directory, state, auth)
}

async fn issue_session(
    state: &ServerState,
    user_identity: UserId,
    group_id: Ulid,
    issued_by: [u8; 32],
) -> S3SessionCredentials {
    let now = SystemTime::now();
    drive(
        CreateS3Operation::new(
            CreateS3Config {
                user_identity,
                group_id,
                now,
                expiry: now + Duration::from_secs(600),
                path_restrictions: None,
                issued_by,
                session: None,
            },
            state.credential_encryption_key().clone(),
        ),
        &state.get_ctx(),
    )
    .await
    .unwrap()
}

async fn stored_session(state: &ServerState, access_key: &str) -> Option<S3Session> {
    drive(
        GetS3Operation::new(access_key.to_string()),
        &state.get_ctx(),
    )
    .await
    .unwrap()
}

#[test]
fn mint_needs_group() {
    assert!(serde_json::from_value::<S3SessionRequest>(serde_json::json!({})).is_err());
}

#[test]
fn expiry_caps_hour() {
    let now = UNIX_EPOCH + Duration::from_secs(1_000);
    assert_eq!(
        session_expiry(now, 10_000).unwrap(),
        UNIX_EPOCH + Duration::from_secs(4_600)
    );
}

#[test]
fn expiry_caps_bearer() {
    let now = UNIX_EPOCH + Duration::from_secs(1_000);
    assert_eq!(
        session_expiry(now, 2_500).unwrap(),
        UNIX_EPOCH + Duration::from_secs(2_500)
    );
}

#[tokio::test]
async fn mint_checks_member() {
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let state = ServerState::new(
        Arc::new(DriverContext {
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
        }),
        realm_id,
        node_id,
        NodeCapabilities::user_node(realm_id).unwrap(),
        false,
        None,
        JobsRuntime::new(),
    )
    .await;
    let group_id = Ulid::from_bytes([3u8; 16]);
    let member = UserId::new(Ulid::from_bytes([4u8; 16]), realm_id);
    let stranger = UserId::new(Ulid::from_bytes([5u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id: member,
        realm_id,
    };
    let authorization = GroupAuthorizationDocument::default_group_doc(member, realm_id, group_id);
    let group = Group {
        display_name: "session-group".to_string(),
        group_id,
        realm_id,
        roles: authorization.roles.keys().copied().collect(),
        owner: member,
    };
    for (key_space, value) in [
        (AUTH_KEYSPACE, authorization.to_bytes(&actor).unwrap()),
        (GROUP_KEYSPACE, group.to_bytes(&actor).unwrap()),
    ] {
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: group_id.to_bytes().to_vec().into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }
    let member_auth = AuthContext {
        user_id: member,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let stranger_auth = AuthContext {
        user_id: stranger,
        ..member_auth.clone()
    };

    assert!(
        ensure_membership(&state, &member_auth, group_id)
            .await
            .is_ok()
    );
    assert!(matches!(
        ensure_membership(&state, &stranger_auth, group_id).await,
        Err(ServerError::Forbidden)
    ));
}

#[tokio::test]
async fn lists_own_sessions() {
    // Sessions of every group the caller holds one in, and of no other user.
    let (_directory, state, auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let first_group = Ulid::generate();
    let second_group = Ulid::generate();
    let first = issue_session(&state, auth.user_id, first_group, issuer).await;
    let second = issue_session(&state, auth.user_id, second_group, issuer).await;
    let stranger = AuthContext {
        user_id: UserId::new(Ulid::generate(), auth.realm_id),
        ..auth.clone()
    };
    let theirs = issue_session(&state, stranger.user_id, first_group, issuer).await;

    let (_, Json(listed)) = list_s3_sessions(State(state.clone()), UnrestrictedAuth(auth))
        .await
        .unwrap();
    let keys: Vec<&str> = listed
        .sessions
        .iter()
        .map(|session| session.access_key_id.as_str())
        .collect();
    assert_eq!(listed.sessions.len(), 2);
    assert!(keys.contains(&first.access_key_id.as_str()));
    assert!(keys.contains(&second.access_key_id.as_str()));
    assert!(
        listed
            .sessions
            .iter()
            .all(|session| session.created_at.is_some())
    );
    assert!(
        listed
            .sessions
            .iter()
            .any(|session| session.group.id == second_group.to_string())
    );

    let (_, Json(listed)) = list_s3_sessions(State(state), UnrestrictedAuth(stranger))
        .await
        .unwrap();
    assert_eq!(listed.sessions.len(), 1);
    assert_eq!(listed.sessions[0].access_key_id, theirs.access_key_id);
}

#[tokio::test]
async fn revoke_prunes_index() {
    // A stale owner index would break the next exchange for that group.
    let (_directory, state, auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let group_id = Ulid::generate();
    let dropped = issue_session(&state, auth.user_id, group_id, issuer).await;
    let kept = issue_session(&state, auth.user_id, group_id, issuer).await;

    revoke_s3_session(
        State(state.clone()),
        UnrestrictedAuth(auth.clone()),
        Path(dropped.access_key_id),
    )
    .await
    .unwrap();
    let issued = issue_session(&state, auth.user_id, group_id, issuer).await;

    let (_, Json(listed)) = list_s3_sessions(State(state), UnrestrictedAuth(auth))
        .await
        .unwrap();
    let keys: Vec<&str> = listed
        .sessions
        .iter()
        .map(|session| session.access_key_id.as_str())
        .collect();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&kept.access_key_id.as_str()));
    assert!(keys.contains(&issued.access_key_id.as_str()));
}

#[tokio::test]
async fn hides_session_secrets() {
    let (_directory, state, auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let issued = issue_session(&state, auth.user_id, Ulid::generate(), issuer).await;

    let (_, Json(listed)) = list_s3_sessions(State(state), UnrestrictedAuth(auth))
        .await
        .unwrap();
    let body = serde_json::to_string(&listed).unwrap();
    assert!(!body.contains(issued.secret_access_key.expose()));
    assert!(!body.contains(issued.session_token.expose()));
    assert!(!body.contains("secret"));
    assert!(!body.contains("token"));
}

#[tokio::test]
async fn revoke_drops_session() {
    let (_directory, state, auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let issued = issue_session(&state, auth.user_id, Ulid::generate(), issuer).await;

    let status = revoke_s3_session(
        State(state.clone()),
        UnrestrictedAuth(auth.clone()),
        Path(issued.access_key_id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(
        stored_session(&state, &issued.access_key_id)
            .await
            .is_none()
    );

    let (_, Json(listed)) = list_s3_sessions(State(state.clone()), UnrestrictedAuth(auth.clone()))
        .await
        .unwrap();
    assert!(listed.sessions.is_empty());
    let refreshed = refresh_s3_session(
        State(state.clone()),
        UnrestrictedAuth(auth.clone()),
        Extension(Some(ValidatedBearer::new_for_test("bearer"))),
        Path(issued.access_key_id.clone()),
    )
    .await;
    assert!(matches!(refreshed, Err(ServerError::NotFound)));
    let repeated = revoke_s3_session(
        State(state),
        UnrestrictedAuth(auth),
        Path(issued.access_key_id),
    )
    .await
    .unwrap_err();
    assert_eq!(repeated.into_response().status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn restricted_cannot_manage() {
    // Listing, rotating and revoking cover every group of the owner, so a restricted token
    // must not reach them and must leave the session untouched.
    let (_directory, state, mut auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let issued = issue_session(&state, auth.user_id, Ulid::generate(), issuer).await;
    auth.path_restrictions = Some(vec![PathRestriction {
        pattern: format!("/{}/g/{}/data/**", auth.realm_id, Ulid::generate()),
        permission: aruna_core::structs::identity::auth::Permission::READ,
    }]);

    // The session routes take `UnrestrictedAuth`, so the refusal is the extractor's.
    let refused = crate::auth::extract::<UnrestrictedAuth>(&state, Some(auth)).await;
    assert_eq!(refused.err(), Some(StatusCode::FORBIDDEN));
    assert!(
        stored_session(&state, &issued.access_key_id)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn revoke_hides_foreign() {
    // Another user's key must answer as unknown rather than denied.
    let (_directory, state, auth) = setup_node().await;
    let issuer = *state.get_node_id().as_bytes();
    let issued = issue_session(&state, auth.user_id, Ulid::generate(), issuer).await;
    let stranger = AuthContext {
        user_id: UserId::new(Ulid::generate(), auth.realm_id),
        ..auth
    };

    let error = revoke_s3_session(
        State(state.clone()),
        UnrestrictedAuth(stranger),
        Path(issued.access_key_id.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::NOT_FOUND);
    assert!(
        stored_session(&state, &issued.access_key_id)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn revoke_scoped_node() {
    // A session another node issued is neither listed nor revocable here.
    let (_directory, state, auth) = setup_node().await;
    let issued = issue_session(&state, auth.user_id, Ulid::generate(), [9u8; 32]).await;

    let error = revoke_s3_session(
        State(state.clone()),
        UnrestrictedAuth(auth.clone()),
        Path(issued.access_key_id.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::NOT_FOUND);
    assert!(
        stored_session(&state, &issued.access_key_id)
            .await
            .is_some()
    );

    let (_, Json(listed)) = list_s3_sessions(State(state), UnrestrictedAuth(auth))
        .await
        .unwrap();
    assert!(listed.sessions.is_empty());
}

#[tokio::test]
async fn session_rule_holds() {
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::request_policy::{PolicyKind, PolicyRequestExtras, RequestPolicy};
    use aruna_core::structs::identity::auth::{Permission, SessionKind, SessionRef};
    use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument};
    use aruna_core::structs::storage::blob::UserAccess;
    use aruna_ops_data::s3::access::admit::{PathRequest, build_authorization_path};
    use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
    let (_directory, state, mut auth) = setup_node().await;
    let realm_id = auth.realm_id;
    let group_id = Ulid::from_bytes([3u8; 16]);
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: auth.user_id,
        realm_id,
    };
    let mut rules = GroupAuthorizationDocument::default_group_doc(auth.user_id, realm_id, group_id);
    rules.policies = vec![RequestPolicy {
        policy_id: Ulid::generate(),
        name: "assistant-reads-only".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "permission == 'write' && request.session.kind == 'assistant'".to_string(),
        enabled: true,
    }];
    let group = Group {
        display_name: "session-group".to_string(),
        group_id,
        realm_id,
        roles: rules.roles.keys().copied().collect(),
        owner: auth.user_id,
    };
    let realm_config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    let realm_rules = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let (realm_key, group_key) = (realm_id.as_bytes().to_vec(), group_id.to_bytes().to_vec());
    for (key_space, key, value) in [
        (
            REALM_CONFIG_KEYSPACE,
            realm_key.clone(),
            realm_config.to_bytes(&actor),
        ),
        (AUTH_KEYSPACE, realm_key, realm_rules.to_bytes(&actor)),
        (AUTH_KEYSPACE, group_key.clone(), rules.to_bytes(&actor)),
        (GROUP_KEYSPACE, group_key, group.to_bytes(&actor)),
    ] {
        let value = value.unwrap();
        let effect = StorageEffect::Write {
            key_space,
            key: key.into(),
            value: value.into(),
            txn_id: None,
        };
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(effect)
            .await;
    }
    auth.session = Some(SessionRef {
        sid: "assistant-session".to_string(),
        kind: SessionKind::Assistant,
        name: None,
        via: None,
    });
    let bucket = aruna_ops_identity::testing::group_bucket(group_id, auth.user_id);
    let write = async |context: &AuthContext, path: &str| {
        let extras = PolicyRequestExtras::default();
        let check = AuthorizeOperation::new(realm_id, context, path, &Permission::WRITE, extras);
        drive(check, &state.get_ctx()).await
    };
    let root = group_permission_path(realm_id, group_id, state.get_node_id());
    let member = AuthContext::new(auth.user_id, realm_id);
    let plain = write(&member, &format!("{root}/study/a.txt")).await;
    assert_eq!(plain, Ok(()), "the member itself may write");
    let direct = write(&auth, &format!("{root}/study/a.txt")).await;
    assert!(direct.is_err(), "the rule refuses the assistant itself");

    let bearer = ValidatedBearer::new_for_test("token");
    let request = S3SessionRequest {
        group_id: group_id.to_string(),
    };
    let exchanged = create_s3_session(
        State(state.clone()),
        RealmAuth(auth.clone()),
        Extension(Some(bearer)),
        JsonBody(request),
    );
    let (_, Json(issued)) = exchanged.await.expect("the exchange passes");
    let session = stored_session(&state, &issued.access_key_id).await;
    let access = session.unwrap().as_user_access();
    let request = PathRequest {
        realm_id,
        node_id: state.get_node_id(),
        access: &access,
        bucket: Some("study"),
        bucket_info: Some(&bucket),
        key: Some("a.txt"),
        operation: "PutObject",
    };
    let built = build_authorization_path(request).unwrap();
    let signed = write(&built.context, &built.path).await;
    assert!(signed.is_err(), "the rule refuses the assistant over S3");
    // Access that names no session, as every stored one from before, keeps its rights.
    let earlier = UserAccess {
        session: None,
        ..access.clone()
    };
    let request = PathRequest {
        access: &earlier,
        ..request
    };
    let built = build_authorization_path(request).unwrap();
    let signed = write(&built.context, &built.path).await;
    assert_eq!(signed, Ok(()), "the owner may write as before");
}
