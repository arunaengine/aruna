//! Tests S3 credential issuance, path scope narrowing, and who may list or revoke them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::{RealmAuth, TokenAuth, UnrestrictedAuth};
use crate::error::ServerError;
use crate::tests::routes::{
    seed_group_docs, seed_realm_auth, seed_realm_config, test_state as build_state, test_storage,
};
use aruna_core::auth::{REVOCATION_GRACE_SECS, user_cutoff_expiry, user_cutoff_hash};
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE, USER_KEYSPACE};
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::auth::{Actor, AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind, TokenRevocation,
};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use aruna_ops_data::s3::access::admit::{AdmitOwnerConfig, AdmitOwnerError, AdmitOwnerOperation};
use aruna_runner::testing::{test_context, write_value};
use aruna_wire::session::S3SessionRequest;
use std::sync::Arc;
use tempfile::TempDir;
use ulid::Ulid;

async fn test_state() -> (TempDir, Arc<ServerState>, AuthContext) {
    let (storage_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let state = Arc::new(
        build_state(
            Arc::new(test_context(storage)),
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await,
    );
    let auth = AuthContext {
        user_id: UserId::new(Ulid::from_bytes([3u8; 16]), realm_id),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    (storage_dir, state, auth)
}

fn test_auth_context(path_restrictions: Option<Vec<PathRestriction>>) -> AuthContext {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    AuthContext {
        user_id: UserId::new(Ulid::from_bytes([9u8; 16]), realm_id),
        realm_id,
        path_restrictions,
        session: None,
    }
}

/// State whose caller holds group write, plus a credential of another member.
async fn revoke_state() -> (TempDir, Arc<ServerState>, AuthContext, String) {
    let (dir, state, auth) = test_state().await;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let group_id = Ulid::from_bytes([4u8; 16]);
    let owner = UserId::new(Ulid::from_bytes([5u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id: auth.user_id,
        realm_id,
    };
    seed_realm_config(&state.get_ctx(), realm_id, &actor).await;
    seed_realm_auth(&state.get_ctx(), realm_id, &actor).await;
    seed_group_docs(
        &state.get_ctx(),
        realm_id,
        &actor,
        group_id,
        "credential-group",
        auth.user_id,
    )
    .await;

    let (access_key_id, _, _) = drive(
        CreateUserOperation::new(
            CreateUserConfig {
                user_identity: owner,
                group_id,
                expiry: SystemTime::now() + Duration::from_secs(3600),
                path_restrictions: None,
                issued_by: *node_id.as_bytes(),
                session: None,
            },
            state.credential_encryption_key().clone(),
        ),
        &state.get_ctx(),
    )
    .await
    .unwrap();

    (dir, state, auth, access_key_id)
}

/// Group whose only role for the caller carries the given permissions.
async fn scoped_state(
    permissions: Vec<(String, Permission)>,
) -> (TempDir, Arc<ServerState>, AuthContext, Ulid) {
    use std::collections::{HashMap, HashSet};
    let (dir, state, auth) = test_state().await;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let group_id = Ulid::from_bytes([7u8; 16]);
    let actor = Actor {
        node_id,
        user_id: auth.user_id,
        realm_id,
    };
    let role_id = Ulid::from_bytes([8u8; 16]);
    let group_auth = GroupAuthorizationDocument {
        group_id,
        roles: HashMap::from([(
            role_id,
            aruna_core::structs::identity::auth::Role {
                role_id,
                name: "scoped".to_string(),
                permissions: permissions.into_iter().collect(),
                assigned_users: HashSet::from([auth.user_id]),
            },
        )]),
        policies: Vec::new(),
    };
    let group = Group {
        display_name: "scoped-group".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner: auth.user_id,
    };
    for (key_space, key, value) in [
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            RealmConfigDocument::default_for_realm(realm_id, Vec::new())
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            RealmAuthorizationDocument::default_realm_doc(realm_id)
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group_auth.to_bytes(&actor).unwrap(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group.to_bytes(&actor).unwrap(),
        ),
    ] {
        state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }

    (dir, state, auth, group_id)
}

async fn create_credential(
    state: &Arc<ServerState>,
    auth: &AuthContext,
    group_id: Ulid,
    path_restrictions: Option<Vec<CreatePathRestriction>>,
) -> ServerResult<(StatusCode, Json<CreateS3Response>)> {
    create_s3_credentials(
        State(state.clone()),
        TokenAuth(auth.clone()),
        Extension(Some(crate::auth::ValidatedBearer::new_for_test("bearer"))),
        JsonBody(CreateS3Request {
            group_id: group_id.to_string(),
            expires_in_seconds: None,
            path_restrictions,
            encrypted_buckets: None,
            token_public_key: None,
        }),
    )
    .await
}

#[test]
fn bearer_bounds_expiry() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let bearer = 1_000_000 + 3_600;
    let expiry = credential_expiry(now, None, Some(bearer)).unwrap();
    assert_eq!(expiry, SystemTime::UNIX_EPOCH + Duration::from_secs(bearer));
    let shorter = credential_expiry(now, Some(600), Some(bearer)).unwrap();
    assert_eq!(shorter, now + Duration::from_secs(600));
}

#[test]
fn uncapped_keeps_request() {
    // Without a cap any lifetime from 60 seconds holds, and none at all means never.
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    assert_eq!(credential_expiry(now, None, None).unwrap(), never_expiry());
    let decade = 10 * 365 * 24 * 60 * 60;
    let long = credential_expiry(now, Some(decade), None).unwrap();
    assert_eq!(long, now + Duration::from_secs(decade));
    assert_eq!(
        credential_expiry(now, Some(u64::MAX), None).unwrap(),
        never_expiry()
    );
    let short = credential_expiry(now, Some(59), None);
    assert!(matches!(short, Err(ServerError::BadRequest)));
    assert_eq!(format_system_time(never_expiry()), "9999-12-31T23:59:59Z");
}

#[test]
fn ending_bearer_refused() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let result = credential_expiry(now, Some(600), Some(1_000_000 + 30));
    assert!(matches!(result, Err(ServerError::BadRequest)));
}

#[tokio::test]
async fn never_listed_null() {
    // An unrestricted caller's credential without a lifetime lasts until revoked: no expiry.
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let data = format!("/{realm_id}/g/{group_id}/data/**");
    let (_dir, state, auth, group_id) = scoped_state(vec![(data, Permission::WRITE)]).await;
    let (_, Json(created)) = create_credential(&state, &auth, group_id, None)
        .await
        .unwrap();

    let (_, Json(listed)) = list_s3_credentials(
        State(state),
        UnrestrictedAuth(auth),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();
    let [entry] = listed.credentials.as_slice() else {
        panic!("expected one credential, got {:?}", listed.credentials);
    };
    assert_eq!(entry.access_key_id, created.access_key_id);
    assert_eq!(entry.expires_at, None);
    assert_eq!(entry.status, CredentialStatusResponse::Active);
}

#[tokio::test]
async fn viewer_takes_credential() {
    // Read on the group data root is enough: the credential cannot widen it.
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let (_dir, state, auth, group_id) = scoped_state(vec![(
        format!("/{realm_id}/g/{group_id}/data/**"),
        Permission::READ,
    )])
    .await;

    assert!(
        create_credential(&state, &auth, group_id, None)
            .await
            .is_ok()
    );
    let (_, Json(response)) = create_credential(
        &state,
        &auth,
        group_id,
        Some(vec![CreatePathRestriction {
            pattern: "shared/**".to_string(),
            permission: "READ".to_string(),
        }]),
    )
    .await
    .unwrap();
    assert!(!response.access_secret.is_empty());
}

// Of keys made at the same moment only one commit wins. Each of the others loses at most once to
// every other one, so four keys fit into the attempts of a request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_keys_stored() {
    let group_id = Ulid::from_bytes([7u8; 16]);
    let path = format!("/{}/g/{group_id}/data/**", RealmId::from_bytes([1u8; 32]));
    let (_dir, state, auth, group_id) = scoped_state(vec![(path, Permission::READ)]).await;
    for round in 1..=3 {
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let (state, auth) = (state.clone(), auth.clone());
            requests.spawn(async move { create_credential(&state, &auth, group_id, None).await });
        }
        for created in requests.join_all().await {
            assert_eq!(created.unwrap().0, StatusCode::CREATED);
        }
        assert_eq!(access_rows(&state).await.len(), 4 * round);
    }
}

// A lifted ban leaves the cutoff of the account some minutes ahead. A key or an S3 session made
// then works, and neither works once the account is banned again.
#[tokio::test]
async fn keys_after_ban() {
    use super::sessions::create_s3_session;
    let group_id = Ulid::from_bytes([7u8; 16]);
    let path = format!("/{}/g/{group_id}/data/**", RealmId::from_bytes([1u8; 32]));
    let (_dir, state, auth, group_id) = scoped_state(vec![(path, Permission::READ)]).await;
    let (realm_id, node_id, ctx) = (auth.realm_id, state.get_node_id(), state.get_ctx());
    let actor = Actor {
        node_id,
        user_id: auth.user_id,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::Server);
    let ahead = unix_timestamp_millis() / 1000 + REVOCATION_GRACE_SECS;
    config.revoked_tokens.push(TokenRevocation {
        token_hash: user_cutoff_hash(&auth.user_id),
        expires_at: user_cutoff_expiry(ahead),
    });
    let row = config.to_bytes(&actor).unwrap();
    let key = realm_id.as_bytes().to_vec();
    write_value(&ctx.storage_handle, REALM_CONFIG_KEYSPACE, key, row).await;

    let (_, Json(key)) = create_credential(&state, &auth, group_id, None)
        .await
        .unwrap();
    let (_, Json(session)) = create_s3_session(
        State(state.clone()),
        RealmAuth(auth.clone()),
        Extension(Some(crate::auth::ValidatedBearer::new_for_test("bearer"))),
        JsonBody(S3SessionRequest {
            group_id: group_id.to_string(),
        }),
    )
    .await
    .unwrap();
    let banned = User {
        user_id: auth.user_id,
        name: "member".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string())].into(),
    };
    for access_key in [key.access_key_id, session.access_key_id] {
        let admit = || {
            let config = AdmitOwnerConfig {
                realm_id,
                access_key: access_key.clone(),
                user_id: auth.user_id,
                issued_by: *node_id.as_bytes(),
                revoke: false,
            };
            drive(AdmitOwnerOperation::new(config), &ctx)
        };
        assert_eq!(admit().await, Ok(()));
        let (user, row) = (auth.user_id.to_bytes(), banned.to_bytes(&actor).unwrap());
        write_value(&ctx.storage_handle, USER_KEYSPACE, user.to_vec(), row).await;
        assert_eq!(admit().await, Err(AdmitOwnerError::Deactivated));
        let gone = StorageEffect::Delete {
            key_space: USER_KEYSPACE,
            key: user.to_vec().into(),
            txn_id: None,
        };
        ctx.storage_handle.send_storage_effect(gone).await;
    }
}

#[tokio::test]
async fn viewer_cannot_write() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let (_dir, state, auth, group_id) = scoped_state(vec![(
        format!("/{realm_id}/g/{group_id}/data/**"),
        Permission::READ,
    )])
    .await;

    let error = create_credential(
        &state,
        &auth,
        group_id,
        Some(vec![CreatePathRestriction {
            pattern: "shared/**".to_string(),
            permission: "WRITE".to_string(),
        }]),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ServerError::Forbidden));
    // A denied issuance must leave no credential row behind.
    assert!(access_rows(&state).await.is_empty());
}

/// Every persisted user-access row, for proving a denial wrote nothing.
async fn access_rows(state: &ServerState) -> Vec<(byteview::ByteView, byteview::ByteView)> {
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::handle::Handle;
    use aruna_core::keyspaces::USER_ACCESS_KEYSPACE;
    match state
        .get_ctx()
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Iter {
            key_space: USER_ACCESS_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values,
        other => panic!("unexpected access iter result: {other:?}"),
    }
}

#[tokio::test]
async fn subpath_takes_credential() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let group_root = group_permission_path(realm_id, group_id, node_id);
    let (_dir, state, auth, group_id) = scoped_state(vec![(
        format!("{group_root}/study/imaging/**"),
        Permission::READ,
    )])
    .await;

    assert!(
        create_credential(&state, &auth, group_id, None)
            .await
            .is_ok()
    );
    assert!(
        create_credential(
            &state,
            &auth,
            group_id,
            Some(vec![CreatePathRestriction {
                pattern: "study/imaging/**".to_string(),
                permission: "READ".to_string(),
            }]),
        )
        .await
        .is_ok()
    );
}

#[tokio::test]
async fn outsider_refused() {
    let (_dir, state, auth, group_id) = scoped_state(vec![(
        "/other/g/group/data/**".to_string(),
        Permission::WRITE,
    )])
    .await;

    assert!(matches!(
        create_credential(&state, &auth, group_id, None).await,
        Err(ServerError::Forbidden)
    ));
}

#[tokio::test]
async fn unknown_group_refused() {
    // A group without an authorization document is refused, never a 500.
    let (_dir, state, auth, _) = scoped_state(vec![(
        "/other/g/group/data/**".to_string(),
        Permission::READ,
    )])
    .await;

    assert!(matches!(
        create_credential(&state, &auth, Ulid::from_bytes([9u8; 16]), None).await,
        Err(ServerError::Forbidden)
    ));
}

#[tokio::test]
async fn writer_cannot_revoke() {
    // Group write must not reach the S3 credential of another member.
    let (_dir, state, auth, access_key_id) = revoke_state().await;

    let error = revoke_s3_credentials(
        State(state.clone()),
        UnrestrictedAuth(auth),
        Path(access_key_id.clone()),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, ServerError::Forbidden));
    let credential = drive(GetAccessOperation::new(access_key_id), &state.get_ctx())
        .await
        .unwrap();
    assert!(!credential.is_revoked());
}

#[test]
fn group_root_canonical() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([2u8; 16]);
    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();

    let group_root = group_permission_path(realm_id, group_id, node_id);
    assert_eq!(
        group_root,
        format!("/{realm_id}/g/{group_id}/data/{node_id}")
    );
}

#[test]
fn permission_case_insensitive() {
    assert_eq!(
        parse_permission("read").unwrap(),
        aruna_core::structs::identity::auth::Permission::READ
    );
    assert_eq!(
        parse_permission("WRITE").unwrap(),
        aruna_core::structs::identity::auth::Permission::WRITE
    );
    assert_eq!(
        parse_permission("Deny").unwrap(),
        aruna_core::structs::identity::auth::Permission::DENY
    );
}

#[test]
fn delegation_accepts_descendants() {
    assert_eq!(
        DelegationScope::parse_supported("/root/path", "node"),
        Some(DelegationScope::exact("/root/path".to_string()))
    );
    assert_eq!(
        DelegationScope::parse_supported("/root/path/**", "node"),
        Some(DelegationScope::descendants("/root/path".to_string()))
    );
    assert_eq!(
        DelegationScope::parse_supported("/root/*/path", "node"),
        None
    );
    assert_eq!(
        DelegationScope::parse_supported("/root/**/path", "node"),
        None
    );
    assert_eq!(
        DelegationScope::parse_supported("relative/path", "node"),
        None
    );
}

#[test]
fn any_node_scope() {
    let scope =
        DelegationScope::parse_supported("/realm/g/group/data/*/bucket/**", "node").unwrap();
    assert_eq!(scope.root, "/realm/g/group/data/node/bucket");
    assert!(scope.is_within("/realm/g/group/data/node"));
    assert_eq!(scope.to_pattern(), "/realm/g/group/data/*/bucket/**");
    let local = DelegationScope::descendants("/realm/g/group/data/node/bucket".to_string());
    assert!(scope.contains(&local));
    assert!(!local.contains(&scope));
    // `*` names only the node of a group data path.
    for pattern in ["/realm/g/*/data/node/bucket", "/realm/g/group/data/node/*"] {
        assert_eq!(DelegationScope::parse_supported(pattern, "node"), None);
    }
}

#[test]
fn exact_scope_preserved() {
    let scope = DelegationScope::exact("/realm/g/group/data/node/object".to_string());
    assert_eq!(
        scope.intersect_group_root("/realm/g/group/data/node"),
        Some(DelegationScope::exact(
            "/realm/g/group/data/node/object".to_string()
        ))
    );
}

#[test]
fn descendant_scope_narrowed() {
    let scope = DelegationScope::descendants("/realm/g/group/data".to_string());
    assert_eq!(
        scope.intersect_group_root("/realm/g/group/data/node"),
        Some(DelegationScope::descendants(
            "/realm/g/group/data/node".to_string()
        ))
    );
}

#[test]
fn relative_paths_normalized() {
    let group_root = "/realm/g/group/data/node";

    assert_eq!(
        normalize_requested_restrictions(
            Some(vec![CreatePathRestriction {
                pattern: "nested/path".to_string(),
                permission: "WRITE".to_string(),
            }]),
            group_root,
            "node",
        )
        .unwrap(),
        Some(vec![NormalizedRestriction {
            scope: DelegationScope::exact("/realm/g/group/data/node/nested/path".to_string()),
            permission: Permission::WRITE,
        }])
    );
}

#[test]
fn empty_path_normalized() {
    let group_root = "/realm/g/group/data/node";

    assert_eq!(
        normalize_requested_restrictions(
            Some(vec![CreatePathRestriction {
                pattern: String::new(),
                permission: "READ".to_string(),
            }]),
            group_root,
            "node",
        )
        .unwrap(),
        Some(vec![NormalizedRestriction {
            scope: DelegationScope::exact(group_root.to_string()),
            permission: Permission::READ,
        }])
    );
}

#[test]
fn external_path_rejected() {
    let err = normalize_requested_restrictions(
        Some(vec![CreatePathRestriction {
            pattern: "/realm/g/other/data/node/object".to_string(),
            permission: "WRITE".to_string(),
        }]),
        "/realm/g/group/data/node",
        "node",
    )
    .unwrap_err();

    assert!(matches!(err, ServerError::Forbidden));
}

#[test]
fn wildcards_are_rejected() {
    let err = normalize_requested_restrictions(
        Some(vec![CreatePathRestriction {
            pattern: "nested/*/path".to_string(),
            permission: "WRITE".to_string(),
        }]),
        "/realm/g/group/data/node",
        "node",
    )
    .unwrap_err();

    assert!(matches!(err, ServerError::BadRequestReason(_)));
}

#[test]
fn unrelated_groups_filtered() {
    let auth = test_auth_context(Some(vec![PathRestriction {
        pattern: "/realm/g/other/data/node/**".to_string(),
        permission: Permission::WRITE,
    }]));

    assert_eq!(
        normalize_auth_restrictions(&auth, "/realm/g/group/data/node", "node").unwrap(),
        Some(Vec::new())
    );
}

#[tokio::test]
async fn list_rejects_scope() {
    let (_storage_dir, state, auth) = test_state().await;
    for restrictions in [
        Some(vec![PathRestriction {
            pattern: "/restricted/**".to_string(),
            permission: Permission::READ,
        }]),
        Some(Vec::new()),
    ] {
        let mut restricted = auth.clone();
        restricted.path_restrictions = restrictions;
        // `list_s3_credentials` takes `UnrestrictedAuth`, so the refusal is the extractor's.
        let error = crate::auth::extract::<UnrestrictedAuth>(&state, Some(restricted)).await;
        assert_eq!(error.err(), Some(StatusCode::FORBIDDEN));
    }

    let (status, Json(response)) = list_s3_credentials(
        State(state),
        UnrestrictedAuth(auth),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert!(response.credentials.is_empty());
}

#[test]
fn broad_scope_narrowed() {
    let auth = test_auth_context(Some(vec![PathRestriction {
        pattern: "/realm/g/group/data/**".to_string(),
        permission: Permission::WRITE,
    }]));

    assert_eq!(
        normalize_auth_restrictions(&auth, "/realm/g/group/data/node", "node").unwrap(),
        Some(vec![NormalizedRestriction {
            scope: DelegationScope::descendants("/realm/g/group/data/node".to_string()),
            permission: Permission::WRITE,
        }])
    );
}

#[test]
fn remote_denies_kept() {
    let auth = test_auth_context(Some(vec![
        PathRestriction {
            pattern: "/realm/g/group/data/*/**".to_string(),
            permission: Permission::WRITE,
        },
        PathRestriction {
            pattern: "/realm/g/group/data/other/secret/**".to_string(),
            permission: Permission::DENY,
        },
        PathRestriction {
            pattern: "/realm/g/group/data/**".to_string(),
            permission: Permission::DENY,
        },
    ]));

    let normalized =
        normalize_auth_restrictions(&auth, "/realm/g/group/data/node", "node").unwrap();
    let patterns = serialize_restrictions(&normalized.unwrap())
        .into_iter()
        .map(|restriction| restriction.pattern)
        .collect::<Vec<_>>();
    assert_eq!(
        patterns,
        [
            "/realm/g/group/data/*/**",
            "/realm/g/group/data/other/secret/**",
            "/realm/g/group/data/**",
        ]
    );
}

#[test]
fn auth_wildcards_rejected() {
    let auth = test_auth_context(Some(vec![PathRestriction {
        pattern: "/realm/g/group/**/node".to_string(),
        permission: Permission::WRITE,
    }]));

    let err = normalize_auth_restrictions(&auth, "/realm/g/group/data/node", "node").unwrap_err();
    assert!(matches!(err, ServerError::Forbidden));
}

#[test]
fn auth_restrictions_inherited() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::WRITE,
    }];

    assert_eq!(
        merge_effective_restrictions(Some(&auth), None),
        Some(auth.clone())
    );
}

#[test]
fn request_restrictions_used() {
    let requested = vec![NormalizedRestriction {
        scope: DelegationScope::exact("/group/object".to_string()),
        permission: Permission::READ,
    }];

    assert_eq!(
        merge_effective_restrictions(None, Some(&requested)),
        Some(requested.clone())
    );
}

#[test]
fn requested_allow_used() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::exact("/group/object".to_string()),
        permission: Permission::WRITE,
    }];
    let requested = auth.clone();

    assert_eq!(
        merge_effective_restrictions(Some(&auth), Some(&requested)),
        Some(requested)
    );
}

#[test]
fn requested_read_preserved() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::WRITE,
    }];
    let requested = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::READ,
    }];

    assert_eq!(
        merge_effective_restrictions(Some(&auth), Some(&requested)),
        Some(requested)
    );
}

#[test]
fn requested_write_preserved() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::READ,
    }];
    let requested = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::WRITE,
    }];

    assert_eq!(
        merge_effective_restrictions(Some(&auth), Some(&requested)),
        Some(requested)
    );
}

#[test]
fn auth_denies_preserved() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/blocked".to_string()),
        permission: Permission::DENY,
    }];
    let requested = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::WRITE,
    }];

    assert_eq!(
        merge_effective_restrictions(Some(&auth), Some(&requested)),
        Some(vec![requested[0].clone(), auth[0].clone(),])
    );
}

#[test]
fn requested_denies_preserved() {
    let auth = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/allowed".to_string()),
        permission: Permission::WRITE,
    }];
    let requested = vec![NormalizedRestriction {
        scope: DelegationScope::descendants("/group/blocked".to_string()),
        permission: Permission::DENY,
    }];

    assert_eq!(
        merge_effective_restrictions(Some(&auth), Some(&requested)),
        Some(vec![auth[0].clone(), requested[0].clone(),])
    );
}

#[tokio::test]
async fn deny_only_rejected() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let data = format!("/{realm_id}/g/{group_id}/data/**");
    let (_dir, state, auth, group_id) = scoped_state(vec![(data, Permission::WRITE)]).await;
    for scopes in [
        vec![],
        vec![CreatePathRestriction {
            pattern: "secret/**".to_string(),
            permission: "DENY".to_string(),
        }],
    ] {
        let error = create_credential(&state, &auth, group_id, Some(scopes))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                ServerError::BadRequestReason(reason)
                    if reason == "path restrictions need at least one read or write scope"
            ),
            "unexpected error: {error:?}"
        );
    }
    assert!(access_rows(&state).await.is_empty());
}
