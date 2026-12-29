//! Tests group creation, renaming, member and role access, and the data path browse route.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    AddMemberRequest, CreateGroupRequest, DataPathKind, DataPathsQuery, GroupInfoResponse,
    UpdateGroupRequest, add_group_member, create_group, delete_group, get_group_usage,
    list_data_paths, list_group_members, member_page, run_get_group, run_group_members,
    run_group_usage, update_group,
};
use crate::auth::UnrestrictedAuth;
use crate::auth::ValidatedBearer;
use crate::auth::extract;
use crate::error::{JsonBody, ServerError, ServerResult};
use crate::routes::inventory::InventoryQuery;
use crate::server::state::ServerState;
use crate::tests::routes::{seed_realm_auth, test_state, test_storage};
use crate::tests::users::foreign_auth;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keys::generate_signing_key;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    GROUP_KEYSPACE, S3_BUCKET_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::structs::identity::auth::{
    Actor, AuthContext, NodeCapabilities, PathRestriction, Permission, Role,
};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BucketInfo,
    CurrentVersionPointer, VersionKey, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::list_groups::ListGroupOperation;
use aruna_runner::driver::DriverContext;
use aruna_runner::driver::drive;
use aruna_runner::testing::test_context;
use aruna_storage::storage;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use byteview::ByteView;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

async fn store_bytes(state: &ServerState, keyspace: &'static str, key: Vec<u8>, value: Vec<u8>) {
    match state
        .get_ctx()
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: keyspace,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write result: {other:?}"),
    }
}

async fn seed_group(state: &ServerState, owner: UserId) -> Ulid {
    let realm_id = state.get_realm_id();
    let group_id = Ulid::generate();
    let auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let group = Group {
        display_name: "Test".to_string(),
        group_id,
        realm_id,
        roles: auth_doc.roles.keys().copied().collect(),
        owner,
    };
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    store_bytes(
        state,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).unwrap(),
    )
    .await;
    store_bytes(
        state,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;
    group_id
}

async fn store_user(state: &ServerState, user_id: UserId, name: &str) {
    let user = User {
        user_id,
        name: name.to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id,
        realm_id: user_id.realm_id,
    };
    store_bytes(
        state,
        USER_KEYSPACE,
        user_id.to_bytes(),
        user.to_bytes(&actor).unwrap(),
    )
    .await;
}

fn member_auth(user_id: UserId) -> AuthContext {
    AuthContext::new(user_id, user_id.realm_id)
}

async fn setup_state() -> (Arc<ServerState>, TempDir) {
    let (tempdir, storage_handle) = test_storage();
    let driver_ctx = Arc::new(test_context(storage_handle));
    let realm_signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
    let state = Arc::new(
        test_state(
            driver_ctx,
            realm_id,
            iroh::SecretKey::generate().public(),
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await,
    );

    // The data permission check reads the realm auth doc; seed an empty one
    // so authority comes solely from group roles.
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    seed_realm_auth(&state.get_ctx(), realm_id, &actor).await;
    // Policy loading fails closed without the realm config document, and a
    // node the configuration does not name has no resolvable kind.
    let mut config = aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
        realm_id,
        Vec::new(),
    );
    config.ensure_node(state.get_node_id(), RealmNodeKind::Management);
    store_bytes(
        &state,
        aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    )
    .await;

    (state, tempdir)
}

/// A realm whose initial admin is claimed, so the realm admin path grants.
async fn setup_admin_state() -> (Arc<ServerState>, UserId, TempDir) {
    let tempdir = tempdir().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(aruna_scheduler::TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let realm_signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
    let node_id = iroh::SecretKey::generate().public();
    let admin = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id: admin,
        realm_id,
    };
    drive(
        aruna_ops_identity::realm::create_realm::CreateRealmOperation::new(
            aruna_ops_identity::realm::create_realm::CreateRealmConfig {
                actor: actor.clone(),
                realm_description: "groups".to_string(),
                oidc_providers: Vec::new(),
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            },
        ),
        &driver_ctx,
    )
    .await
    .unwrap();
    drive(
        aruna_ops_identity::realm::claim_admin::ClaimInitialOperation::new(
            aruna_ops_identity::realm::claim_admin::ClaimInitialInput { actor },
        ),
        &driver_ctx,
    )
    .await
    .unwrap();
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

    (state, admin, tempdir)
}

async fn update_config(
    state: &ServerState,
    mutate: impl FnOnce(&mut aruna_core::structs::identity::realm::RealmConfigDocument),
) {
    let realm_id = state.get_realm_id();
    let mut config = drive(
        aruna_ops_identity::document_repository::GetConfigOperation::new(realm_id),
        &state.get_ctx(),
    )
    .await
    .unwrap();
    mutate(&mut config);
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    store_bytes(
        state,
        aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    )
    .await;
}

async fn new_group(state: &Arc<ServerState>, user_id: UserId, name: &str) -> ServerResult<()> {
    create_group(
        State(state.clone()),
        UnrestrictedAuth(member_auth(user_id)),
        Extension(Some(ValidatedBearer::new_for_test("token"))),
        JsonBody(CreateGroupRequest {
            name: name.to_string(),
        }),
    )
    .await
    .map(|(status, _)| assert_eq!(status, StatusCode::CREATED))
}

#[tokio::test]
async fn device_refuses_add() {
    // A local apply would enqueue an admin record every realm holder rejects,
    // so the device must refuse instead of answering success and diverging.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let node_id = state.get_node_id().to_string();
    update_config(&state, |config| {
        for node in &mut config.nodes {
            if node.node_id == node_id {
                node.kind = RealmNodeKind::User { owner: admin };
            }
        }
    })
    .await;

    let error = add_group_member(
        State(state.clone()),
        UnrestrictedAuth(member_auth(admin)),
        Path(Ulid::generate().to_string()),
        JsonBody(AddMemberRequest {
            user_id: admin.to_string(),
            role_ids: None,
        }),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, ServerError::Conflict(reason) if reason.contains("through the realm")));
}

async fn rename(
    state: &Arc<ServerState>,
    auth: AuthContext,
    group_id: Ulid,
    name: &str,
) -> ServerResult<GroupInfoResponse> {
    update_group(
        State(state.clone()),
        UnrestrictedAuth(auth),
        Path(group_id.to_string()),
        JsonBody(UpdateGroupRequest {
            display_name: name.to_string(),
        }),
    )
    .await
    .map(|(status, Json(body))| {
        assert_eq!(status, StatusCode::OK);
        body
    })
}

#[tokio::test]
async fn renames_group() {
    let (state, admin, _tempdir) = setup_admin_state().await;
    let group_id = seed_group(&state, admin).await;

    let renamed = rename(&state, member_auth(admin), group_id, "  Platform  ")
        .await
        .unwrap();
    assert_eq!(renamed.display_name, "Platform");
    assert_eq!(renamed.group_id, group_id.to_string());

    let stored = run_get_group(&state, Some(member_auth(admin)), &group_id.to_string())
        .await
        .unwrap();
    assert_eq!(stored.display_name, "Platform");
    assert_eq!(stored.roles.len(), renamed.roles.len());
}

#[tokio::test]
async fn renames_foreign_group() {
    // A realm admin renames a group they are not a member of.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;

    let renamed = rename(&state, member_auth(admin), group_id, "Platform")
        .await
        .unwrap();
    assert_eq!(renamed.display_name, "Platform");
}

#[tokio::test]
async fn rename_refuses_stranger() {
    let (state, admin, _tempdir) = setup_admin_state().await;
    let group_id = seed_group(&state, admin).await;
    let stranger = UserId::local(Ulid::generate(), state.get_realm_id());

    let error = rename(&state, member_auth(stranger), group_id, "Platform")
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Forbidden));
    assert_eq!(
        extract::<UnrestrictedAuth>(&state, None).await.err(),
        Some(StatusCode::UNAUTHORIZED)
    );
    assert_eq!(
        extract::<UnrestrictedAuth>(&state, Some(foreign_auth()))
            .await
            .err(),
        Some(StatusCode::FORBIDDEN)
    );
}

#[tokio::test]
async fn rename_rejects_name() {
    let (state, admin, _tempdir) = setup_admin_state().await;
    let group_id = seed_group(&state, admin).await;

    for name in ["   ".to_string(), "n".repeat(257)] {
        assert!(matches!(
            rename(&state, member_auth(admin), group_id, &name)
                .await
                .unwrap_err(),
            ServerError::BadRequest
        ));
    }
}

#[tokio::test]
async fn device_refuses_rename() {
    let (state, admin, _tempdir) = setup_admin_state().await;
    let group_id = seed_group(&state, admin).await;
    let node_id = state.get_node_id().to_string();
    update_config(&state, |config| {
        for node in &mut config.nodes {
            if node.node_id == node_id {
                node.kind = RealmNodeKind::User { owner: admin };
            }
        }
    })
    .await;

    let error = rename(&state, member_auth(admin), group_id, "Platform")
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Conflict(reason) if reason.contains("through the realm")));
}

#[tokio::test]
async fn create_caps_name() {
    let (state, admin, _tempdir) = setup_admin_state().await;
    let error = new_group(&state, admin, &"n".repeat(257))
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::BadRequestReason(_)));
}

#[tokio::test]
async fn device_rejects_name() {
    // A user node validates the name itself, so an invalid one answers 400
    // instead of failing at the ingress it would otherwise forward to.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let node_id = state.get_node_id().to_string();
    update_config(&state, |config| {
        for node in &mut config.nodes {
            if node.node_id == node_id {
                node.kind = RealmNodeKind::User { owner: admin };
            }
        }
    })
    .await;

    for name in ["   ".to_string(), "n".repeat(257)] {
        let error = new_group(&state, admin, &name).await.unwrap_err();
        assert!(matches!(error, ServerError::BadRequestReason(_)));
    }
}

#[tokio::test]
async fn device_forwards_create() {
    // A user-kind node never creates locally: without a reachable ingress
    // the create fails as unavailable and no group is stored.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let node_id = state.get_node_id().to_string();
    update_config(&state, |config| {
        for node in &mut config.nodes {
            if node.node_id == node_id {
                node.kind = RealmNodeKind::User { owner: admin };
            }
        }
    })
    .await;

    let error = new_group(&state, admin, "device").await.unwrap_err();
    assert!(matches!(error, ServerError::ServiceUnavailable));
    let groups = drive(ListGroupOperation::new(), &state.get_ctx())
        .await
        .unwrap();
    assert!(groups.is_empty());
}

#[tokio::test]
async fn create_needs_token() {
    // Forwarding carries the caller's own token; without one the device
    // must refuse rather than act under its node identity.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let node_id = state.get_node_id().to_string();
    update_config(&state, |config| {
        for node in &mut config.nodes {
            if node.node_id == node_id {
                node.kind = RealmNodeKind::User { owner: admin };
            }
        }
    })
    .await;

    let error = create_group(
        State(state.clone()),
        UnrestrictedAuth(member_auth(admin)),
        Extension(None),
        JsonBody(CreateGroupRequest {
            name: "device".to_string(),
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ServerError::Unauthorized));
}

#[tokio::test]
async fn policy_drops_exemption() {
    // A realm deny policy on the admin path must grade the caller as an
    // ordinary user, without breaking capped self-service creation.
    let (state, admin, _tempdir) = setup_admin_state().await;
    let realm_id = state.get_realm_id();
    update_config(&state, |config| {
        config.quota.groups_per_user = Some(1);
    })
    .await;

    new_group(&state, admin, "first").await.unwrap();
    new_group(&state, admin, "second").await.unwrap();

    let denied = format!("/{realm_id}/admin/groups");
    update_config(&state, |config| {
        config
            .request_policies
            .push(aruna_core::request_policy::RequestPolicy {
                policy_id: Ulid::generate(),
                name: "deny-group-admin".to_string(),
                kind: aruna_core::request_policy::PolicyKind::Deny,
                when: None,
                expression: format!("path == '{denied}'"),
                enabled: true,
            });
    })
    .await;

    let error = new_group(&state, admin, "third").await.unwrap_err();
    assert!(matches!(error, ServerError::Conflict(_)));

    let member = UserId::local(Ulid::generate(), realm_id);
    new_group(&state, member, "mine").await.unwrap();
}

#[tokio::test]
async fn zero_group_cap() {
    use aruna_core::structs::identity::realm::UserCapOverride;

    let (state, admin, _tempdir) = setup_admin_state().await;
    let realm_id = state.get_realm_id();
    let member = UserId::local(Ulid::generate(), realm_id);
    let granted = UserId::local(Ulid::generate(), realm_id);

    // Global cap of 0 blocks ordinary users while leaving realm admins exempt.
    update_config(&state, |config| {
        config.quota.groups_per_user = Some(0);
    })
    .await;
    let refused = new_group(&state, member, "blocked").await.unwrap_err();
    assert!(matches!(refused, ServerError::Conflict(_)), "{refused:?}");
    new_group(&state, admin, "admin-group").await.unwrap();

    // Per-user override Some(1) takes precedence over a global cap of 0.
    update_config(&state, |config| {
        config.quota.group_cap_overrides = vec![UserCapOverride {
            user_id: granted,
            max_groups: Some(1),
        }];
    })
    .await;
    new_group(&state, granted, "allowed-one").await.unwrap();
    let second = new_group(&state, granted, "blocked-two").await.unwrap_err();
    assert!(matches!(second, ServerError::Conflict(_)), "{second:?}");

    // Per-user override Some(0) blocks that user even when the global cap allows groups.
    update_config(&state, |config| {
        config.quota.groups_per_user = Some(5);
        config.quota.group_cap_overrides = vec![UserCapOverride {
            user_id: member,
            max_groups: Some(0),
        }];
    })
    .await;
    let overridden = new_group(&state, member, "still-blocked")
        .await
        .unwrap_err();
    assert!(
        matches!(overridden, ServerError::Conflict(_)),
        "{overridden:?}"
    );
}

/// Anonymous callers get 401, foreign-realm tokens 403: neither may
/// enumerate the local group or usage directory.
#[tokio::test]
async fn directory_requires_realm() {
    let (state, _tempdir) = setup_state().await;
    let group_id = Ulid::generate().to_string();

    // `list_groups` takes `UnrestrictedAuth`, so its refusals are the extractor's.
    assert_eq!(
        extract::<UnrestrictedAuth>(&state, None).await.err(),
        Some(StatusCode::UNAUTHORIZED)
    );
    assert_eq!(
        extract::<UnrestrictedAuth>(&state, Some(foreign_auth()))
            .await
            .err(),
        Some(StatusCode::FORBIDDEN)
    );

    for auth in [None, Some(foreign_auth())] {
        let expected = if auth.is_none() {
            ServerError::Unauthorized
        } else {
            ServerError::Forbidden
        };
        for result in [
            run_get_group(&state, auth.clone(), &group_id)
                .await
                .map(|_| ()),
            run_group_usage(&state, auth.clone(), &group_id)
                .await
                .map(|_| ()),
            member_page(&state, auth.clone(), &group_id, &Default::default())
                .await
                .map(|_| ()),
        ] {
            assert_eq!(
                result.unwrap_err().to_string(),
                expected.to_string(),
                "group route leaked to {auth:?}"
            );
        }
    }
}

/// A token of another realm is refused on every member and role edit before the request is read,
/// so even a malformed id answers 403.
#[tokio::test]
async fn edits_require_realm() {
    use crate::tests::routes::send_json;
    let (state, _tempdir) = setup_state().await;
    let member = r#"{"user_id":"x"}"#;
    let role = r#"{"name":"readers","permissions":{}}"#;
    let requests = [
        ("POST", "/access/groups/x/members", member),
        ("DELETE", "/access/groups/x/members/x", ""),
        ("POST", "/access/groups/x/leave", ""),
        ("POST", "/access/groups/x/roles", role),
        ("DELETE", "/access/groups/x/roles/x", ""),
    ];
    for request in requests {
        let status = send_json(
            super::router(),
            state.clone(),
            Some(foreign_auth()),
            request,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{} {}", request.0, request.1);
    }
}

/// Membership is checked before any group metadata aggregate is read.
#[tokio::test]
async fn nonmember_usage_denied() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    let outsider = member_auth(UserId::local(Ulid::generate(), state.get_realm_id()));

    assert!(matches!(
        get_group_usage(
            State(state),
            UnrestrictedAuth(outsider),
            Path(group_id.to_string()),
        )
        .await,
        Err(ServerError::Forbidden)
    ));
}

#[tokio::test]
async fn nonmember_members_denied() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await.to_string();
    let outsider = member_auth(UserId::local(Ulid::generate(), state.get_realm_id()));

    let members = run_group_members(&state, Some(outsider), &group_id).await;
    assert!(
        matches!(members, Err(ServerError::Forbidden)),
        "member list leaked to a non-member: {members:?}"
    );
}

// Files that everybody may read make nobody a member who sees the list of members.
#[tokio::test]
async fn public_reader_refused() {
    let (state, _tempdir) = setup_state().await;
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let owner = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let bucket = bucket_permission_path(realm_id, group_id, node_id, "open-bucket");
    let open = [format!("{bucket}/**")];
    crate::tests::routes::open_paths(&state.get_ctx(), &actor, group_id, &open).await;
    let reader = member_auth(UserId::local(Ulid::generate(), realm_id));
    let members = run_group_members(&state, Some(reader.clone()), &group_id.to_string()).await;
    assert!(matches!(members, Err(ServerError::Forbidden)));
    let usage = run_group_usage(&state, Some(reader), &group_id.to_string()).await;
    assert!(matches!(usage, Err(ServerError::Forbidden)));
}

/// Membership ignores a token's path confinement, so even a member's delegated
/// token must not read group-wide usage or the member list.
#[tokio::test]
async fn restricted_member_denied() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await.to_string();
    let mut restricted = member_auth(owner);
    restricted.path_restrictions = Some(vec![PathRestriction {
        pattern: "/**".to_string(),
        permission: Permission::READ,
    }]);

    let usage = run_group_usage(&state, Some(restricted.clone()), &group_id).await;
    assert!(
        matches!(usage, Err(ServerError::Forbidden)),
        "usage leaked to a restricted token: {usage:?}"
    );
    let members = run_group_members(&state, Some(restricted), &group_id).await;
    assert!(
        matches!(members, Err(ServerError::Forbidden)),
        "member list leaked to a restricted token: {members:?}"
    );

    let usage = run_group_usage(&state, Some(member_auth(owner)), &group_id).await;
    assert!(usage.is_ok(), "member usage refused: {usage:?}");
    let members = run_group_members(&state, Some(member_auth(owner)), &group_id)
        .await
        .unwrap();
    assert!(
        members
            .members
            .iter()
            .any(|member| member.user_id == owner.to_string()),
        "unrestricted member missing from the list"
    );
}

#[tokio::test]
async fn joins_member_names() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    store_user(&state, owner, "Owner").await;

    let (status, Json(body)) = list_group_members(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Path(group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();

    assert_eq!(status, axum::http::StatusCode::OK);
    let member = body
        .members
        .iter()
        .find(|member| member.user_id == owner.to_string())
        .unwrap();
    assert_eq!(member.name.as_deref(), Some("Owner"));
    let lookup = |q: &str| {
        list_group_members(
            State(state.clone()),
            UnrestrictedAuth(member_auth(owner)),
            Path(group_id.to_string()),
            Query(InventoryQuery {
                q: Some(q.to_owned()),
                limit: Some(1),
                cursor: None,
            }),
        )
    };
    let (_, Json(found)) = lookup("OwNeR").await.unwrap();
    assert_eq!(found.members[0].user_id, owner.to_string());
    assert!(lookup("absent").await.unwrap().1.members.is_empty());
    assert!(member.admin, "the group creator holds the admin role");
}

#[tokio::test]
async fn unresolved_member_none() {
    // A member without a stored user record still lists, with name None.
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;

    let (status, Json(body)) = list_group_members(
        State(state),
        UnrestrictedAuth(member_auth(owner)),
        Path(group_id.to_string()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();

    assert_eq!(status, axum::http::StatusCode::OK);
    let member = body
        .members
        .iter()
        .find(|member| member.user_id == owner.to_string())
        .unwrap();
    assert_eq!(member.name, None);
}

/// A realm admin who is no member reads the numbers, and nothing of the data or metadata.
#[tokio::test]
async fn realm_admin_statistics() {
    use crate::routes::access::group_stats::{get_group_statistics, list_group_statistics};
    let (state, _tempdir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let admin = UserId::local(Ulid::generate(), realm_id);
    let outsider = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    store_user(&state, owner, "Owner").await;
    let mut realm_doc =
        aruna_core::structs::identity::realm::RealmAuthorizationDocument::default_realm_doc(
            realm_id,
        );
    for role in realm_doc.roles.values_mut() {
        role.assigned_users.insert(admin);
    }
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: admin,
        realm_id,
    };
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        realm_doc.to_bytes(&actor).unwrap(),
    )
    .await;

    let stats = |user: UserId| {
        get_group_statistics(
            State(state.clone()),
            UnrestrictedAuth(member_auth(user)),
            Path(group_id.to_string()),
        )
    };
    let (_, Json(single)) = stats(admin).await.unwrap();
    assert_eq!((single.members, single.admins), (1, 1));
    let overview = |user: UserId, offset: u32| {
        list_group_statistics(
            State(state.clone()),
            UnrestrictedAuth(member_auth(user)),
            Query(super::PaginationParams {
                limit: Some(1),
                offset: Some(offset),
            }),
        )
    };
    // One group per page: the two pages hold both groups, and the third is empty.
    let second = seed_group(&state, owner).await;
    let mut listed = Vec::new();
    for offset in 0..3 {
        let (_, Json(page)) = overview(admin, offset).await.unwrap();
        assert_eq!(page.groups.len(), usize::from(offset < 2));
        listed.extend(page.groups.into_iter().map(|group| group.group_id));
    }
    listed.sort();
    let mut expected = vec![group_id.to_string(), second.to_string()];
    expected.sort();
    assert_eq!(listed, expected);
    // The group's own admin reads its statistics but not the realm overview.
    assert!(stats(owner).await.is_ok());
    assert!(matches!(
        overview(owner, 0).await,
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(stats(outsider).await, Err(ServerError::Forbidden)));

    let node = state.get_node_id();
    for path in [
        format!("/{realm_id}/g/{group_id}/data/{node}/bucket"),
        format!("/{realm_id}/g/{group_id}/data/{node}/bucket/object.txt"),
        format!("/{realm_id}/g/{group_id}/meta/{}", Ulid::generate()),
    ] {
        let granted = crate::auth::permission_granted(
            &state,
            &member_auth(admin),
            path.clone(),
            Permission::READ,
        )
        .await
        .unwrap();
        assert!(!granted, "realm admin may read {path}");
    }
    let usage = run_group_usage(&state, Some(member_auth(admin)), &group_id.to_string()).await;
    assert!(matches!(usage, Err(ServerError::Forbidden)));
}

// An approved automation or applet runs as a service account with a role of its own, here one
// that may write everywhere: neither the members nor the admins of the statistics count it.
#[tokio::test]
async fn statistics_count_people() {
    use crate::routes::access::group_stats::get_group_statistics;
    use aruna_core::user::validation::SERVICE_GROUP_ATTRIBUTE;

    let (state, _tempdir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let account = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    store_user(&state, owner, "Owner").await;
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    let mut auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let role = Role {
        role_id: account.user_ulid,
        name: "automation counts".to_string(),
        permissions: HashMap::from([(format!("/{realm_id}/g/{group_id}/**"), Permission::WRITE)]),
        assigned_users: HashSet::from([account]),
    };
    auth_doc.roles.insert(role.role_id, role);
    assert!(auth_doc.is_admin(realm_id, account));
    let key = group_id.to_bytes().to_vec();
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        key,
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;
    let service = User {
        user_id: account,
        name: "automation counts".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: HashMap::from([(SERVICE_GROUP_ATTRIBUTE.to_string(), group_id.to_string())]),
    };
    let service = service.to_bytes(&actor).unwrap();
    store_bytes(&state, USER_KEYSPACE, account.to_bytes(), service).await;

    let (_, Json(stats)) = get_group_statistics(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Path(group_id.to_string()),
    )
    .await
    .unwrap();
    assert_eq!((stats.members, stats.admins), (1, 1));
}

#[tokio::test]
async fn unresolved_account_uncounted() {
    // A local account without a user document yet never counts as a person or admin,
    // while a foreign-realm member without a local document still counts.
    use crate::routes::access::group_stats::get_group_statistics;

    let (state, _tempdir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let pending = UserId::local(Ulid::generate(), realm_id);
    let foreign = UserId::new(Ulid::generate(), RealmId::from_bytes([8u8; 32]));
    let group_id = seed_group(&state, owner).await;
    store_user(&state, owner, "Owner").await;
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    let mut auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let role = Role {
        role_id: pending.user_ulid,
        name: "pending bot".to_string(),
        permissions: HashMap::from([(format!("/{realm_id}/g/{group_id}/**"), Permission::WRITE)]),
        assigned_users: HashSet::from([pending]),
    };
    auth_doc.roles.insert(role.role_id, role);
    let viewer = auth_doc
        .roles
        .values_mut()
        .find(|role| role.name == "viewer")
        .unwrap();
    viewer.assigned_users.insert(foreign);
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;

    let (_, Json(stats)) = get_group_statistics(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Path(group_id.to_string()),
    )
    .await
    .unwrap();
    assert_eq!((stats.members, stats.admins), (2, 1));
}

#[tokio::test]
async fn statistics_charge_replicas() {
    use crate::routes::access::group_stats::get_group_statistics;
    use aruna_core::keyspaces::NODE_STATS_KEYSPACE;
    use aruna_core::structs::storage::usage::{
        NodeUsageSnapshot, UsageCounters, usage_snapshot_key,
    };

    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group = seed_group(&state, owner).await;
    let remote = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let snapshot = NodeUsageSnapshot {
        node_id: remote,
        counters: UsageCounters {
            logical_bytes: 100,
            referenced_bytes: 25,
            ..Default::default()
        },
        replicas: UsageCounters {
            logical_bytes: 40,
            ..Default::default()
        },
        revisions: Default::default(),
    };
    store_bytes(
        &state,
        NODE_STATS_KEYSPACE,
        usage_snapshot_key(group, remote),
        snapshot.to_bytes().unwrap(),
    )
    .await;
    for (count, charged) in [(false, 60), (true, 100)] {
        update_config(&state, |config| {
            config.ensure_node(remote, RealmNodeKind::Management);
            config.replica_quota.groups.insert(group, count);
        })
        .await;
        let (_, Json(stats)) = get_group_statistics(
            State(state.clone()),
            UnrestrictedAuth(member_auth(owner)),
            Path(group.to_string()),
        )
        .await
        .unwrap();
        assert_eq!(stats.logical_bytes, 60);
        assert_eq!(stats.quota.unwrap().used_bytes, charged);
    }
}

/// Request policies that deny the admin paths also close the token and statistics routes.
#[tokio::test]
async fn policy_denies_admins() {
    use crate::routes::access::admin_tokens::{list_group_tokens, revoke_user_tokens};
    use crate::routes::access::group_stats::{get_group_statistics, list_group_statistics};
    let (state, admin, _tempdir) = setup_admin_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    let stats = |user: UserId| {
        get_group_statistics(
            State(state.clone()),
            UnrestrictedAuth(member_auth(user)),
            Path(group_id.to_string()),
        )
    };
    let tokens = |user: UserId| {
        list_group_tokens(
            State(state.clone()),
            UnrestrictedAuth(member_auth(user)),
            Path(group_id.to_string()),
            Query(Default::default()),
        )
    };
    let overview = || {
        list_group_statistics(
            State(state.clone()),
            UnrestrictedAuth(member_auth(admin)),
            Query(Default::default()),
        )
    };
    let revoke_all = || {
        revoke_user_tokens(
            State(state.clone()),
            UnrestrictedAuth(member_auth(admin)),
            Path(owner.to_string()),
            Default::default(),
        )
    };
    assert!(stats(owner).await.is_ok() && tokens(owner).await.is_ok());
    assert!(stats(admin).await.is_ok() && tokens(admin).await.is_ok());
    assert!(overview().await.is_ok() && revoke_all().await.is_ok());

    let deny = |paths: Vec<String>| {
        update_config(&state, move |config| {
            for path in &paths {
                config
                    .request_policies
                    .push(aruna_core::request_policy::RequestPolicy {
                        policy_id: Ulid::generate(),
                        name: format!("deny {path}"),
                        kind: aruna_core::request_policy::PolicyKind::Deny,
                        when: None,
                        expression: format!("path == '{path}'"),
                        enabled: true,
                    });
            }
        })
    };
    // A deny on the group path alone also binds the realm groups admin.
    deny(vec![format!("/{realm_id}/g/{group_id}/admin")]).await;
    for user in [owner, admin] {
        assert!(matches!(stats(user).await, Err(ServerError::Forbidden)));
        assert!(matches!(tokens(user).await, Err(ServerError::Forbidden)));
    }
    assert!(overview().await.is_ok());

    deny(vec![
        format!("/{realm_id}/admin/groups"),
        format!("/{realm_id}/admin/u/{owner}"),
    ])
    .await;
    assert!(matches!(overview().await, Err(ServerError::Forbidden)));
    assert!(matches!(revoke_all().await, Err(ServerError::Forbidden)));
}

async fn seed_bucket(state: &ServerState, bucket: &str, group_id: Ulid) {
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::now(),
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    store_bytes(
        state,
        S3_BUCKET_KEYSPACE,
        bucket.as_bytes().to_vec(),
        info.to_bytes().unwrap(),
    )
    .await;
}

async fn seed_object(state: &ServerState, bucket: &str, key: &str, owner: UserId, tag: u8) {
    let version_id = Ulid::generate();
    let created_at = UNIX_EPOCH + Duration::from_secs(5);
    let hash = [tag; 32];
    store_bytes(
        state,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
        CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
    )
    .await;
    store_bytes(
        state,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
        BlobVersion::materialized(
            hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            created_at,
            owner,
            None,
        )
        .to_bytes()
        .unwrap(),
    )
    .await;
    store_bytes(
        state,
        BLOB_LOCATIONS_KEYSPACE,
        BlobLocationKey::new(hash, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/tmp".to_string(),
            storage_bucket: "objects".to_string(),
            backend_path: format!("path/{key}"),
            ulid: Ulid::generate(),
            format: StoredFormat::default(),
            created_by: owner,
            created_at,
            staging: false,
            partial: false,
            blob_size: 42,
            hashes: HashMap::new(),
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
}

fn browse(prefix: Option<String>) -> DataPathsQuery {
    DataPathsQuery {
        prefix,
        delimiter: Some("/".to_string()),
        continuation_token: None,
        limit: None,
    }
}

#[tokio::test]
async fn folds_group_buckets() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "alpha", group_id).await;
    seed_bucket(&state, "beta", group_id).await;
    seed_bucket(&state, "foreign", Ulid::generate()).await;

    let (status, Json(body)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(DataPathsQuery::default()),
    )
    .await
    .unwrap();

    assert_eq!(status, StatusCode::OK);
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let mut paths: Vec<_> = body
        .entries
        .iter()
        .map(|entry| {
            assert_eq!(entry.kind, DataPathKind::Folder);
            entry.permission_path.clone()
        })
        .collect();
    paths.sort();
    assert_eq!(
        paths,
        vec![
            bucket_permission_path(realm_id, group_id, node_id, "alpha"),
            bucket_permission_path(realm_id, group_id, node_id, "beta"),
        ]
    );
}

#[tokio::test]
async fn hides_denied_buckets() {
    // A bucket a role denies the caller shows on no page, and no token names it.
    let (state, _tempdir) = setup_state().await;
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let owner = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    for bucket in ["alpha", "secret", "zeta"] {
        seed_bucket(&state, bucket, group_id).await;
    }
    let path = |bucket: &str| bucket_permission_path(realm_id, group_id, node_id, bucket);
    let mut auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    for role in auth_doc.roles.values_mut() {
        for denied in [path("secret"), path("secret/**")] {
            role.permissions.insert(denied, Permission::DENY);
        }
    }
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;

    let (mut paths, mut tokens) = (Vec::new(), Vec::new());
    loop {
        let query = DataPathsQuery {
            continuation_token: tokens.last().cloned(),
            limit: Some(2),
            ..Default::default()
        };
        let (_, Json(body)) = list_data_paths(
            State(state.clone()),
            UnrestrictedAuth(member_auth(owner)),
            Extension(None),
            Path(group_id.to_string()),
            Query(query),
        )
        .await
        .unwrap();
        paths.extend(body.entries.into_iter().map(|entry| entry.permission_path));
        match body.continuation_token {
            Some(token) => tokens.push(token),
            None => break,
        }
    }
    assert_eq!(paths, [path("alpha"), path("zeta")]);
    for token in tokens {
        let text = STANDARD.decode(&token).unwrap_or_default();
        let name = aruna_core::cursor::decode_value::<Vec<u8>>(text);
        assert_ne!(name.unwrap_or_default(), b"secret");
    }
}

#[tokio::test]
async fn bucket_folds_objects() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "data", group_id).await;
    for (index, key) in ["a.txt", "dir/1", "dir/2", "z.txt"].iter().enumerate() {
        seed_object(&state, "data", key, owner, index as u8 + 1).await;
    }
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let prefix = bucket_permission_path(realm_id, group_id, node_id, "data") + "/";

    let (status, Json(body)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(browse(Some(prefix))),
    )
    .await
    .unwrap();

    assert_eq!(status, StatusCode::OK);
    let folders: Vec<_> = body
        .entries
        .iter()
        .filter(|entry| entry.kind == DataPathKind::Folder)
        .map(|entry| entry.permission_path.clone())
        .collect();
    let mut objects: Vec<_> = body
        .entries
        .iter()
        .filter(|entry| entry.kind == DataPathKind::Object)
        .map(|entry| entry.permission_path.clone())
        .collect();
    objects.sort();

    assert_eq!(
        folders,
        vec![object_permission_path(
            realm_id, group_id, node_id, "data", "dir/"
        )]
    );
    assert_eq!(
        objects,
        vec![
            object_permission_path(realm_id, group_id, node_id, "data", "a.txt"),
            object_permission_path(realm_id, group_id, node_id, "data", "z.txt"),
        ]
    );
    assert!(body.continuation_token.is_none());
}

#[tokio::test]
async fn round_trips_bucket() {
    // A returned bucket folder path must list the bucket's children verbatim.
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "data", group_id).await;
    for (index, key) in ["a.txt", "dir/1"].iter().enumerate() {
        seed_object(&state, "data", key, owner, index as u8 + 1).await;
    }
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();

    let (_status, Json(listing)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(DataPathsQuery::default()),
    )
    .await
    .unwrap();
    let bucket_path = listing.entries[0].permission_path.clone();
    assert_eq!(
        bucket_path,
        bucket_permission_path(realm_id, group_id, node_id, "data")
    );

    let (_status, Json(body)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(browse(Some(bucket_path.clone()))),
    )
    .await
    .unwrap();

    assert!(
        body.entries
            .iter()
            .all(|entry| entry.permission_path != bucket_path)
    );
    let paths: Vec<_> = body
        .entries
        .iter()
        .map(|entry| entry.permission_path.clone())
        .collect();
    assert!(paths.contains(&object_permission_path(
        realm_id, group_id, node_id, "data", "a.txt"
    )));
    assert!(paths.contains(&object_permission_path(
        realm_id, group_id, node_id, "data", "dir/"
    )));
}

#[tokio::test]
async fn paginates_object_pages() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "data", group_id).await;
    for (index, key) in ["a", "b", "c", "d"].iter().enumerate() {
        seed_object(&state, "data", key, owner, index as u8 + 1).await;
    }
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let prefix = bucket_permission_path(realm_id, group_id, node_id, "data") + "/";

    let mut token = None;
    let mut collected = Vec::new();
    let mut pages = 0;
    loop {
        let (_status, Json(body)) = list_data_paths(
            State(state.clone()),
            UnrestrictedAuth(member_auth(owner)),
            Extension(None),
            Path(group_id.to_string()),
            Query(DataPathsQuery {
                prefix: Some(prefix.clone()),
                delimiter: Some("/".to_string()),
                continuation_token: token.take(),
                limit: Some(2),
            }),
        )
        .await
        .unwrap();
        collected.extend(body.entries.into_iter().map(|entry| entry.permission_path));
        pages += 1;
        assert!(pages <= 5);
        token = body.continuation_token;
        if token.is_none() {
            break;
        }
    }

    collected.sort();
    let expected: Vec<_> = ["a", "b", "c", "d"]
        .iter()
        .map(|key| object_permission_path(realm_id, group_id, node_id, "data", key))
        .collect();
    assert_eq!(collected, expected);
    assert!(pages >= 2);
}

#[tokio::test]
async fn path_matches_helper() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "data", group_id).await;
    seed_object(&state, "data", "reports/q1.csv", owner, 9).await;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let prefix = bucket_permission_path(realm_id, group_id, node_id, "data") + "/reports/";

    let (_status, Json(body)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(browse(Some(prefix))),
    )
    .await
    .unwrap();

    let object = body
        .entries
        .iter()
        .find(|entry| entry.kind == DataPathKind::Object)
        .unwrap();
    assert_eq!(
        object.permission_path,
        object_permission_path(realm_id, group_id, node_id, "data", "reports/q1.csv")
    );
}

#[tokio::test]
async fn hides_foreign_bucket() {
    // A crafted path naming another group's bucket must not leak its keys.
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "secret", Ulid::generate()).await;
    seed_object(&state, "secret", "k", owner, 1).await;
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let prefix = bucket_permission_path(realm_id, group_id, node_id, "secret") + "/";

    let (_status, Json(body)) = list_data_paths(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Extension(None),
        Path(group_id.to_string()),
        Query(browse(Some(prefix))),
    )
    .await
    .unwrap();

    assert!(body.entries.is_empty());
}

#[tokio::test]
async fn non_member_forbidden() {
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    let outsider = member_auth(UserId::local(Ulid::generate(), state.get_realm_id()));

    let result = list_data_paths(
        State(state),
        UnrestrictedAuth(outsider),
        Extension(None),
        Path(group_id.to_string()),
        Query(DataPathsQuery::default()),
    )
    .await;
    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn empty_role_forbidden() {
    // Membership alone is not enough: a role granting no READ is forbidden.
    let (state, _tempdir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    let group_id = seed_group(&state, owner).await;
    let limited = UserId::local(Ulid::generate(), realm_id);

    let mut auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let role_id = Ulid::generate();
    auth_doc.roles.insert(
        role_id,
        Role {
            role_id,
            name: "empty".to_string(),
            permissions: HashMap::new(),
            assigned_users: HashSet::from([limited]),
        },
    );
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;

    let result = list_data_paths(
        State(state),
        UnrestrictedAuth(member_auth(limited)),
        Extension(None),
        Path(group_id.to_string()),
        Query(DataPathsQuery::default()),
    )
    .await;
    assert!(matches!(result, Err(ServerError::Forbidden)));
}

#[tokio::test]
async fn rejects_anonymous_caller() {
    let (state, _tempdir) = setup_state().await;
    // `list_data_paths` takes `UnrestrictedAuth`, so the refusal is the extractor's.
    let result = extract::<UnrestrictedAuth>(&state, None).await;
    assert_eq!(result.err(), Some(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn policy_denies_role() {
    // A group deny policy on the admin path blocks role creation with 403
    // and emits no role, even for the group owner.
    let (state, _tempdir) = setup_state().await;
    let realm_id = state.get_realm_id();
    let owner = UserId::local(Ulid::generate(), realm_id);
    store_user(&state, owner, "Owner").await;
    let group_id = Ulid::generate();

    let mut auth_doc = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    auth_doc.policies = vec![aruna_core::request_policy::RequestPolicy {
        policy_id: Ulid::generate(),
        name: "no-writes".to_string(),
        kind: aruna_core::request_policy::PolicyKind::Deny,
        when: None,
        expression: "permission == 'write'".to_string(),
        enabled: true,
    }];
    let group = Group {
        display_name: "Test".to_string(),
        group_id,
        realm_id,
        roles: auth_doc.roles.keys().copied().collect(),
        owner,
    };
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id,
    };
    store_bytes(
        &state,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).unwrap(),
    )
    .await;
    store_bytes(
        &state,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        auth_doc.to_bytes(&actor).unwrap(),
    )
    .await;

    let result = super::create_group_role(
        State(state.clone()),
        UnrestrictedAuth(member_auth(owner)),
        Path(group_id.to_string()),
        JsonBody(super::CreateRoleRequest {
            name: "readers".to_string(),
            permissions: HashMap::from([(
                format!("/{realm_id}/g/{group_id}/data/**"),
                "read".to_string(),
            )]),
            assigned_users: Vec::new(),
            public: false,
        }),
    )
    .await;
    assert!(matches!(result, Err(ServerError::Forbidden)));

    let value = match state
        .get_ctx()
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: AUTH_KEYSPACE,
            key: ByteView::from(group_id.to_bytes().to_vec()),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.unwrap(),
        other => panic!("unexpected read result: {other:?}"),
    };
    let stored = GroupAuthorizationDocument::from_bytes(&value).unwrap();
    assert_eq!(stored.roles.len(), auth_doc.roles.len());
}

#[tokio::test]
async fn prefix_hides_keys() {
    use crate::routes::storage::objects::{ObjectListQuery, list_objects};
    let (state, _tempdir) = setup_state().await;
    let owner = UserId::local(Ulid::generate(), state.get_realm_id());
    let group_id = seed_group(&state, owner).await;
    seed_bucket(&state, "data", group_id).await;
    for (index, key) in ["imag", "imaging/scan.tif"].iter().enumerate() {
        seed_object(&state, "data", key, owner, index as u8 + 1).await;
    }
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    // READ on the literal key `imag` must not reveal `imaging/scan.tif`.
    let mut auth = member_auth(owner);
    auth.path_restrictions = Some(vec![PathRestriction {
        pattern: object_permission_path(realm_id, group_id, node_id, "data", "imag"),
        permission: Permission::READ,
    }]);
    let Json(page) = list_objects(
        State(state.clone()),
        Extension(Some(auth)),
        Extension(None),
        axum::http::HeaderMap::new(),
        Path("data".to_string()),
        Query(ObjectListQuery {
            prefix: Some("imag".to_string()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let keys: Vec<_> = page
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(keys, vec!["imag"]);
}

mod distributed {
    use super::{DataPathKind, DataPathsQuery, list_data_paths};
    use crate::auth::UnrestrictedAuth;
    use crate::auth::ValidatedBearer;
    use crate::lookup::bucket_info;
    use crate::routes::storage::writes::{WriteObjectInput, store_text};
    use crate::tests::distributed::{
        BUCKET, PEER, distribute, hidden_link, mock_peer, node_id, node_state, publish_api,
    };
    use aruna_core::structs::storage::blob::group_permission_path;
    use axum::Extension;
    use axum::Json;
    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;

    /// Browsing a distributed bucket lists its own range here and the peer's range there.
    /// Denies every role of the node's group the key `key` of the test bucket.
    async fn deny_key(node: &crate::tests::distributed::Node, key: &str) {
        use aruna_core::events::{Event, StorageEvent};
        use aruna_core::structs::identity::auth::{Actor, Permission};
        use aruna_core::structs::identity::group::GroupAuthorizationDocument;
        let state = &node.state;
        let read = aruna_core::effects::StorageEffect::Read {
            key_space: aruna_core::keyspaces::AUTH_KEYSPACE,
            key: node.group_id.to_bytes().to_vec().into(),
            txn_id: None,
        };
        let event = state
            .get_ctx()
            .storage_handle
            .send_storage_effect(read)
            .await;
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) = event
        else {
            panic!("the group authorization document: {event:?}");
        };
        let mut document = GroupAuthorizationDocument::from_bytes(bytes.as_ref()).unwrap();
        let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
        let path = aruna_core::structs::storage::blob::object_permission_path(
            realm_id,
            node.group_id,
            node_id,
            BUCKET,
            key,
        );
        for role in document.roles.values_mut() {
            role.permissions.insert(path.clone(), Permission::DENY);
        }
        let actor = Actor {
            node_id,
            user_id: node.owner.user_id,
            realm_id,
        };
        let key = node.group_id.to_bytes().to_vec();
        let value = document.to_bytes(&actor).unwrap();
        let keyspace = aruna_core::keyspaces::AUTH_KEYSPACE;
        crate::tests::distributed::write(state, keyspace, key, value).await;
    }

    #[tokio::test]
    async fn hides_unreadable_paths() {
        // Neither a link to a target the caller cannot read nor a key a role denies shows as a
        // data path of an ordinary bucket, on any page, and no token names either of them.
        use base64::Engine;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let node = node_state().await;
        let info = bucket_info(&node.state, BUCKET).await.unwrap();
        for key in ["a.md", "secret.md", "z.md"] {
            let input = WriteObjectInput {
                node_id: None,
                bucket: BUCKET.to_string(),
                key: key.to_string(),
                text: "x".to_string(),
                content_type: None,
            };
            store_text(&node.state, &node.owner, &info, input, Default::default())
                .await
                .unwrap();
        }
        hidden_link(&node, "link.md").await;
        deny_key(&node, "secret.md").await;
        let state = &node.state;
        let root = group_permission_path(state.get_realm_id(), node.group_id, state.get_node_id());
        let (mut token, mut names) = (None, Vec::new());
        for _ in 0..6 {
            let (_, Json(paths)) = list_data_paths(
                State(state.clone()),
                UnrestrictedAuth(node.owner.clone()),
                Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
                Path(node.group_id.to_string()),
                Query(DataPathsQuery {
                    prefix: Some(format!("{root}/{BUCKET}/")),
                    delimiter: Some("/".to_string()),
                    continuation_token: token.take(),
                    limit: Some(2),
                }),
            )
            .await
            .unwrap();
            names.extend((paths.entries.iter()).map(|entry| {
                entry
                    .permission_path
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string()
            }));
            token = paths.continuation_token;
            let Some(token) = &token else { break };
            let bytes = URL_SAFE_NO_PAD.decode(token).unwrap_or_default();
            for hidden in [&b"secret"[..], b"link"] {
                assert!(!bytes.windows(hidden.len()).any(|window| window == hidden));
            }
        }
        assert_eq!(names, vec!["a.md", "z.md"]);
    }

    #[tokio::test]
    async fn browses_distributed_bucket() {
        let node = node_state().await;
        let info = bucket_info(&node.state, BUCKET).await.unwrap();
        for key in ["a.md", "dir/b.md"] {
            let input = WriteObjectInput {
                node_id: None,
                bucket: BUCKET.to_string(),
                key: key.to_string(),
                text: "x".to_string(),
                content_type: None,
            };
            store_text(&node.state, &node.owner, &info, input, Default::default())
                .await
                .unwrap();
        }
        // A link to a target the caller cannot read stays out of the local range's entries.
        hidden_link(&node, "c.md").await;
        distribute(&node.state, node.group_id, BUCKET).await;
        let answer = r#"{"bucket":"routed","objects":[{"key":"x.md","size":1,"etag":null,
            "last_modified":null,"content_type":null,"referenced":false,"content_id":null,
            "version_id":"01K8Y0000000000000000000AB"}],
            "prefixes":[],"next_cursor":"more"}"#;
        let peer = mock_peer(StatusCode::OK, answer).await;
        publish_api(&node.state, node_id(PEER), &peer.url).await;
        let state = &node.state;
        let root = group_permission_path(state.get_realm_id(), node.group_id, state.get_node_id());

        let (status, Json(paths)) = list_data_paths(
            State(state.clone()),
            UnrestrictedAuth(node.owner.clone()),
            Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
            Path(node.group_id.to_string()),
            Query(DataPathsQuery {
                prefix: Some(format!("{root}/{BUCKET}")),
                delimiter: Some("/".to_string()),
                continuation_token: None,
                limit: Some(10),
            }),
        )
        .await
        .unwrap();

        assert_eq!(status, StatusCode::OK);
        let entries: Vec<_> = (paths.entries.iter())
            .map(|entry| {
                (
                    entry.permission_path.rsplit('/').next().unwrap(),
                    entry.kind,
                )
            })
            .collect();
        assert_eq!(
            entries,
            vec![
                ("", DataPathKind::Folder),
                ("a.md", DataPathKind::Object),
                ("x.md", DataPathKind::Object),
            ]
        );
        assert!(paths.entries[0].permission_path.ends_with("/dir/"));
        assert_eq!(paths.continuation_token.as_deref(), Some("more"));
    }
}

// A guest of another realm learns why it cannot delete a group, also one it administers. A member
// of this realm without the right is refused as before.
#[tokio::test]
async fn guest_deletion_explained() {
    let node = crate::tests::distributed::node_state().await;
    let delete = |user_id: UserId| {
        let auth = AuthContext {
            user_id,
            ..node.owner.clone()
        };
        delete_group(
            State(node.state.clone()),
            UnrestrictedAuth(auth),
            Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
            Path(node.group_id.to_string()),
        )
    };
    let guest = UserId::new(Ulid::from_bytes([1; 16]), RealmId([9; 32]));
    let Err(ServerError::Refused(status, code, text)) = delete(guest).await else {
        panic!("the guest is told why");
    };
    assert_eq!((status, code), (StatusCode::FORBIDDEN, "guest_refused"));
    assert!(text.contains("another realm"), "{text}");
    let stranger = delete(node.stranger.user_id).await;
    assert!(matches!(stranger, Err(ServerError::Forbidden)));
}
