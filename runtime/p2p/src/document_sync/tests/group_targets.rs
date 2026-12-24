//! Tests group, user and role targets: renames, conflicts, role grants and subject index.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::node_to_peer;
use super::*;
use std::collections::BTreeSet;

#[tokio::test]
async fn group_tombstone_replays() {
    use aruna_core::structs::identity::group_delete::{
        GroupDeleteCertificate, GroupDeletePhase, GroupDeletePlan, GroupDeleteProof,
        GroupDeleteRecord, MembershipFence,
    };
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([35; 32]);
    let group_id = Ulid::from_parts(190, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(191, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Group { group_id };
    let document = DocumentTarget::GroupAuthorization { group_id };
    let created = test_admin_event(
        Ulid::from_parts(192, 1),
        target.clone(),
        &actor,
        1,
        AdminDocumentOperation::GroupCreated {
            realm_id,
            display_name: "Empty".into(),
            owner: actor.user_id,
        },
    );
    apply_admin_operation(&storage, document.clone(), created.clone())
        .await
        .unwrap();
    let plan = GroupDeletePlan {
        request_id: Ulid::from_parts(193, 1),
        group_id,
        realm_id,
        owner: actor.user_id,
        requested_by: actor.user_id,
        coordinator: actor.node_id,
        nodes: std::collections::BTreeSet::from([actor.node_id]),
    };
    let proof = GroupDeleteProof {
        node_id: actor.node_id,
        signature: iroh::SecretKey::from_bytes(&[8; 32]).sign(&plan.signing_bytes().unwrap()),
    };
    let mut deleted = test_admin_event(
        Ulid::from_parts(194, 1),
        target.clone(),
        &actor,
        2,
        AdminDocumentOperation::GroupDeleted {
            certificate: Box::new(GroupDeleteCertificate {
                plan: plan.clone(),
                proofs: vec![proof],
            }),
        },
    );
    deleted.observed.advance(actor.node_id, 1);
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    config.ensure_node(
        test_actor(9, actor.user_id, realm_id).node_id,
        RealmNodeKind::Server,
    );
    batch_write_to(
        &storage,
        vec![target_write_entry(
            DocumentTarget::RealmConfig { realm_id },
            config.to_bytes(&actor).unwrap().into(),
        )],
    )
    .await
    .unwrap();
    assert!(matches!(
        check_group_authority(&storage, &deleted, None)
            .await
            .unwrap(),
        AdminEventValidation::Deferred { .. }
    ));
    let prepared = GroupDeleteRecord {
        plan,
        phase: GroupDeletePhase::Preparing,
        deleted_by: None,
        event: None,
    };
    batch_write_to(
        &storage,
        vec![
            (
                aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
                group_id.to_bytes().into(),
                prepared.to_bytes().unwrap().into(),
            ),
            MembershipFence {
                pending: std::collections::BTreeSet::from([group_id]),
            }
            .entry(realm_id)
            .unwrap(),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        check_group_authority(&storage, &deleted, None)
            .await
            .unwrap(),
        AdminEventValidation::Accepted
    );
    apply_admin_operation(&storage, document.clone(), deleted.clone())
        .await
        .unwrap();
    apply_admin_operation(&storage, document.clone(), created)
        .await
        .unwrap();
    apply_admin_operation(&storage, document.clone(), deleted.clone())
        .await
        .unwrap();
    let mut renamed = test_admin_event(
        Ulid::from_parts(195, 1),
        target.clone(),
        &actor,
        3,
        AdminDocumentOperation::DisplayNameSet {
            display_name: "Replayed".into(),
        },
    );
    renamed.observed.advance(actor.node_id, 2);
    apply_admin_operation(&storage, document, renamed)
        .await
        .unwrap();
    for space in [GROUP_KEYSPACE, AUTH_KEYSPACE] {
        assert!(
            read_storage_value(&storage, space, group_id.to_bytes().into())
                .await
                .is_none()
        );
    }
    assert!(
        read_storage_value(
            &storage,
            OWNER_INDEX_KEYSPACE,
            owner_group_key(actor.user_id, group_id).into()
        )
        .await
        .is_none()
    );
    let value = read_storage_value(
        &storage,
        aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
        group_id.to_bytes().into(),
    )
    .await
    .unwrap();
    assert_eq!(
        GroupDeleteRecord::from_bytes(&value)
            .unwrap()
            .event
            .as_deref(),
        Some(&deleted)
    );
    let value = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
    )
    .await
    .unwrap();
    assert!(decode_reducer_state(&value).unwrap().group_deleted());
    let value = read_storage_value(
        &storage,
        aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
        MembershipFence::key(realm_id),
    )
    .await;
    assert!(
        MembershipFence::from_value(value.as_deref())
            .unwrap()
            .pending
            .is_empty()
    );
}

#[test]
fn visibility_conflicts_private() {
    let realm_id = RealmId::from_bytes([44; 32]);
    let user_id = UserId::local(Ulid::from_parts(210, 1), realm_id);
    let mut reducer = AdminDocumentState::new(AdminDocumentTarget::User { user_id });
    let mut event = test_admin_event(
        Ulid::from_parts(211, 1),
        reducer.target.clone(),
        &test_actor(1, user_id, realm_id),
        1,
        AdminDocumentOperation::UserAttributeSet {
            key: "profile.visibility.name".into(),
            value: "public".into(),
        },
    );
    reducer.apply(&event).unwrap();
    event = test_admin_event(
        Ulid::from_parts(212, 1),
        reducer.target.clone(),
        &test_actor(2, user_id, realm_id),
        1,
        AdminDocumentOperation::UserAttributeSet {
            key: "profile.visibility.name".into(),
            value: "private".into(),
        },
    );
    reducer.apply(&event).unwrap();
    let user = materialize_user_operation(user_id, None, &reducer, &event);
    assert_eq!(user.attributes["profile.visibility.name"], "private");
    assert!(!user.field_public("name"));
}

#[tokio::test]
async fn user_conflicts_rejected() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([44; 32]);
    let user_id = UserId::local(Ulid::from_parts(210, 1), realm_id);
    let target = AdminDocumentTarget::User { user_id };

    apply_user_conflict(&storage, user_id, realm_id).await;

    let user = read_user_doc(&storage, user_id).await;
    assert_eq!(user.name, "");
    assert!(!user.attributes.contains_key("department"));
    assert!(
        read_storage_value(
            &storage,
            DOCUMENT_CONFLICT_KEYSPACE,
            reducer_conflict_key(&target, USER_NAME_PATH),
        )
        .await
        .is_some()
    );
    assert!(
        read_storage_value(
            &storage,
            DOCUMENT_CONFLICT_KEYSPACE,
            reducer_conflict_key(&target, &user_attribute_path("department")),
        )
        .await
        .is_some()
    );
}

#[tokio::test]
async fn created_group_bootstraps() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([35; 32]);
    let group_id = Ulid::from_parts(190, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(191, 1), realm_id),
        realm_id,
    );

    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        test_admin_event(
            Ulid::from_parts(192, 1),
            AdminDocumentTarget::Group { group_id },
            &actor,
            1,
            AdminDocumentOperation::GroupCreated {
                realm_id,
                display_name: "Reduced group".to_string(),
                owner: actor.user_id,
            },
        ),
    )
    .await
    .expect("group create applies");

    assert_eq!(
        read_group_doc(&storage, group_id).await,
        Group {
            display_name: "Reduced group".to_string(),
            group_id,
            realm_id,
            owner: actor.user_id,
            roles: HashSet::new(),
        }
    );
    assert!(
        read_storage_value(
            &storage,
            OWNER_INDEX_KEYSPACE,
            owner_group_key(actor.user_id, group_id).into(),
        )
        .await
        .is_some()
    );
}

#[tokio::test]
async fn rename_updates_row() {
    // A replicated rename re-materializes the stored group label.
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([37; 32]);
    let group_id = Ulid::from_parts(198, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(199, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };

    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(200, 1),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::GroupCreated {
                realm_id,
                display_name: "Engineering".to_string(),
                owner: actor.user_id,
            },
        ),
    )
    .await
    .expect("group create applies");

    let mut observed = AdminDocumentClock::default();
    observed.advance(actor.node_id, 1);
    let mut rename = test_admin_event(
        Ulid::from_parts(201, 1),
        target,
        &actor,
        2,
        AdminDocumentOperation::DisplayNameSet {
            display_name: "Platform".to_string(),
        },
    );
    rename.observed = observed;
    apply_admin_operation(&storage, document_target, rename)
        .await
        .expect("rename applies");

    assert_eq!(
        read_group_doc(&storage, group_id).await.display_name,
        "Platform"
    );
}

#[tokio::test]
async fn admits_group_rename() {
    let (_dir, storage) = test_storage();
    let (realm_id, group_id, actor) = seed_rename_group(&storage, None).await;
    assert_eq!(
        validate_rename(&storage, realm_id, group_id, &actor).await,
        AdminEventValidation::Accepted
    );
}

#[tokio::test]
async fn rejects_foreign_rename() {
    // The stored group belongs to another realm, so its label is not ours.
    let (_dir, storage) = test_storage();
    let foreign = RealmId::from_bytes([39; 32]);
    let (realm_id, group_id, actor) = seed_rename_group(&storage, Some(foreign)).await;
    assert!(matches!(
        validate_rename(&storage, realm_id, group_id, &actor).await,
        AdminEventValidation::Rejected(_)
    ));
}

/// Seeds a publisher-capable realm config plus one group owned by the actor.
/// `group_realm` overrides the realm the stored group claims.
async fn seed_rename_group(
    storage: &StorageHandle,
    group_realm: Option<RealmId>,
) -> (RealmId, Ulid, Actor) {
    let realm_id = RealmId::from_bytes([38; 32]);
    let group_id = Ulid::from_parts(202, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(203, 1), realm_id),
        realm_id,
    );
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    let group = Group {
        display_name: "Engineering".to_string(),
        group_id,
        realm_id: group_realm.unwrap_or(realm_id),
        owner: actor.user_id,
        roles: HashSet::new(),
    };
    batch_write_to(
        storage,
        vec![
            target_write_entry(
                DocumentTarget::RealmConfig { realm_id },
                config.to_bytes(&actor).expect("config serializes").into(),
            ),
            (
                GROUP_KEYSPACE,
                group_id.to_bytes().into(),
                group.to_bytes(&actor).expect("group serializes").into(),
            ),
        ],
    )
    .await
    .expect("fixture writes");
    (realm_id, group_id, actor)
}

async fn validate_rename(
    storage: &StorageHandle,
    realm_id: RealmId,
    group_id: Ulid,
    actor: &Actor,
) -> AdminEventValidation {
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    let placement = admin_test_placement();
    let topic_id = document_target.sync_topic_id(realm_id, &placement);
    let event = test_admin_event(
        Ulid::from_parts(204, 1),
        AdminDocumentTarget::Group { group_id },
        actor,
        1,
        AdminDocumentOperation::DisplayNameSet {
            display_name: "Platform".to_string(),
        },
    );
    validate_admin_event(
        storage,
        topic_id,
        ::irokle::actor_id_for(topic_id, node_to_peer(&actor.node_id)),
        &document_target,
        &event,
        realm_id,
        &placement,
        &sign_as_origin(&event, &placement),
        &mut ConfigValidationCache::default(),
    )
    .await
    .expect("validation runs")
}

#[tokio::test]
async fn created_roles_update() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([36; 32]);
    let group_id = Ulid::from_parts(193, 1);
    let role_id = Ulid::from_parts(194, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(195, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };

    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(196, 1),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::GroupCreated {
                realm_id,
                display_name: "Reduced group".to_string(),
                owner: actor.user_id,
            },
        ),
    )
    .await
    .expect("group create applies");
    apply_admin_operation(
        &storage,
        document_target,
        test_admin_event(
            Ulid::from_parts(197, 1),
            target,
            &actor,
            2,
            AdminDocumentOperation::GroupRoleCreated {
                role: admin_role(
                    role_id,
                    "Reduced group role",
                    "/group/reduced/**",
                    Permission::WRITE,
                ),
            },
        ),
    )
    .await
    .expect("role create applies");

    assert_eq!(
        read_group_doc(&storage, group_id).await.roles,
        HashSet::from([role_id])
    );
    assert!(
        read_group_auth(&storage, group_id)
            .await
            .roles
            .contains_key(&role_id)
    );
}

#[tokio::test]
async fn replicated_role_confined() {
    // An allowed publisher cannot replicate a role granting outside its group.
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([71; 32]);
    let group_id = Ulid::from_parts(210, 1);
    let role_id = Ulid::from_parts(211, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(212, 1), realm_id),
        realm_id,
    );
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    let placement = admin_test_placement();
    let topic_id = document_target.sync_topic_id(realm_id, &placement);
    let actor_id = ::irokle::actor_id_for(topic_id, node_to_peer(&actor.node_id));

    let event = test_admin_event(
        Ulid::from_parts(213, 1),
        AdminDocumentTarget::Group { group_id },
        &actor,
        1,
        AdminDocumentOperation::GroupRoleCreated {
            role: admin_role(role_id, "escalated", "/**", Permission::WRITE),
        },
    );

    let outcome = validate_admin_event(
        &storage,
        topic_id,
        actor_id,
        &document_target,
        &event,
        realm_id,
        &placement,
        &sign_as_origin(&event, &placement),
        &mut ConfigValidationCache::default(),
    )
    .await
    .expect("validation runs");
    assert!(matches!(outcome, AdminEventValidation::Rejected(_)));
}

#[tokio::test]
async fn existing_roles_update() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([27; 32]);
    let group_id = Ulid::from_parts(160, 1);
    let existing_role_id = Ulid::from_parts(161, 1);
    let role_id = Ulid::from_parts(162, 1);
    let conflicted_role_id = Ulid::from_parts(163, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(164, 1), realm_id),
        realm_id,
    );
    let group = Group {
        display_name: "Durable group".to_string(),
        group_id,
        realm_id,
        owner: actor.user_id,
        roles: HashSet::from([existing_role_id, conflicted_role_id]),
    };
    batch_write_to(
        &storage,
        vec![(
            GROUP_KEYSPACE,
            group_id.to_bytes().into(),
            group.to_bytes(&actor).expect("group serializes").into(),
        )],
    )
    .await
    .expect("group writes");

    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(165, 1),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::GroupRoleCreated {
                role: admin_role(
                    role_id,
                    "Reduced group role",
                    "/group/reduced/**",
                    Permission::WRITE,
                ),
            },
        ),
    )
    .await
    .expect("role create applies");

    let conflict_actor_a = test_actor(
        9,
        UserId::local(Ulid::from_parts(166, 1), realm_id),
        realm_id,
    );
    let conflict_actor_b = test_actor(
        10,
        UserId::local(Ulid::from_parts(167, 1), realm_id),
        realm_id,
    );
    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(168, 1),
            target.clone(),
            &conflict_actor_a,
            1,
            AdminDocumentOperation::GroupRoleCreated {
                role: admin_role(
                    conflicted_role_id,
                    "First conflicted role",
                    "/group/conflict-a/**",
                    Permission::READ,
                ),
            },
        ),
    )
    .await
    .expect("first conflict role applies");
    apply_admin_operation(
        &storage,
        document_target,
        test_admin_event(
            Ulid::from_parts(169, 1),
            target,
            &conflict_actor_b,
            1,
            AdminDocumentOperation::GroupRoleCreated {
                role: admin_role(
                    conflicted_role_id,
                    "Second conflicted role",
                    "/group/conflict-b/**",
                    Permission::WRITE,
                ),
            },
        ),
    )
    .await
    .expect("second conflict role applies");

    let stored_group = read_group_doc(&storage, group_id).await;
    assert_eq!(stored_group.display_name, group.display_name);
    assert_eq!(stored_group.realm_id, realm_id);
    assert_eq!(
        stored_group.roles,
        HashSet::from([existing_role_id, role_id])
    );
}

#[tokio::test]
async fn missing_group_unchanged() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([28; 32]);
    let group_id = Ulid::from_parts(170, 1);
    let role_id = Ulid::from_parts(171, 1);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(172, 1), realm_id),
        realm_id,
    );

    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        test_admin_event(
            Ulid::from_parts(173, 1),
            AdminDocumentTarget::Group { group_id },
            &actor,
            1,
            AdminDocumentOperation::GroupRoleCreated {
                role: admin_role(
                    role_id,
                    "Reduced group role",
                    "/group/reduced/**",
                    Permission::WRITE,
                ),
            },
        ),
    )
    .await
    .expect("role create applies");

    assert_eq!(
        read_storage_value(&storage, GROUP_KEYSPACE, group_id.to_bytes().into()).await,
        None
    );
    assert!(
        read_group_auth(&storage, group_id)
            .await
            .roles
            .contains_key(&role_id)
    );
}

#[tokio::test]
async fn role_removal_updates() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([37; 32]);
    let group_id = Ulid::from_parts(198, 1);
    let role_id = Ulid::from_parts(199, 1);
    let assigned_user_id = UserId::local(Ulid::from_parts(200, 1), realm_id);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(201, 1), realm_id),
        realm_id,
    );
    let group = Group {
        display_name: "Durable group".to_string(),
        group_id,
        realm_id,
        owner: actor.user_id,
        roles: HashSet::from([role_id]),
    };
    let auth_doc = GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "custom_role".to_string(),
                permissions: HashMap::from([("/group/custom/**".to_string(), Permission::READ)]),
                assigned_users: HashSet::from([assigned_user_id]),
            },
        )]),
    };
    batch_write_to(
        &storage,
        vec![
            (
                GROUP_KEYSPACE,
                group_id.to_bytes().into(),
                group.to_bytes(&actor).expect("group serializes").into(),
            ),
            (
                AUTH_KEYSPACE,
                group_id.to_bytes().into(),
                auth_doc
                    .to_bytes(&actor)
                    .expect("auth doc serializes")
                    .into(),
            ),
        ],
    )
    .await
    .expect("group and auth docs write");

    let target = AdminDocumentTarget::Group { group_id };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        test_admin_event(
            Ulid::from_parts(202, 1),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::GroupRoleRemoved { role_id },
        ),
    )
    .await
    .expect("role remove applies");

    assert!(
        !read_group_doc(&storage, group_id)
            .await
            .roles
            .contains(&role_id)
    );
    assert!(
        !read_group_auth(&storage, group_id)
            .await
            .roles
            .contains_key(&role_id)
    );
    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert!(!reducer_state.materialized_group_roles().contains(&role_id));
}

#[tokio::test]
async fn user_operation_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([7; 32]);
    let user_id = UserId::local(Ulid::from_parts(1, 1), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id,
        realm_id,
    };
    let original = User {
        user_id,
        name: "Alice".to_string(),
        subject_ids: vec!["subject-1".to_string()],
        alias_user_ids: Default::default(),
        attributes: HashMap::from([("department".to_string(), "physics".to_string())]),
    };
    batch_write_to(
        &storage,
        vec![(
            USER_KEYSPACE,
            user_id.to_bytes().into(),
            original.to_bytes(&actor).expect("user serializes").into(),
        )],
    )
    .await
    .expect("original user writes");

    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(2, 1),
        target: AdminDocumentTarget::User { user_id },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::UserNameSet {
            name: "Alice Updated".to_string(),
        },
    };
    apply_admin_operation(&storage, DocumentTarget::User { user_id }, event)
        .await
        .expect("admin operation applies");

    let stored_user = read_storage_value(&storage, USER_KEYSPACE, user_id.to_bytes().into())
        .await
        .expect("user exists");
    let user = User::from_bytes(&stored_user).expect("user decodes");
    assert_eq!(user.name, "Alice Updated");
    assert_eq!(user.attributes["department"], "physics");
    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&AdminDocumentTarget::User { user_id }),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert_eq!(
        reducer_state.materialized_user_name().as_deref(),
        Some("Alice Updated")
    );
    assert_eq!(
        read_storage_value(
            &storage,
            SUBJECT_INDEX_KEYSPACE,
            subject_index_key("subject-1")
        )
        .await,
        Some(subject_index_value(user_id))
    );
}

#[tokio::test]
async fn stale_user_recorded() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([7; 32]);
    let user_id = UserId::local(Ulid::from_parts(3, 1), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id,
        realm_id,
    };
    let target = AdminDocumentTarget::User { user_id };
    let newer = AdminDocumentEvent {
        event_id: Ulid::from_parts(4, 2),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 2,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::UserNameSet {
            name: "newer".to_string(),
        },
    };
    let older = AdminDocumentEvent {
        event_id: Ulid::from_parts(4, 1),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::UserNameSet {
            name: "older".to_string(),
        },
    };

    for event in [newer, older.clone(), older.clone()] {
        apply_admin_operation(&storage, DocumentTarget::User { user_id }, event)
            .await
            .expect("out-of-order admin operation applies");
    }

    let stored_user = read_storage_value(&storage, USER_KEYSPACE, user_id.to_bytes().into())
        .await
        .expect("user exists");
    let user = User::from_bytes(&stored_user).expect("user decodes");
    assert_eq!(user.name, "newer");
    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert_eq!(reducer_state.applied_event_ids.len(), 2);
    assert!(reducer_state.applied_event_ids.contains(&older.event_id));
    assert_eq!(reducer_state.clock.sequence_for(&older.origin_node_id), 2);
}

#[tokio::test]
async fn subject_add_indexes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([7; 32]);
    let user_id = UserId::local(Ulid::from_parts(10, 1), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id,
        realm_id,
    };
    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(11, 1),
        target: AdminDocumentTarget::User { user_id },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::SubjectIdAdded {
            subject_id: "subject-created".to_string(),
        },
    };

    apply_admin_operation(&storage, DocumentTarget::User { user_id }, event)
        .await
        .expect("subject add applies");

    let stored_user = read_storage_value(&storage, USER_KEYSPACE, user_id.to_bytes().into())
        .await
        .expect("user exists");
    let user = User::from_bytes(&stored_user).expect("user decodes");
    assert_eq!(user.subject_ids, vec!["subject-created".to_string()]);
    assert_eq!(
        read_storage_value(
            &storage,
            SUBJECT_INDEX_KEYSPACE,
            subject_index_key("subject-created")
        )
        .await,
        Some(subject_index_value(user_id))
    );
    let claims = read_storage_value(
        &storage,
        SUBJECT_CLAIMS_KEYSPACE,
        subject_index_key("subject-created"),
    )
    .await
    .expect("subject claims exist");
    assert_eq!(
        postcard::from_bytes::<BTreeSet<UserId>>(&claims).expect("claims decode"),
        BTreeSet::from([user_id])
    );
}

#[tokio::test]
async fn subject_remove_cleans() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([7; 32]);
    let user_id = UserId::local(Ulid::from_parts(12, 1), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id,
        realm_id,
    };
    let original = User {
        user_id,
        name: "Alice".to_string(),
        subject_ids: vec!["subject-removed".to_string()],
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    batch_write_to(
        &storage,
        vec![
            (
                USER_KEYSPACE,
                user_id.to_bytes().into(),
                original.to_bytes(&actor).expect("user serializes").into(),
            ),
            (
                SUBJECT_INDEX_KEYSPACE,
                subject_index_key("subject-removed"),
                subject_index_value(user_id),
            ),
        ],
    )
    .await
    .expect("original user and index write");

    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(13, 1),
        target: AdminDocumentTarget::User { user_id },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::SubjectIdRemoved {
            subject_id: "subject-removed".to_string(),
        },
    };
    apply_admin_operation(&storage, DocumentTarget::User { user_id }, event)
        .await
        .expect("subject remove applies");

    let stored_user = read_storage_value(&storage, USER_KEYSPACE, user_id.to_bytes().into())
        .await
        .expect("user exists");
    let user = User::from_bytes(&stored_user).expect("user decodes");
    assert!(user.subject_ids.is_empty());
    assert_eq!(
        read_storage_value(
            &storage,
            SUBJECT_INDEX_KEYSPACE,
            subject_index_key("subject-removed")
        )
        .await,
        None
    );
}

#[tokio::test]
async fn merge_needs_role() {
    // A merge hands a role of the merged account on, only from a management node.
    let realm_id = RealmId::from_bytes([62; 32]);
    let group_id = Ulid::from_parts(1_640, 1);
    let owner = UserId::local(Ulid::from_parts(1_641, 1), realm_id);
    let merged = UserId::local(Ulid::from_parts(1_642, 1), realm_id);
    let survivor = UserId::local(Ulid::from_parts(1_643, 1), realm_id);
    let role_id = Ulid::from_parts(1_644, 1);
    let actor = test_actor(12, merged, realm_id);
    for (kind, holder, accepted) in [
        (RealmNodeKind::Management, merged, true),
        (RealmNodeKind::Server, merged, false),
        (RealmNodeKind::Management, owner, false),
    ] {
        let (_dir, storage) = test_storage();
        let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
        config.ensure_node(actor.node_id, kind.clone());
        let group = Group {
            display_name: "Engineering".to_string(),
            group_id,
            realm_id,
            owner,
            roles: HashSet::from([role_id]),
        };
        let auth = GroupAuthorizationDocument {
            group_id,
            policies: Vec::new(),
            roles: HashMap::from([(
                role_id,
                Role {
                    role_id,
                    name: "member".to_string(),
                    permissions: HashMap::new(),
                    assigned_users: HashSet::from([holder]),
                },
            )]),
        };
        let realm_auth = RealmAuthorizationDocument {
            realm_id,
            roles: HashMap::new(),
            operation_restrictions: Default::default(),
        };
        batch_write_to(
            &storage,
            vec![
                target_write_entry(
                    DocumentTarget::RealmConfig { realm_id },
                    config.to_bytes(&actor).expect("config serializes").into(),
                ),
                target_write_entry(
                    DocumentTarget::RealmAuthorization { realm_id },
                    realm_auth
                        .to_bytes(&actor)
                        .expect("realm auth serializes")
                        .into(),
                ),
                target_write_entry(
                    DocumentTarget::GroupAuthorization { group_id },
                    auth.to_bytes(&actor).expect("auth serializes").into(),
                ),
                (
                    GROUP_KEYSPACE,
                    group_id.to_bytes().into(),
                    group.to_bytes(&actor).expect("group serializes").into(),
                ),
            ],
        )
        .await
        .expect("fixture writes");
        let grant = test_admin_event(
            Ulid::from_parts(1_645, 1),
            AdminDocumentTarget::Group { group_id },
            &actor,
            1,
            AdminDocumentOperation::GroupAssignmentAdded {
                role_id,
                user_id: survivor,
            },
        );
        let validation = check_group_authority(&storage, &grant, None)
            .await
            .expect("validation runs");
        assert_eq!(
            matches!(validation, AdminEventValidation::Accepted),
            accepted,
            "{kind:?} with holder {holder}"
        );
    }
}

/// Seeds `merged` holding one subject and pointing at `primary`, with `primary` stored as given;
/// then removes the subject and returns the account the index names.
async fn hand_over_subject(
    primary_lists: bool,
    primary_realm: RealmId,
) -> (UserId, UserId, Option<UserId>) {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([63; 32]);
    let merged = UserId::local(Ulid::from_parts(1_650, 1), realm_id);
    let primary = UserId::local(Ulid::from_parts(1_651, 1), primary_realm);
    let actor = Actor {
        node_id: node(9),
        user_id: merged,
        realm_id,
    };
    let record = User {
        user_id: merged,
        name: "Bob".to_string(),
        subject_ids: vec!["subject-moved".to_string()],
        alias_user_ids: Default::default(),
        attributes: [(
            aruna_core::user::validation::MERGED_INTO_ATTRIBUTE.to_string(),
            primary.to_string(),
        )]
        .into(),
    };
    let mut primary_record = User {
        user_id: primary,
        name: "Alice".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    if primary_lists {
        primary_record.attributes.insert(
            format!(
                "{}{}",
                aruna_core::user::validation::MERGED_PREFIX,
                merged.user_ulid
            ),
            merged.to_string(),
        );
    }
    batch_write_to(
        &storage,
        vec![
            (
                USER_KEYSPACE,
                merged.to_bytes().into(),
                record.to_bytes(&actor).expect("user serializes").into(),
            ),
            (
                USER_KEYSPACE,
                primary.to_bytes().into(),
                primary_record
                    .to_bytes(&actor)
                    .expect("user serializes")
                    .into(),
            ),
            (
                SUBJECT_INDEX_KEYSPACE,
                subject_index_key("subject-moved"),
                subject_index_value(merged),
            ),
        ],
    )
    .await
    .expect("users and index write");

    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(1_652, 1),
        target: AdminDocumentTarget::User { user_id: merged },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::SubjectIdRemoved {
            subject_id: "subject-moved".to_string(),
        },
    };
    apply_admin_operation(&storage, DocumentTarget::User { user_id: merged }, event)
        .await
        .expect("subject remove applies");
    let owner = read_storage_value(
        &storage,
        SUBJECT_INDEX_KEYSPACE,
        subject_index_key("subject-moved"),
    )
    .await
    .map(|bytes| UserId::from_storage_key(&bytes).expect("index decodes"));
    (merged, primary, owner)
}

#[tokio::test]
async fn removal_hands_subject() {
    // The merged account's removal arrives before the primary's addition: the primary owns it.
    let (_, primary, owner) = hand_over_subject(true, RealmId::from_bytes([63; 32])).await;
    assert_eq!(owner, Some(primary));
}

#[tokio::test]
async fn unverified_keeps_subject() {
    // A pointer the primary does not confirm, or one into another realm, moves nothing.
    for (lists, realm) in [(false, [63; 32]), (true, [65; 32])] {
        let (merged, _, owner) = hand_over_subject(lists, RealmId::from_bytes(realm)).await;
        assert_eq!(owner, Some(merged));
    }
}

#[tokio::test]
async fn pointer_needs_management() {
    // A server node may not point an account at another account; a management node may.
    let realm_id = RealmId::from_bytes([64; 32]);
    let merged = UserId::local(Ulid::from_parts(1_660, 1), realm_id);
    let primary = UserId::local(Ulid::from_parts(1_661, 1), realm_id);
    let actor = test_actor(13, merged, realm_id);
    let pointer = AdminDocumentOperation::UserAttributeSet {
        key: aruna_core::user::validation::MERGED_INTO_ATTRIBUTE.to_string(),
        value: primary.to_string(),
    };
    let ordinary = AdminDocumentOperation::UserAttributeSet {
        key: "orcid".to_string(),
        value: "0000-0002-1825-0097".to_string(),
    };
    for (kind, op, accepted) in [
        (RealmNodeKind::Server, pointer.clone(), false),
        (RealmNodeKind::Server, ordinary, true),
        (RealmNodeKind::Management, pointer, true),
    ] {
        let (_dir, storage) = test_storage();
        let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
        config.ensure_node(actor.node_id, kind.clone());
        batch_write_to(
            &storage,
            vec![target_write_entry(
                DocumentTarget::RealmConfig { realm_id },
                config.to_bytes(&actor).expect("config serializes").into(),
            )],
        )
        .await
        .expect("config writes");
        let event = test_admin_event(
            Ulid::from_parts(1_662, 1),
            AdminDocumentTarget::User { user_id: merged },
            &actor,
            1,
            op.clone(),
        );
        let validation = check_user_authority(&storage, &event, None)
            .await
            .expect("validation runs");
        assert_eq!(
            matches!(validation, AdminEventValidation::Accepted),
            accepted,
            "{kind:?} {op:?}"
        );
    }
}

fn merge_user(user_id: UserId, subjects: &[&str], into: Option<UserId>, lists: &[UserId]) -> User {
    let mut attributes: HashMap<String, String> = lists
        .iter()
        .map(|listed| {
            (
                format!(
                    "{}{}",
                    aruna_core::user::validation::MERGED_PREFIX,
                    listed.user_ulid
                ),
                listed.to_string(),
            )
        })
        .collect();
    if let Some(into) = into {
        attributes.insert(
            aruna_core::user::validation::MERGED_INTO_ATTRIBUTE.to_string(),
            into.to_string(),
        );
    }
    User {
        user_id,
        name: "user".to_string(),
        subject_ids: subjects.iter().map(ToString::to_string).collect(),
        alias_user_ids: Default::default(),
        attributes,
    }
}

/// Stores `users` and the subject's claims, applies `op` to `target` and returns the claims.
async fn apply_with_claims(
    users: Vec<User>,
    claims: BTreeSet<UserId>,
    target: UserId,
    op: AdminDocumentOperation,
) -> BTreeSet<UserId> {
    let (_dir, storage) = test_storage();
    let actor = Actor {
        node_id: node(10),
        user_id: target,
        realm_id: target.realm_id,
    };
    let mut rows: Vec<_> = users
        .iter()
        .map(|user| {
            (
                USER_KEYSPACE,
                user.user_id.to_bytes().into(),
                user.to_bytes(&actor).expect("user serializes").into(),
            )
        })
        .collect();
    rows.push((
        SUBJECT_CLAIMS_KEYSPACE,
        subject_index_key("subject-moved"),
        postcard::to_allocvec(&claims)
            .expect("claims encode")
            .into(),
    ));
    batch_write_to(&storage, rows)
        .await
        .expect("fixture writes");
    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(1_670, 1),
        target: AdminDocumentTarget::User { user_id: target },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op,
    };
    apply_admin_operation(&storage, DocumentTarget::User { user_id: target }, event)
        .await
        .expect("event applies");
    read_storage_value(
        &storage,
        SUBJECT_CLAIMS_KEYSPACE,
        subject_index_key("subject-moved"),
    )
    .await
    .map(|bytes| postcard::from_bytes(&bytes).expect("claims decode"))
    .unwrap_or_default()
}

#[tokio::test]
async fn removal_reaches_root() {
    // B into A, then A into C: B's late removal still names A, but the subject goes to C.
    let realm_id = RealmId::from_bytes([66; 32]);
    let id = |seed: u64| UserId::local(Ulid::from_parts(1_680 + seed, 1), realm_id);
    let (b, a, c) = (id(0), id(1), id(2));
    let users = vec![
        merge_user(b, &["subject-moved"], Some(a), &[]),
        merge_user(a, &[], Some(c), &[]),
        merge_user(c, &[], None, &[a, b]),
    ];
    let op = AdminDocumentOperation::SubjectIdRemoved {
        subject_id: "subject-moved".to_string(),
    };
    let claims = apply_with_claims(users, BTreeSet::from([b]), b, op).await;
    assert_eq!(claims, BTreeSet::from([c]));
}

#[tokio::test]
async fn root_takes_claim() {
    // B's claim waited for its root; the root's own addition ends it.
    let realm_id = RealmId::from_bytes([67; 32]);
    let id = |seed: u64| UserId::local(Ulid::from_parts(1_690 + seed, 1), realm_id);
    let (b, c) = (id(0), id(1));
    let users = vec![
        merge_user(b, &[], Some(c), &[]),
        merge_user(c, &[], None, &[b]),
    ];
    let op = AdminDocumentOperation::SubjectIdAdded {
        subject_id: "subject-moved".to_string(),
    };
    let claims = apply_with_claims(users, BTreeSet::from([b]), c, op).await;
    assert_eq!(claims, BTreeSet::from([c]));
}

#[test]
fn handoff_needs_coordinator() {
    // Only the pinned coordinator names the next one, unless none is pinned or it left management.
    let realm_id = RealmId::from_bytes([68; 32]);
    let user = UserId::local(Ulid::from_parts(1_700, 1), realm_id);
    let (old, new) = (
        test_actor(20, user, realm_id),
        test_actor(21, user, realm_id),
    );
    let config = |old_kind: Option<RealmNodeKind>| {
        let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
        config.ensure_node(new.node_id, RealmNodeKind::Management);
        if let Some(kind) = old_kind {
            config.ensure_node(old.node_id, kind);
        }
        config
    };
    let pinned = |node_id| {
        let mut state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
        state
            .apply_operation(
                &old,
                AdminDocumentOperation::MergeCoordinatorSet { node_id },
                ulid::Ulid::generate(),
            )
            .expect("pin applies");
        state
    };
    let handoff = |origin: &Actor| {
        test_admin_event(
            Ulid::from_parts(1_701, 1),
            AdminDocumentTarget::RealmConfig { realm_id },
            origin,
            1,
            AdminDocumentOperation::MergeCoordinatorSet {
                node_id: new.node_id,
            },
        )
    };
    let judge = |config: RealmConfigDocument, state: Option<AdminDocumentState>, origin: &Actor| {
        validate_config_authority(Some(&config), &handoff(origin), state.as_ref())
    };
    let management = Some(RealmNodeKind::Management);
    assert!(matches!(
        judge(config(management.clone()), Some(pinned(old.node_id)), &old),
        AdminEventValidation::Accepted
    ));
    assert!(matches!(
        judge(config(management.clone()), Some(pinned(old.node_id)), &new),
        AdminEventValidation::Rejected(_)
    ));
    assert!(matches!(
        judge(config(management), None, &new),
        AdminEventValidation::Accepted
    ));
    assert!(matches!(
        judge(
            config(Some(RealmNodeKind::Server)),
            Some(pinned(old.node_id)),
            &new
        ),
        AdminEventValidation::Accepted
    ));
    assert!(matches!(
        judge(config(None), Some(pinned(old.node_id)), &new),
        AdminEventValidation::Deferred { .. }
    ));
}

#[tokio::test]
async fn marker_clears_claim() {
    // B's removal kept its claim, A's addition came before its marker: the marker clears it.
    let realm_id = RealmId::from_bytes([69; 32]);
    let id = |seed: u64| UserId::local(Ulid::from_parts(1_710 + seed, 1), realm_id);
    let (b, a) = (id(0), id(1));
    let users = vec![
        merge_user(b, &[], Some(a), &[]),
        merge_user(a, &["subject-moved"], None, &[]),
    ];
    let marker = AdminDocumentOperation::UserAttributeSet {
        key: format!(
            "{}{}",
            aruna_core::user::validation::MERGED_PREFIX,
            b.user_ulid
        ),
        value: b.to_string(),
    };
    let claims = apply_with_claims(users, BTreeSet::from([a, b]), a, marker).await;
    assert_eq!(claims, BTreeSet::from([a]));
}
