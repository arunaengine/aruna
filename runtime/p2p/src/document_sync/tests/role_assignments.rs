//! Tests that role assignment events materialize group and realm roles and subject claims.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use byteview::ByteView;
use std::collections::BTreeSet;

#[tokio::test]
async fn subject_claims_promote() {
    let (_left_dir, left) = test_storage();
    let (_right_dir, right) = test_storage();
    let realm_id = RealmId::from_bytes([8; 32]);
    let mut user_ids = [
        UserId::local(Ulid::from_parts(20, 1), realm_id),
        UserId::local(Ulid::from_parts(21, 1), realm_id),
    ];
    user_ids.sort();
    let subject_id = "shared-subject".to_string();
    let actors = [
        test_actor(20, user_ids[0], realm_id),
        test_actor(21, user_ids[1], realm_id),
    ];
    let additions = actors.each_ref().map(|actor| {
        test_admin_event(
            Ulid::generate(),
            AdminDocumentTarget::User {
                user_id: actor.user_id,
            },
            actor,
            1,
            AdminDocumentOperation::SubjectIdAdded {
                subject_id: subject_id.clone(),
            },
        )
    });

    for (storage, order) in [(&left, [0, 1]), (&right, [1, 0])] {
        for index in order {
            apply_admin_operation(
                storage,
                DocumentTarget::User {
                    user_id: user_ids[index],
                },
                additions[index].clone(),
            )
            .await
            .expect("subject claim applies");
        }
    }

    for storage in [&left, &right] {
        let claims = read_storage_value(
            storage,
            SUBJECT_CLAIMS_KEYSPACE,
            subject_index_key(&subject_id),
        )
        .await
        .expect("subject claims exist");
        assert_eq!(
            postcard::from_bytes::<BTreeSet<UserId>>(&claims).expect("claims decode"),
            BTreeSet::from(user_ids)
        );
        assert_eq!(
            read_storage_value(
                storage,
                SUBJECT_INDEX_KEYSPACE,
                subject_index_key(&subject_id),
            )
            .await,
            Some(subject_index_value(user_ids[0]))
        );
    }

    let mut removal = test_admin_event(
        Ulid::generate(),
        AdminDocumentTarget::User {
            user_id: user_ids[0],
        },
        &actors[0],
        2,
        AdminDocumentOperation::SubjectIdRemoved {
            subject_id: subject_id.clone(),
        },
    );
    removal.observed.advance(actors[0].node_id, 1);
    for storage in [&left, &right] {
        apply_admin_operation(
            storage,
            DocumentTarget::User {
                user_id: user_ids[0],
            },
            removal.clone(),
        )
        .await
        .expect("canonical subject removal applies");
        assert_eq!(
            read_storage_value(
                storage,
                SUBJECT_INDEX_KEYSPACE,
                subject_index_key(&subject_id),
            )
            .await,
            Some(subject_index_value(user_ids[1]))
        );
    }
}

#[tokio::test]
async fn seeded_group_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([9; 32]);
    let group_id = Ulid::from_parts(1, 1);
    let role_id = Ulid::from_parts(2, 2);
    let assigned_user_id = UserId::local(Ulid::from_parts(3, 3), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id: UserId::local(Ulid::from_parts(4, 4), realm_id),
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "member".to_string(),
                permissions: HashMap::from([("/datasets".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
    };
    batch_write_to(
        &storage,
        vec![(
            AUTH_KEYSPACE,
            group_id.to_bytes().into(),
            auth_doc
                .to_bytes(&actor)
                .expect("auth doc serializes")
                .into(),
        )],
    )
    .await
    .expect("auth doc writes");

    let target = AdminDocumentTarget::Group { group_id };
    let seed_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(5, 5),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::GroupRoleAdded { role_id },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        seed_event,
    )
    .await
    .expect("role seed applies");

    let add_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(6, 6),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 2,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::GroupAssignmentAdded {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        add_event,
    )
    .await
    .expect("add assignment applies");

    let stored_auth_doc = read_storage_value(&storage, AUTH_KEYSPACE, group_id.to_bytes().into())
        .await
        .expect("auth doc exists");
    let stored_auth_doc =
        GroupAuthorizationDocument::from_bytes(&stored_auth_doc).expect("auth doc decodes");
    assert!(
        stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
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
    assert!(reducer_state.conflicts.is_empty());
    assert_eq!(
        reducer_state.materialized_group_roles(),
        BTreeSet::from([role_id])
    );
    let assignment_path = group_user_path(&role_id, &assigned_user_id);
    assert_eq!(
        reducer_state
            .user_subject_ids
            .get(&assignment_path)
            .and_then(|version| version.value.clone()),
        Some(assigned_user_id.to_string())
    );

    let remove_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(7, 7),
        target,
        origin_node_id: actor.node_id,
        origin_seq: 3,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::GroupAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        remove_event,
    )
    .await
    .expect("remove assignment applies");

    let stored_auth_doc = read_storage_value(&storage, AUTH_KEYSPACE, group_id.to_bytes().into())
        .await
        .expect("auth doc exists");
    let stored_auth_doc =
        GroupAuthorizationDocument::from_bytes(&stored_auth_doc).expect("auth doc decodes");
    assert!(
        !stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
    );
    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&AdminDocumentTarget::Group { group_id }),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert_eq!(
        reducer_state
            .user_subject_ids
            .get(&assignment_path)
            .and_then(|version| version.value.clone()),
        None
    );
}

#[tokio::test]
async fn new_role_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([12; 32]);
    let group_id = Ulid::from_parts(31, 1);
    let role_id = Ulid::from_parts(32, 2);
    let assigned_user_id = UserId::local(Ulid::from_parts(33, 3), realm_id);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(34, 4), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };

    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(35, 5),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::GroupAssignmentAdded {
                role_id,
                user_id: assigned_user_id,
            },
        ),
    )
    .await
    .expect("assignment state applies before role exists");
    batch_delete_to(
        &storage,
        vec![(
            document_target.storage_keyspace(),
            document_target.storage_key(),
        )],
    )
    .await
    .expect("transient empty auth doc deletes");

    let role = admin_role(
        role_id,
        "Group data steward",
        "/datasets/**",
        Permission::WRITE,
    );
    apply_admin_operation(
        &storage,
        document_target,
        test_admin_event(
            Ulid::from_parts(36, 6),
            target.clone(),
            &actor,
            2,
            AdminDocumentOperation::GroupRoleCreated { role },
        ),
    )
    .await
    .expect("role create applies without pre-existing auth doc");

    let auth_doc = read_group_auth(&storage, group_id).await;
    let auth_role = &auth_doc.roles[&role_id];
    assert_eq!(auth_role.name, "Group data steward");
    assert_eq!(
        auth_role.permissions,
        HashMap::from([("/datasets/**".to_string(), Permission::WRITE)])
    );
    assert_eq!(auth_role.assigned_users, HashSet::from([assigned_user_id]));

    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert!(reducer_state.conflicts.is_empty());
    assert_eq!(
        reducer_state.materialized_group_roles(),
        BTreeSet::from([role_id])
    );
    assert_eq!(
        reducer_state.materialized_group_assignments(),
        BTreeMap::from([(role_id, BTreeSet::from([assigned_user_id]))])
    );
}

#[tokio::test]
async fn duplicate_keeps_readers() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([13; 32]);
    let group_id = Ulid::from_parts(41, 1);
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    let actor = test_actor(
        9,
        UserId::local(Ulid::from_parts(42, 2), realm_id),
        realm_id,
    );
    let event = test_admin_event(
        Ulid::from_parts(43, 3),
        target.clone(),
        &actor,
        1,
        AdminDocumentOperation::GroupAssignmentAdded {
            role_id: Ulid::from_parts(44, 4),
            user_id: UserId::local(Ulid::from_parts(45, 5), realm_id),
        },
    );
    apply_admin_operation(&storage, document_target.clone(), event.clone())
        .await
        .expect("first delivery applies");

    // A local group change reads the reducer state row inside its own transaction.
    let txn_id = start_storage_transaction(&storage)
        .await
        .expect("transaction starts");
    transaction_read(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
        Some(txn_id),
    )
    .await
    .expect("reducer state reads");
    apply_admin_operation(&storage, document_target, event)
        .await
        .expect("duplicate delivery succeeds");
    replace_batch_in(
        &storage,
        txn_id,
        Vec::new(),
        vec![(
            GROUP_KEYSPACE,
            group_id.to_bytes().into(),
            b"local change".to_vec().into(),
        )],
    )
    .await
    .expect("a redelivered event must not conflict the local change");
}

#[tokio::test]
async fn assignment_conflict_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([11; 32]);
    let group_id = Ulid::from_parts(21, 1);
    let role_id = Ulid::from_parts(22, 2);
    let assigned_user_id = UserId::local(Ulid::from_parts(23, 3), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id: UserId::local(Ulid::from_parts(24, 4), realm_id),
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "member".to_string(),
                permissions: HashMap::from([("/datasets".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
    };
    batch_write_to(
        &storage,
        vec![(
            AUTH_KEYSPACE,
            group_id.to_bytes().into(),
            auth_doc
                .to_bytes(&actor)
                .expect("auth doc serializes")
                .into(),
        )],
    )
    .await
    .expect("auth doc writes");

    let target = AdminDocumentTarget::Group { group_id };
    let assignment_path = group_user_path(&role_id, &assigned_user_id);
    let conflict_key = reducer_conflict_key(&target, &assignment_path);
    let add_origin = node(9);
    let remove_origin = node(10);
    let add_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(25, 5),
        target: target.clone(),
        origin_node_id: add_origin,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::GroupAssignmentAdded {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        add_event,
    )
    .await
    .expect("add assignment applies");
    let conflicting_remove_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(26, 6),
        target: target.clone(),
        origin_node_id: remove_origin,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::GroupAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        conflicting_remove_event,
    )
    .await
    .expect("conflicting remove applies");

    assert!(
        read_storage_value(&storage, DOCUMENT_CONFLICT_KEYSPACE, conflict_key.clone(),)
            .await
            .is_some()
    );
    assert!(
        !read_group_auth(&storage, group_id).await.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
    );

    let resolving_remove_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(27, 7),
        target: target.clone(),
        origin_node_id: node(11),
        origin_seq: 1,
        observed: AdminDocumentClock::default()
            .with_observed(add_origin, 1)
            .with_observed(remove_origin, 1),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::GroupAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::GroupAuthorization { group_id },
        resolving_remove_event,
    )
    .await
    .expect("resolving remove applies");

    assert_eq!(
        read_storage_value(&storage, DOCUMENT_CONFLICT_KEYSPACE, conflict_key).await,
        None
    );
    let stored_auth_doc = read_storage_value(&storage, AUTH_KEYSPACE, group_id.to_bytes().into())
        .await
        .expect("auth doc exists");
    let stored_auth_doc =
        GroupAuthorizationDocument::from_bytes(&stored_auth_doc).expect("auth doc decodes");
    assert!(
        !stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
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
    assert!(reducer_state.conflicts.is_empty());
}

#[tokio::test]
async fn conflicting_add_removes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([14; 32]);
    let role_id = Ulid::from_parts(51, 1);
    let assigned_user_id = UserId::local(Ulid::from_parts(52, 2), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id: UserId::local(Ulid::from_parts(53, 3), realm_id),
        realm_id,
    };
    let target = AdminDocumentTarget::Realm { realm_id };
    let document_target = DocumentTarget::RealmAuthorization { realm_id };
    let auth_doc = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([(role_id, test_role(role_id, [assigned_user_id]))]),
        operation_restrictions: Default::default(),
    };
    batch_write_to(
        &storage,
        vec![target_write_entry(
            document_target.clone(),
            auth_doc
                .to_bytes(&actor)
                .expect("auth doc serializes")
                .into(),
        )],
    )
    .await
    .expect("auth doc writes");

    let remove_origin = node(9);
    apply_admin_operation(
        &storage,
        document_target.clone(),
        AdminDocumentEvent {
            event_id: Ulid::from_parts(54, 4),
            target: target.clone(),
            origin_node_id: remove_origin,
            origin_seq: 1,
            observed: AdminDocumentClock::default(),
            known_clocks: Some(Default::default()),
            actor: actor.clone(),
            op: AdminDocumentOperation::RealmAssignmentRemoved {
                role_id,
                user_id: assigned_user_id,
            },
        },
    )
    .await
    .expect("remove assignment applies");
    batch_write_to(
        &storage,
        vec![target_write_entry(
            document_target.clone(),
            auth_doc
                .to_bytes(&actor)
                .expect("auth doc serializes")
                .into(),
        )],
    )
    .await
    .expect("stale auth doc grant rewrites");

    let add_origin = node(10);
    let assignment_path = realm_user_path(&role_id, &assigned_user_id);
    apply_admin_operation(
        &storage,
        document_target,
        AdminDocumentEvent {
            event_id: Ulid::from_parts(55, 5),
            target: target.clone(),
            origin_node_id: add_origin,
            origin_seq: 1,
            observed: AdminDocumentClock::default(),
            known_clocks: Some(Default::default()),
            actor,
            op: AdminDocumentOperation::RealmAssignmentAdded {
                role_id,
                user_id: assigned_user_id,
            },
        },
    )
    .await
    .expect("conflicting add applies");

    assert!(
        read_storage_value(
            &storage,
            DOCUMENT_CONFLICT_KEYSPACE,
            reducer_conflict_key(&target, &assignment_path),
        )
        .await
        .is_some()
    );
    assert!(
        !read_realm_auth(&storage, realm_id).await.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
    );
}

#[tokio::test]
async fn seeded_realm_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([10; 32]);
    let role_id = Ulid::from_parts(2, 2);
    let assigned_user_id = UserId::local(Ulid::from_parts(3, 3), realm_id);
    let actor = Actor {
        node_id: node(8),
        user_id: UserId::local(Ulid::from_parts(4, 4), realm_id),
        realm_id,
    };
    let auth_doc = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "realm_member".to_string(),
                permissions: HashMap::from([("/datasets".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
        operation_restrictions: HashMap::new(),
    };
    batch_write_to(
        &storage,
        vec![(
            AUTH_KEYSPACE,
            (*realm_id.as_bytes()).into(),
            auth_doc
                .to_bytes(&actor)
                .expect("auth doc serializes")
                .into(),
        )],
    )
    .await
    .expect("auth doc writes");

    let target = AdminDocumentTarget::Realm { realm_id };
    let seed_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(5, 5),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::RealmRoleAdded { role_id },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::RealmAuthorization { realm_id },
        seed_event,
    )
    .await
    .expect("role seed applies");

    let add_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(6, 6),
        target: target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: 2,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor: actor.clone(),
        op: AdminDocumentOperation::RealmAssignmentAdded {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::RealmAuthorization { realm_id },
        add_event,
    )
    .await
    .expect("add assignment applies");

    let stored_auth_doc =
        read_storage_value(&storage, AUTH_KEYSPACE, (*realm_id.as_bytes()).into())
            .await
            .expect("auth doc exists");
    let stored_auth_doc =
        RealmAuthorizationDocument::from_bytes(&stored_auth_doc).expect("auth doc decodes");
    assert!(
        stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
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
    assert!(reducer_state.conflicts.is_empty());
    assert_eq!(
        reducer_state.materialized_realm_roles(),
        BTreeSet::from([role_id])
    );
    let assignment_path = realm_user_path(&role_id, &assigned_user_id);
    assert_eq!(
        reducer_state
            .user_subject_ids
            .get(&assignment_path)
            .and_then(|version| version.value.clone()),
        Some(assigned_user_id.to_string())
    );

    let remove_event = AdminDocumentEvent {
        event_id: Ulid::from_parts(7, 7),
        target,
        origin_node_id: actor.node_id,
        origin_seq: 3,
        observed: AdminDocumentClock::default(),
        known_clocks: Some(Default::default()),
        actor,
        op: AdminDocumentOperation::RealmAssignmentRemoved {
            role_id,
            user_id: assigned_user_id,
        },
    };
    apply_admin_operation(
        &storage,
        DocumentTarget::RealmAuthorization { realm_id },
        remove_event,
    )
    .await
    .expect("remove assignment applies");

    let stored_auth_doc =
        read_storage_value(&storage, AUTH_KEYSPACE, (*realm_id.as_bytes()).into())
            .await
            .expect("auth doc exists");
    let stored_auth_doc =
        RealmAuthorizationDocument::from_bytes(&stored_auth_doc).expect("auth doc decodes");
    assert!(
        !stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&assigned_user_id)
    );
    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&AdminDocumentTarget::Realm { realm_id }),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert_eq!(
        reducer_state
            .user_subject_ids
            .get(&assignment_path)
            .and_then(|version| version.value.clone()),
        None
    );
}

#[tokio::test]
async fn new_realm_materializes() {
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([13; 32]);
    let role_id = Ulid::from_parts(41, 1);
    let assigned_user_id = UserId::local(Ulid::from_parts(42, 2), realm_id);
    let actor = test_actor(
        8,
        UserId::local(Ulid::from_parts(43, 3), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Realm { realm_id };
    let document_target = DocumentTarget::RealmAuthorization { realm_id };

    apply_admin_operation(
        &storage,
        document_target.clone(),
        test_admin_event(
            Ulid::from_parts(44, 4),
            target.clone(),
            &actor,
            1,
            AdminDocumentOperation::RealmAssignmentAdded {
                role_id,
                user_id: assigned_user_id,
            },
        ),
    )
    .await
    .expect("assignment state applies before role exists");
    batch_delete_to(
        &storage,
        vec![(
            document_target.storage_keyspace(),
            document_target.storage_key(),
        )],
    )
    .await
    .expect("transient empty auth doc deletes");

    let role = admin_role(
        role_id,
        "Realm operator",
        "/realm/admin/**",
        Permission::WRITE,
    );
    apply_admin_operation(
        &storage,
        document_target,
        test_admin_event(
            Ulid::from_parts(45, 5),
            target.clone(),
            &actor,
            2,
            AdminDocumentOperation::RealmRoleCreated { role },
        ),
    )
    .await
    .expect("role create applies without pre-existing auth doc");

    let auth_doc = read_realm_auth(&storage, realm_id).await;
    let auth_role = &auth_doc.roles[&role_id];
    assert_eq!(auth_role.name, "Realm operator");
    assert_eq!(
        auth_role.permissions,
        HashMap::from([("/realm/admin/**".to_string(), Permission::WRITE)])
    );
    assert_eq!(auth_role.assigned_users, HashSet::from([assigned_user_id]));

    let reducer_state = read_storage_value(
        &storage,
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&target),
    )
    .await
    .expect("reducer state exists");
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(&reducer_state).expect("reducer state decodes");
    assert!(reducer_state.conflicts.is_empty());
    assert_eq!(
        reducer_state.materialized_realm_roles(),
        BTreeSet::from([role_id])
    );
    assert_eq!(
        reducer_state.materialized_realm_assignments(),
        BTreeMap::from([(role_id, BTreeSet::from([assigned_user_id]))])
    );
}

#[tokio::test]
async fn deny_assignment_marks() {
    use aruna_core::keyspaces::{
        ABE_DUE_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE,
    };
    use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([13; 32]);
    let group_id = Ulid::from_parts(41, 1);
    let role_id = Ulid::from_parts(42, 2);
    let member = UserId::local(Ulid::from_parts(43, 3), realm_id);
    let actor = test_actor(
        9,
        UserId::local(Ulid::from_parts(44, 4), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    let bucket_id = Ulid::from_parts(45, 5);
    let settings = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        bucket_id: Some(bucket_id),
        key_generation: 1,
        ..Default::default()
    };
    let index = [&group_id.to_bytes()[..], b"bucket-a"].concat();
    let rows = vec![
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            b"bucket-a".to_vec().into(),
            settings.to_bytes().unwrap().into(),
        ),
        (GROUP_ENCRYPTED_KEYSPACE, index.into(), Vec::new().into()),
    ];
    crate::document_sync::storage::batch_write_to(&storage, rows)
        .await
        .unwrap();
    let role = admin_role(role_id, "Blocked", "/datasets/**", Permission::DENY);
    let ops = [
        AdminDocumentOperation::GroupRoleCreated { role },
        AdminDocumentOperation::GroupAssignmentAdded {
            role_id,
            user_id: member,
        },
    ];
    let due: ByteView = bucket_id.to_bytes().to_vec().into();
    for (seq, op) in (1..).zip(ops) {
        // The role's own marker was consumed by a raise before the assignment arrives.
        batch_delete_to(&storage, vec![(ABE_DUE_KEYSPACE, due.clone())])
            .await
            .unwrap();
        let id = Ulid::from_parts(46, u128::from(seq));
        let event = test_admin_event(id, target.clone(), &actor, seq, op);
        apply_admin_operation(&storage, document_target.clone(), event)
            .await
            .expect("admin operation applies");
    }
    assert!(
        read_storage_value(&storage, ABE_DUE_KEYSPACE, due)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn realm_removal_rescans() {
    // A bucket encrypted before the removal commits conflicts it; the retry marks that bucket due.
    use crate::document_sync::storage::batch_write_to;
    use aruna_core::keyspaces::{
        ABE_DUE_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE,
    };
    use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
    let (_dir, real) = test_storage();
    let realm_id = RealmId::from_bytes([71; 32]);
    let role_id = Ulid::from_parts(1_670, 1);
    let reader = UserId::local(Ulid::from_parts(1_671, 1), realm_id);
    let actor = test_actor(
        14,
        UserId::local(Ulid::from_parts(1_672, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::Realm { realm_id };
    let document_target = DocumentTarget::RealmAuthorization { realm_id };
    let role = admin_role(role_id, "Readers", "/datasets/**", Permission::READ);
    let ops = [
        AdminDocumentOperation::RealmRoleCreated { role },
        AdminDocumentOperation::RealmAssignmentAdded {
            role_id,
            user_id: reader,
        },
    ];
    for (seq, op) in (1..).zip(ops) {
        let event = test_admin_event(
            Ulid::from_parts(1_673, seq),
            target.clone(),
            &actor,
            seq as u64,
            op,
        );
        apply_admin_operation(&real, document_target.clone(), event)
            .await
            .expect("realm operation applies");
    }
    let bucket_id = Ulid::from_parts(1_674, 1);
    let settings = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        bucket_id: Some(bucket_id),
        key_generation: 1,
        ..Default::default()
    };
    let index = [&Ulid::from_parts(1_675, 1).to_bytes()[..], b"bucket-r"].concat();
    let rows = vec![
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            b"bucket-r".to_vec().into(),
            settings.to_bytes().unwrap().into(),
        ),
        (GROUP_ENCRYPTED_KEYSPACE, index.into(), Vec::new().into()),
    ];

    let (storage, receivers) = StorageHandle::new();
    let backing = real.clone();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("worker runtime");
        let mut rows = Some(rows);
        while let Ok((effect, response, ..)) = receivers.foreground.recv() {
            if matches!(effect, StorageEffect::CommitTransaction { .. })
                && let Some(rows) = rows.take()
            {
                runtime.block_on(batch_write_to(&backing, rows)).unwrap();
            }
            let Event::Storage(event) = runtime.block_on(backing.send_storage_effect(effect))
            else {
                panic!("storage event expected");
            };
            response.send(event);
        }
    });

    let removal = AdminDocumentOperation::RealmAssignmentRemoved {
        role_id,
        user_id: reader,
    };
    let event = test_admin_event(Ulid::from_parts(1_673, 3), target, &actor, 3, removal);
    apply_admin_operation(&storage, document_target, event)
        .await
        .expect("removal applies");
    drop(storage);
    worker.join().expect("storage worker");
    let due: ByteView = bucket_id.to_bytes().to_vec().into();
    assert!(
        read_storage_value(&real, ABE_DUE_KEYSPACE, due)
            .await
            .is_some()
    );
}
