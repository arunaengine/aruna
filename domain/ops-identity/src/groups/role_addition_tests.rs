//! Tests adding group roles: reserved names, path checks, fences and member notifications.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use crate::groups::add_member::{AddUserInput, AddUserOperation};
use crate::groups::add_role::{AddRoleConfig, AddRoleError, AddRoleOperation, RoleAddition};
use crate::groups::remove_role::{RemoveGroupConfig, RemoveGroupOperation};
use aruna_core::admin_documents::{
    AdminDocumentDot, AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE,
    REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminConflict, AdminConflictValue, AdminDocumentState};
use aruna_core::storage_entries::{reducer_conflict_key, reducer_state_key};
use aruna_core::structs::execution::notification::NotificationRecord;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

fn node(seed: u8) -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

async fn test_context() -> (DriverContext, TempDir) {
    let tempdir = tempdir().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    (context, tempdir)
}

async fn setup_group(context: &DriverContext) -> (Actor, Group, GroupAuthorizationDocument) {
    crate::tests::groups::setup_group(context).await
}

fn auth_context(actor: &Actor) -> AuthContext {
    AuthContext::new(actor.user_id, actor.realm_id)
}

fn named_role_ids(auth_doc: &GroupAuthorizationDocument, name: &str) -> HashSet<RoleId> {
    auth_doc
        .roles
        .iter()
        .filter_map(|(id, role)| (role.name == name).then_some(*id))
        .collect()
}

async fn read_notification_outbox(context: &DriverContext) -> Vec<NotificationRecord> {
    crate::tests::groups::read_notification_outbox(context).await
}

#[test]
fn retries_commit_conflict() {
    // A lost commit reruns the whole change, rereading every row, up to the retry bound.
    let conflict = AddRoleError::from(IoError::Conflict);
    assert!(RoleAddition::is_conflict(&conflict));
    assert_eq!(
        RoleAddition::conflict_retries(),
        u32::from(crate::groups::CONFLICT_RETRIES)
    );
}

#[test]
fn rejects_reserved_names() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        user_id,
        realm_id,
    };

    for name in ["admin", " user ", " admin "] {
        let mut operation = AddRoleOperation::new(AddRoleConfig {
            auth_context: aruna_core::structs::identity::auth::AuthContext {
                user_id,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            actor: actor.clone(),
            realm_id,
            group_id,
            role: Role {
                role_id: Ulid::generate(),
                name: name.to_string(),
                permissions: HashMap::from([(
                    format!("/{realm_id}/g/{group_id}/data/**"),
                    Permission::READ,
                )]),
                assigned_users: HashSet::new(),
            },
        });

        assert_eq!(operation.first(), Err(AddRoleError::ReservedRoleName));
    }
}

// The member role keeps its name while the group has it, and may return once it was deleted.
#[tokio::test]
async fn lost_role_returns() {
    let (context, _dir) = test_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;
    let member_role = |role_id| AddRoleConfig {
        auth_context: auth_context(&actor),
        actor: actor.clone(),
        realm_id: actor.realm_id,
        group_id: group.group_id,
        role: Role {
            role_id,
            name: "user".to_string(),
            permissions: HashMap::from([(
                format!("/{}/g/{}/data/**", actor.realm_id, group.group_id),
                Permission::READ,
            )]),
            assigned_users: HashSet::new(),
        },
    };
    let added = AddRoleOperation::new(member_role(Ulid::generate()));
    let refused = drive(added, &context).await;
    assert_eq!(refused.unwrap_err(), AddRoleError::ReservedRoleName);

    let built_in = named_role_ids(&auth_doc, "user").into_iter().next();
    let removal = RemoveGroupOperation::new(RemoveGroupConfig {
        auth_context: auth_context(&actor),
        actor: actor.clone(),
        realm_id: actor.realm_id,
        group_id: group.group_id,
        role_id: built_in.unwrap(),
    });
    drive(removal, &context).await.unwrap();
    let role_id = Ulid::generate();
    let added = AddRoleOperation::new(member_role(role_id));
    let (_, auth_doc) = drive(added, &context).await.unwrap();
    assert_eq!(named_role_ids(&auth_doc, "user"), HashSet::from([role_id]));
}

#[test]
fn rejects_public_writes() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        user_id,
        realm_id,
    };

    for permission in [Permission::WRITE, Permission::DENY] {
        let mut operation = AddRoleOperation::new(AddRoleConfig {
            auth_context: aruna_core::structs::identity::auth::AuthContext {
                user_id,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            actor: actor.clone(),
            realm_id,
            group_id,
            role: Role {
                role_id: Ulid::generate(),
                name: "public".to_string(),
                permissions: HashMap::from([(
                    format!("/{realm_id}/g/{group_id}/data/**"),
                    permission,
                )]),
                assigned_users: HashSet::from([UserId::nil(realm_id)]),
            },
        });

        assert_eq!(operation.first(), Err(AddRoleError::InvalidPublicRole));
    }
}

#[test]
fn rejects_foreign_nil() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let other_realm_id = aruna_core::structs::identity::realm::RealmId([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([4u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
        user_id,
        realm_id,
    };
    let mut operation = AddRoleOperation::new(AddRoleConfig {
        auth_context: aruna_core::structs::identity::auth::AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        actor,
        realm_id,
        group_id,
        role: Role {
            role_id: Ulid::generate(),
            name: "foreign-nil".to_string(),
            permissions: HashMap::from([(
                format!("/{realm_id}/g/{group_id}/data/**"),
                Permission::READ,
            )]),
            assigned_users: HashSet::from([UserId::nil(other_realm_id)]),
        },
    });

    assert_eq!(operation.first(), Err(AddRoleError::InvalidAssignedUser));
}

#[test]
fn rejects_unconfined_paths() {
    // Patterns outside the group subtree (other group, realm admin, wildcard
    // group, unrooted) must be refused before any effect is emitted.
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let other_group = Ulid::from_bytes([9u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        user_id,
        realm_id,
    };

    for pattern in [
        format!("/{realm_id}/g/{other_group}/data/**"),
        format!("/{realm_id}/admin/**"),
        format!("/{realm_id}/g/*/data/**"),
        format!("{realm_id}/g/{group_id}/data/**"),
    ] {
        let mut operation = AddRoleOperation::new(AddRoleConfig {
            auth_context: aruna_core::structs::identity::auth::AuthContext {
                user_id,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            actor: actor.clone(),
            realm_id,
            group_id,
            role: Role {
                role_id: Ulid::generate(),
                name: "escaping".to_string(),
                permissions: HashMap::from([(pattern, Permission::READ)]),
                assigned_users: HashSet::from([user_id]),
            },
        });

        assert_eq!(operation.first(), Err(AddRoleError::UnconfinedRolePath));
    }
}

#[tokio::test]
pub async fn test_add_role() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let group_id = Ulid::generate();
    let auth_doc = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    let group = Group {
        display_name: "test".to_string(),
        group_id,
        realm_id,
        roles: auth_doc.roles.keys().copied().collect(),
        owner: user_id,
    };
    let auth_context = aruna_core::structs::identity::auth::AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let role_id = Ulid::generate();
    let add_role_input = AddRoleConfig {
        auth_context: auth_context.clone(),
        actor: actor.clone(),
        realm_id,
        group_id,
        role: Role {
            role_id,
            name: "test_role".to_string(),
            permissions: HashMap::from([(
                format!(
                    "/{}/g/{}/meta/{}",
                    realm_id,
                    group_id.to_string(),
                    Ulid::generate(),
                ),
                Permission::READ,
            )]),
            assigned_users: HashSet::from([user_id]),
        },
    };
    let target = AdminDocumentTarget::Group { group_id };
    let conflict_path = format!("group.roles.{role_id}.assigned_users.{user_id}");
    let add_dot = AdminDocumentDot {
        event_id: Ulid::from_bytes([2u8; 16]),
        origin_node_id: iroh::SecretKey::from_bytes(&[2u8; 32]).public(),
        origin_seq: 1,
    };
    let remove_dot = AdminDocumentDot {
        event_id: Ulid::from_bytes([3u8; 16]),
        origin_node_id: iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        origin_seq: 1,
    };
    let mut previous_state = AdminDocumentState::new(target.clone());
    previous_state.clock.advance(add_dot.origin_node_id, 1);
    previous_state.clock.advance(remove_dot.origin_node_id, 1);
    previous_state.conflicts.insert(
        conflict_path.clone(),
        AdminConflict {
            path: conflict_path.clone(),
            values: vec![
                AdminConflictValue {
                    value: Some(user_id.to_string()),
                    dot: add_dot,
                },
                AdminConflictValue {
                    value: None,
                    dot: remove_dot,
                },
            ],
        },
    );
    let conflict_delete_keys = vec![(
        DOCUMENT_CONFLICT_KEYSPACE,
        reducer_conflict_key(&target, &conflict_path)
            .as_ref()
            .to_vec(),
    )];

    let mut checked = AddRoleOperation::new(add_role_input.clone());
    assert!(matches!(checked.first(), Ok(Next::Call(IoCall::Child(_)))));
    let allowed = ChildOutcome::new(Ok::<bool, aruna_core::errors::AuthorizationError>(true));
    assert!(matches!(
        checked.next(IoResult::Child(allowed)),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    let mut add_role_operation = RoleAddition::new(add_role_input.clone(), None);
    assert_eq!(add_role_operation.transaction(), TransactionMode::Write);
    assert_eq!(
        add_role_operation.first(),
        Ok(Next::Call(IoCall::Read(vec![(
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec().into(),
        )])))
    );
    let documents = add_role_operation.next(IoResult::Values(vec![Some(
        group.to_bytes(&actor).unwrap().into(),
    )]));
    let [nodes, rights] = crate::auth::known_clocks::clock_reads(realm_id);
    assert_eq!(
        documents,
        Ok(Next::Call(IoCall::Read(vec![
            (AUTH_KEYSPACE, group_id.to_bytes().into()),
            (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target),),
            (REALM_CONFIG_KEYSPACE, realm_id.as_bytes().to_vec().into(),),
            nodes,
            rights,
        ])))
    );

    let turn = add_role_operation.next(IoResult::Values(vec![
        Some(auth_doc.to_bytes(&actor).unwrap().into()),
        Some(postcard::to_allocvec(&previous_state).unwrap().into()),
        None,
        None,
        None,
    ]));

    let mut mutated_group = group.clone();
    mutated_group.roles.insert(add_role_input.role.role_id);
    let mut mutated_auth_doc = auth_doc.clone();
    mutated_auth_doc
        .roles
        .insert(add_role_input.role.role_id, add_role_input.role.clone());
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => {
            let auth_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == AUTH_KEYSPACE)
                .expect("auth doc write is included");
            let group_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == GROUP_KEYSPACE)
                .expect("group doc write is included");
            let reducer_state_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == DOCUMENT_STATE_KEYSPACE)
                .expect("reducer state write is included");
            let outbox_records: Vec<DocumentOutboxRecord> = writes
                .iter()
                .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
                .map(|(_, _, value)| postcard::from_bytes(value.as_ref()).unwrap())
                .collect();

            assert_eq!(auth_write.1, group_id.to_bytes().into());
            assert_eq!(group_write.1, group_id.to_bytes().into());
            let stored_auth_doc =
                GroupAuthorizationDocument::from_bytes(auth_write.2.as_ref()).unwrap();
            let stored_group_doc = Group::from_bytes(group_write.2.as_ref()).unwrap();
            let reducer_state: aruna_core::reducer::AdminDocumentState =
                postcard::from_bytes(reducer_state_write.2.as_ref()).unwrap();
            assert_eq!(stored_auth_doc, mutated_auth_doc);
            assert_eq!(stored_group_doc, mutated_group);
            assert!(
                reducer_state
                    .materialized_group_roles()
                    .contains(&add_role_input.role.role_id)
            );
            assert!(!reducer_state.conflicts.contains_key(&conflict_path));
            assert!(outbox_records.iter().any(|record| {
                record.target == (DocumentTarget::GroupAuthorization { group_id })
                    && matches!(
                        &record.event,
                        DocumentOutboxEvent::AdminOperation { event, .. }
                            if event.target == target
                                && matches!(
                                    &event.op,
                                    AdminDocumentOperation::GroupRoleCreated { role }
                                        if role == &AdminRoleDefinition::from(&add_role_input.role)
                                )
                    )
            }));
        }
        other => panic!("unexpected group role write call: {other:?}"),
    }
    assert!(mutated_group.roles.contains(&add_role_input.role.role_id));
    assert_eq!(
        mutated_auth_doc
            .roles
            .get(&add_role_input.role.role_id)
            .unwrap(),
        &add_role_input.role
    );

    let deletes = conflict_delete_keys
        .into_iter()
        .map(|(space, key)| (space, key.into()))
        .collect();
    assert_eq!(
        add_role_operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(deletes)))
    );
    assert_eq!(
        add_role_operation.next(IoResult::Done),
        Ok(Next::Done((
            mutated_group.clone(),
            mutated_auth_doc.clone(),
            true,
            Vec::new()
        )))
    );

    // With admin events queued, only the drain wake follows; no member is new.
    checked.step = crate::groups::add_role::Step::Write;
    let written = ChildOutcome::new(Ok::<_, AddRoleError>(Some((
        mutated_group.clone(),
        mutated_auth_doc.clone(),
        true,
        Vec::<aruna_core::user::id::UserId>::new(),
    ))));
    let Ok(Next::Then { output, calls }) = checked.next(IoResult::Child(written)) else {
        panic!("expected the change with the drain wake");
    };
    assert_eq!(output, (mutated_group, mutated_auth_doc));
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[tokio::test]
async fn notifies_new_members() {
    let (context, _tempdir) = test_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;
    let second_admin = UserId::local(Ulid::generate(), actor.realm_id);
    drive(
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: second_admin,
            role_ids: named_role_ids(&auth_doc, "admin"),
        }),
        &context,
    )
    .await
    .unwrap();

    let member = UserId::local(Ulid::generate(), actor.realm_id);
    drive(
        AddRoleOperation::new(AddRoleConfig {
            auth_context: auth_context(&actor),
            actor: actor.clone(),
            realm_id: actor.realm_id,
            group_id: group.group_id,
            role: Role {
                role_id: Ulid::generate(),
                name: "custom_member".to_string(),
                permissions: HashMap::from([(
                    format!("/{}/g/{}/data/**", actor.realm_id, group.group_id),
                    Permission::READ,
                )]),
                assigned_users: HashSet::from([member]),
            },
        }),
        &context,
    )
    .await
    .unwrap();

    let pairs: HashSet<(UserId, &'static str)> = read_notification_outbox(&context)
        .await
        .iter()
        .map(|record| (record.recipient, record.kind.name()))
        .collect();
    assert_eq!(
        pairs,
        HashSet::from([
            (second_admin, "added_to_group"),
            (member, "added_to_group"),
            (second_admin, "group_member_added"),
        ])
    );
}

#[tokio::test]
async fn public_nil_silent() {
    let (context, _tempdir) = test_context().await;
    let (actor, group, _auth_doc) = setup_group(&context).await;

    drive(
        AddRoleOperation::new(AddRoleConfig {
            auth_context: auth_context(&actor),
            actor: actor.clone(),
            realm_id: actor.realm_id,
            group_id: group.group_id,
            role: Role {
                role_id: Ulid::generate(),
                name: "public_viewer".to_string(),
                permissions: HashMap::from([(
                    format!("/{}/g/{}/data/**", actor.realm_id, group.group_id),
                    Permission::READ,
                )]),
                assigned_users: HashSet::from([UserId::nil(actor.realm_id)]),
            },
        }),
        &context,
    )
    .await
    .unwrap();

    assert!(read_notification_outbox(&context).await.is_empty());
}

/// A realm whose buckets are activated at generation one, so an add-role
/// resolves a generation and takes the group bucket's fence.
fn activated_config(actor: &Actor) -> aruna_core::structs::identity::realm::RealmConfigDocument {
    crate::tests::groups::activated_config(actor)
}

fn role(actor: &Actor, group_id: Ulid) -> Role {
    Role {
        role_id: Ulid::from_bytes([6; 16]),
        name: "viewer".to_string(),
        permissions: HashMap::from([(
            format!("/{}/g/{group_id}/data/**", actor.realm_id),
            Permission::READ,
        )]),
        assigned_users: HashSet::new(),
    }
}

/// Runs a role change to the bucket fence read and answers it with `closed`.
fn step_to_fence(
    operation: &mut RoleAddition,
    actor: &Actor,
    group: &Group,
    auth_doc: &GroupAuthorizationDocument,
    closed: Option<u64>,
) -> Result<Next<super::AddedRole>, AddRoleError> {
    let config = activated_config(actor);
    operation.first().unwrap();
    let group_row = Some(group.to_bytes(actor).unwrap().into());
    operation.next(IoResult::Values(vec![group_row])).unwrap();
    let rows = vec![
        Some(auth_doc.to_bytes(actor).unwrap().into()),
        None,
        Some(config.to_bytes(actor).unwrap().into()),
        None,
        None,
    ];
    operation.next(IoResult::Values(rows)).unwrap();
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(IoResult::Done) else {
        panic!("the transaction reads the bucket fence");
    };
    let values = reads
        .iter()
        .map(|_| {
            closed
                .map(|generation| aruna_core::types::Value::from(generation.to_be_bytes().to_vec()))
        })
        .collect();
    operation.next(IoResult::Values(values))
}

fn fixture() -> (Actor, Group, GroupAuthorizationDocument) {
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = Actor {
        node_id: node(3),
        user_id: UserId::local(Ulid::from_bytes([4; 16]), realm_id),
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument::default_group_doc(
        actor.user_id,
        realm_id,
        Ulid::from_bytes([9; 16]),
    );
    let group = Group {
        display_name: "Test group".to_string(),
        group_id: auth_doc.group_id,
        realm_id,
        roles: auth_doc.roles.keys().copied().collect(),
        owner: actor.user_id,
    };
    (actor, group, auth_doc)
}

#[test]
fn role_takes_fence() {
    // An admitted role change stamps the generation it resolved at onto
    // every admin row, so the drain can bound the predecessor set.
    let (actor, group, auth_doc) = fixture();
    let mut operation = RoleAddition::new(
        AddRoleConfig {
            auth_context: auth_context(&actor),
            actor: actor.clone(),
            realm_id: actor.realm_id,
            group_id: group.group_id,
            role: role(&actor, group.group_id),
        },
        None,
    );

    let turn = step_to_fence(&mut operation, &actor, &group, &auth_doc, None);
    assert!(matches!(turn, Ok(Next::Done(_))));
}

#[test]
fn replaced_role_marks() {
    // Replacing an existing READ role with a narrower path marks epochs due before commit.
    let (actor, group, mut auth_doc) = fixture();
    let mut old = role(&actor, group.group_id);
    old.permissions = HashMap::from([(
        format!("/{}/g/{}/**", actor.realm_id, group.group_id),
        Permission::READ,
    )]);
    auth_doc.roles.insert(old.role_id, old);
    let mut operation = RoleAddition::new(
        AddRoleConfig {
            auth_context: auth_context(&actor),
            actor: actor.clone(),
            realm_id: actor.realm_id,
            group_id: group.group_id,
            role: role(&actor, group.group_id),
        },
        None,
    );

    let turn = step_to_fence(&mut operation, &actor, &group, &auth_doc, None);
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Page { .. }))),
        "a narrowing replacement marks epochs due first, got {turn:?}"
    );
}

#[test]
fn fence_rejects_role() {
    // The departing holder closed generation one: the role change must not
    // commit a row the drained bucket can no longer publish.
    let (actor, group, auth_doc) = fixture();
    let mut operation = RoleAddition::new(
        AddRoleConfig {
            auth_context: auth_context(&actor),
            actor: actor.clone(),
            realm_id: actor.realm_id,
            group_id: group.group_id,
            role: role(&actor, group.group_id),
        },
        None,
    );

    let turn = step_to_fence(&mut operation, &actor, &group, &auth_doc, Some(1));
    assert_eq!(turn, Err(AddRoleError::PlacementFenced));
}
