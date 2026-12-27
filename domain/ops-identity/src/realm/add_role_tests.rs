//! Tests adding realm roles: reserved names, public permissions and deny roles.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use crate::realm::add_role::{
    RealmRoleConfig, RealmRoleError, RealmRoleOperation, RoleWrite, Step,
};
use crate::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_core::admin_documents::{
    AdminDocumentDot, AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::reducer::{AdminConflict, AdminConflictValue, AdminDocumentState};
use aruna_core::storage_entries::{reducer_conflict_key, reducer_state_key};
use aruna_core::structs::identity::auth::{Actor, Permission, Role};
use aruna_core::structs::identity::realm::RealmAuthorizationDocument;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use ulid::Ulid;

#[test]
fn rejects_reserved_names() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        user_id,
        realm_id,
    };

    for name in ["realm_admin", " realm_admin "] {
        let mut operation = RealmRoleOperation::new(RealmRoleConfig {
            actor: actor.clone(),
            realm_id,
            role: Role {
                role_id: Ulid::generate(),
                name: name.to_string(),
                permissions: HashMap::from([(format!("/{realm_id}/data/**"), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        });

        assert_eq!(operation.first(), Err(RealmRoleError::ReservedRoleName));
    }
}

#[test]
fn rejects_public_permissions() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        user_id,
        realm_id,
    };

    for permission in [Permission::WRITE, Permission::DENY] {
        let mut operation = RealmRoleOperation::new(RealmRoleConfig {
            actor: actor.clone(),
            realm_id,
            role: Role {
                role_id: Ulid::generate(),
                name: "public".to_string(),
                permissions: HashMap::from([(format!("/{realm_id}/data/**"), permission)]),
                assigned_users: HashSet::from([UserId::nil(realm_id)]),
            },
        });

        assert_eq!(operation.first(), Err(RealmRoleError::InvalidPublicRole));
    }
}

#[test]
fn rejects_foreign_nil() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let other_realm_id = aruna_core::structs::identity::realm::RealmId([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        user_id,
        realm_id,
    };
    let mut operation = RealmRoleOperation::new(RealmRoleConfig {
        actor,
        realm_id,
        role: Role {
            role_id: Ulid::generate(),
            name: "foreign-nil".to_string(),
            permissions: HashMap::from([(format!("/{realm_id}/data/**"), Permission::READ)]),
            assigned_users: HashSet::from([UserId::nil(other_realm_id)]),
        },
    });

    assert_eq!(operation.first(), Err(RealmRoleError::InvalidAssignedUser));
}

#[test]
fn deny_role_marks() {
    // An assigned DENY role narrows READ scopes, so epochs are marked due before commit.
    let realm_id = aruna_core::structs::identity::realm::RealmId([1u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([2u8; 16]), realm_id),
        realm_id,
    };
    let operation = RealmRoleOperation::new(RealmRoleConfig {
        actor: actor.clone(),
        realm_id,
        role: Role {
            role_id: Ulid::from_bytes([4u8; 16]),
            name: "blocked".to_string(),
            permissions: HashMap::from([(format!("/{realm_id}/data/**"), Permission::DENY)]),
            assigned_users: HashSet::from([UserId::local(Ulid::from_bytes([5u8; 16]), realm_id)]),
        },
    });
    let mut operation = RoleWrite::new(operation.input.clone());
    let auth_doc = RealmAuthorizationDocument::default_realm_doc(realm_id);
    operation.first().unwrap();
    let document = Some(auth_doc.to_bytes(&actor).unwrap().into());
    let read = IoResult::Values(vec![document, None, None]);
    assert!(matches!(
        operation.next(read),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let marking = operation.next(IoResult::Done);
    assert!(
        matches!(marking, Ok(Next::Call(IoCall::Page { .. }))),
        "got {marking:?}"
    );
}

#[test]
pub fn writes_role_atomically() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let actor_user_id = UserId::local(Ulid::from_bytes([1u8; 16]), realm_id);
    let assigned_user_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let conflict_user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let actor = Actor {
        node_id,
        user_id: actor_user_id,
        realm_id,
    };
    let role_id = Ulid::from_bytes([4u8; 16]);
    let conflict_role_id = Ulid::from_bytes([5u8; 16]);
    let input = RealmRoleConfig {
        actor: actor.clone(),
        realm_id,
        role: Role {
            role_id,
            name: "test_role".to_string(),
            permissions: HashMap::from([(
                format!("/{realm_id}/admin/roles/{role_id}"),
                Permission::WRITE,
            )]),
            assigned_users: HashSet::from([assigned_user_id]),
        },
    };
    let target = AdminDocumentTarget::Realm { realm_id };
    let stale_conflict_path = format!("realm.roles.{role_id}.assigned_users.{assigned_user_id}");
    let retained_conflict_path =
        format!("realm.roles.{conflict_role_id}.assigned_users.{conflict_user_id}");
    let stale_add_dot = conflict_dot(2, 1);
    let stale_remove_dot = conflict_dot(3, 1);
    let retained_add_dot = conflict_dot(4, 1);
    let retained_remove_dot = conflict_dot(5, 1);
    let mut previous_state = AdminDocumentState::new(target.clone());
    for dot in [
        stale_add_dot,
        stale_remove_dot,
        retained_add_dot,
        retained_remove_dot,
    ] {
        previous_state
            .clock
            .advance(dot.origin_node_id, dot.origin_seq);
    }
    previous_state.conflicts.insert(
        stale_conflict_path.clone(),
        AdminConflict {
            path: stale_conflict_path.clone(),
            values: vec![
                AdminConflictValue {
                    value: Some(assigned_user_id.to_string()),
                    dot: stale_add_dot,
                },
                AdminConflictValue {
                    value: None,
                    dot: stale_remove_dot,
                },
            ],
        },
    );
    previous_state.conflicts.insert(
        retained_conflict_path.clone(),
        AdminConflict {
            path: retained_conflict_path.clone(),
            values: vec![
                AdminConflictValue {
                    value: Some(conflict_user_id.to_string()),
                    dot: retained_add_dot,
                },
                AdminConflictValue {
                    value: None,
                    dot: retained_remove_dot,
                },
            ],
        },
    );
    let auth_doc = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let stale_conflict_key = reducer_conflict_key(&target, &stale_conflict_path);
    let mut expected_auth_doc = auth_doc.clone();
    expected_auth_doc.roles.insert(role_id, input.role.clone());

    let mut checked = RealmRoleOperation::new(input.clone());
    assert!(matches!(checked.first(), Ok(Next::Call(IoCall::Child(_)))));
    let allowed = IoResult::Child(ChildOutcome::new(Ok::<
        bool,
        aruna_core::errors::AuthorizationError,
    >(true)));
    assert!(matches!(
        checked.next(allowed),
        Ok(Next::Call(IoCall::Child(_)))
    ));

    let mut operation = RoleWrite::new(input.clone());
    let [nodes, _] = crate::auth::known_clocks::clock_reads(realm_id);
    assert_eq!(
        operation.first(),
        Ok(Next::Call(IoCall::Read(vec![
            (AUTH_KEYSPACE, (*realm_id.as_bytes()).into()),
            (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target),),
            nodes,
        ])))
    );

    let turn = operation.next(IoResult::Values(vec![
        Some(auth_doc.to_bytes(&actor).unwrap().into()),
        Some(postcard::to_allocvec(&previous_state).unwrap().into()),
        None,
    ]));
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => {
            let auth_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == AUTH_KEYSPACE)
                .expect("realm auth doc write is included");
            let reducer_state_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == DOCUMENT_STATE_KEYSPACE)
                .expect("admin reducer state write is included");
            let outbox_records: Vec<DocumentOutboxRecord> = writes
                .iter()
                .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
                .map(|(_, _, value)| postcard::from_bytes(value.as_ref()).unwrap())
                .collect();
            let _retained_conflict_write = writes
                .iter()
                .find(|(keyspace, key, _)| {
                    *keyspace == DOCUMENT_CONFLICT_KEYSPACE
                        && key == &reducer_conflict_key(&target, &retained_conflict_path)
                })
                .expect("retained conflict write is included");

            let stored_auth_doc =
                RealmAuthorizationDocument::from_bytes(auth_write.2.as_ref()).unwrap();
            let reducer_state: AdminDocumentState =
                postcard::from_bytes(reducer_state_write.2.as_ref()).unwrap();

            assert_eq!(stored_auth_doc.roles.get(&role_id).unwrap(), &input.role);
            assert!(outbox_records.iter().any(|record| {
                record.target == (DocumentTarget::RealmAuthorization { realm_id })
                    && matches!(
                        &record.event,
                        DocumentOutboxEvent::AdminOperation { event, .. }
                            if event.target == target
                                && matches!(
                                    &event.op,
                                    AdminDocumentOperation::RealmRoleCreated { role }
                                        if role == &AdminRoleDefinition::from(&input.role)
                                )
                    )
            }));
            assert!(
                reducer_state
                    .materialized_realm_assignments()
                    .get(&role_id)
                    .is_some_and(|users| users.contains(&assigned_user_id))
            );
            assert!(!reducer_state.conflicts.contains_key(&stale_conflict_path));
            assert!(
                reducer_state
                    .conflicts
                    .contains_key(&retained_conflict_path)
            );
            assert!(!writes.iter().any(|(keyspace, key, _)| {
                *keyspace == DOCUMENT_CONFLICT_KEYSPACE && key == &stale_conflict_key
            }));
        }
        other => panic!("unexpected realm role write call: {other:?}"),
    }

    let deletes = vec![(DOCUMENT_CONFLICT_KEYSPACE, stale_conflict_key)];
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(deletes)))
    );
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Done((expected_auth_doc, true)))
    );
}

#[test]
pub fn outbox_drain_after() {
    // With admin events in the outbox the drain timer runs after the write; its failure is
    // only logged, so the document is the outcome either way.
    let realm_id = aruna_core::structs::identity::realm::RealmId([6u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([7u8; 16]), realm_id);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        user_id,
        realm_id,
    };
    let role = Role {
        role_id: Ulid::from_bytes([9u8; 16]),
        name: "test_role".to_string(),
        permissions: HashMap::from([(format!("/{realm_id}/admin"), Permission::WRITE)]),
        assigned_users: HashSet::from([user_id]),
    };
    let auth_doc = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([(role.role_id, role.clone())]),
        operation_restrictions: HashMap::new(),
    };
    let mut operation = RealmRoleOperation::new(RealmRoleConfig {
        actor,
        realm_id,
        role,
    });
    operation.step = Step::Write;
    let written = ChildOutcome::new(Ok::<_, RealmRoleError>(Some((auth_doc.clone(), true))));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Child(written)) else {
        panic!("expected the document with the drain timer");
    };
    assert_eq!(output, auth_doc);
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

fn conflict_dot(seed: u8, origin_seq: u64) -> AdminDocumentDot {
    AdminDocumentDot {
        event_id: Ulid::from_bytes([seed; 16]),
        origin_node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        origin_seq,
    }
}

#[tokio::test]
pub async fn test_add_role() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .unwrap();
    let task_handle = TaskHandle::new();

    let context = DriverContext {
        storage_handle,
        net_handle: Some(net_handle.clone()),
        graph_handle: None,
        task_handle: Some(task_handle),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
        blob_handle: None,
    };

    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let realm_config = CreateRealmConfig {
        actor: Actor {
            node_id,
            user_id,
            realm_id,
        },
        realm_description: "A realm description".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    let realm_operation = CreateRealmOperation::new(realm_config.clone());
    let (_realm, _realm_auth_doc) = drive(realm_operation, &context).await.unwrap();
    drive(
        ClaimInitialOperation::new(ClaimInitialInput {
            actor: realm_config.actor.clone(),
        }),
        &context,
    )
    .await
    .unwrap();

    let add_role_input = RealmRoleConfig {
        actor: Actor {
            node_id,
            user_id,
            realm_id,
        },
        realm_id,
        role: Role {
            role_id: Ulid::generate(),
            name: "test_role".to_string(),
            permissions: HashMap::from([(
                format!("{}/admin/create_group/*", realm_id),
                Permission::WRITE,
            )]),
            assigned_users: HashSet::from([user_id]),
        },
    };

    let add_role_operation = RealmRoleOperation::new(add_role_input.clone());
    let auth_doc = drive(add_role_operation, &context).await.unwrap();

    assert_eq!(
        auth_doc.roles.get(&add_role_input.role.role_id).unwrap(),
        &add_role_input.role
    );

    net_handle.shutdown().await;
}
