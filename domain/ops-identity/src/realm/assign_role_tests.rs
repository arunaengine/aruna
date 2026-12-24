//! Tests realm role assignment: nil assignees, seeded roles and atomic writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::realm::assign_role::{
    AssignRolesError, AssignRolesInput, AssignRolesOperation, RoleWrite,
};
use crate::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::reducer::{AdminAttributeVersion, AdminConflict, AdminDocumentState};
use aruna_core::storage_entries::reducer_conflict_key;
use aruna_core::structs::identity::auth::{Actor, Permission, Role};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use ulid::Ulid;

fn node(seed: u8) -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn dot(seed: u8) -> AdminDocumentDot {
    AdminDocumentDot {
        event_id: Ulid::from_bytes([seed; 16]),
        origin_node_id: node(seed),
        origin_seq: u64::from(seed),
    }
}

fn assignment_path(role_id: RoleId, user_id: UserId) -> String {
    format!("realm.roles.{role_id}.assigned_users.{user_id}")
}

fn assignment_conflict(
    role_id: RoleId,
    user_id: UserId,
    add_seed: u8,
    remove_seed: u8,
) -> AdminConflict {
    let path = assignment_path(role_id, user_id);
    crate::tests::groups::assignment_conflict(path, user_id, add_seed, remove_seed)
}

fn conflicted_reducer_state(
    realm_id: RealmId,
    role_id: RoleId,
    assigned_user_id: UserId,
    conflict_user_id: UserId,
) -> AdminDocumentState {
    let role_dot = dot(3);
    let mut clock = AdminDocumentClock::default();
    for dot in [role_dot, dot(11), dot(12), dot(13), dot(14)] {
        clock.advance(dot.origin_node_id, dot.origin_seq);
    }

    AdminDocumentState {
        target: AdminDocumentTarget::Realm { realm_id },
        clock,
        applied_event_ids: BTreeSet::new(),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::from([
            (
                assignment_path(role_id, assigned_user_id),
                assignment_conflict(role_id, assigned_user_id, 11, 12),
            ),
            (
                assignment_path(role_id, conflict_user_id),
                assignment_conflict(role_id, conflict_user_id, 13, 14),
            ),
        ]),
        user_name: None,
        user_subject_ids: BTreeMap::from([(
            format!("realm.roles.{role_id}"),
            AdminAttributeVersion {
                value: Some(role_id.to_string()),
                dot: role_dot,
            },
        )]),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    }
}

#[test]
fn rejects_nil_assignee() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let role_id = Ulid::from_bytes([3u8; 16]);
    let actor = Actor {
        node_id: node(4),
        user_id: owner_id,
        realm_id,
    };
    let mut operation = AssignRolesOperation::new(AssignRolesInput {
        actor,
        realm_id,
        user_id: UserId::nil(realm_id),
        role_ids: HashSet::from([role_id]),
    });

    assert_eq!(operation.first(), Err(AssignRolesError::InvalidUserId));
}

#[test]
fn seeds_missing_role() {
    let realm_id = RealmId::from_bytes([12u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([13u8; 16]), realm_id);
    let assigned_user_id = UserId::local(Ulid::from_bytes([14u8; 16]), realm_id);
    let role_id = Ulid::from_bytes([15u8; 16]);
    let actor = Actor {
        node_id: node(16),
        user_id: owner_id,
        realm_id,
    };
    let auth_doc = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "realm_user".to_string(),
                permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
        operation_restrictions: HashMap::new(),
    };
    let input = AssignRolesInput {
        actor: actor.clone(),
        realm_id,
        user_id: assigned_user_id,
        role_ids: HashSet::from([role_id]),
    };
    let target = AdminDocumentTarget::Realm { realm_id };
    let mut operation = RoleWrite::new(input);

    let turn = operation.emit_auth_write(Some(auth_doc.to_bytes(&actor).unwrap().into()), None);
    let outbox_records: Vec<DocumentOutboxRecord> = match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes
            .iter()
            .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
            .map(|(_, _, value)| postcard::from_bytes(value).unwrap())
            .collect(),
        other => panic!("unexpected write call: {other:?}"),
    };
    assert_eq!(outbox_records.len(), 2);
    assert!(
        outbox_records
            .iter()
            .all(|record| { record.target == (DocumentTarget::RealmAuthorization { realm_id }) })
    );
    let events: Vec<_> = outbox_records
        .iter()
        .map(|record| match &record.event {
            DocumentOutboxEvent::AdminOperation { event, .. } => event.as_ref(),
            other => panic!("unexpected outbox event: {other:?}"),
        })
        .collect();
    assert_eq!(events[0].target, target);
    assert_eq!(events[0].origin_seq, 1);
    assert!(matches!(
        &events[0].op,
        AdminDocumentOperation::RealmRoleAdded { role_id: event_role_id }
            if *event_role_id == role_id
    ));
    assert_eq!(events[1].target, target);
    assert_eq!(events[1].origin_seq, 2);
    assert_eq!(events[1].observed.sequence_for(&actor.node_id), 1);
    assert!(matches!(
        &events[1].op,
        AdminDocumentOperation::RealmAssignmentAdded {
            role_id: event_role_id,
            user_id: event_user_id,
        } if *event_role_id == role_id && *event_user_id == assigned_user_id
    ));
}

#[test]
fn writes_assignment_atomically() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let assigned_user_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let conflict_user_id = UserId::local(Ulid::from_bytes([5u8; 16]), realm_id);
    let role_id = Ulid::from_bytes([6u8; 16]);
    let second_role_id = Ulid::from_bytes([7u8; 16]);
    let actor = Actor {
        node_id: node(8),
        user_id: owner_id,
        realm_id,
    };
    let auth_doc = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([
            (
                role_id,
                Role {
                    role_id,
                    name: "realm_user".to_string(),
                    permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
                    assigned_users: HashSet::new(),
                },
            ),
            (
                second_role_id,
                Role {
                    role_id: second_role_id,
                    name: "realm_reader".to_string(),
                    permissions: HashMap::from([("/other".to_string(), Permission::READ)]),
                    assigned_users: HashSet::new(),
                },
            ),
        ]),
        operation_restrictions: HashMap::new(),
    };
    let previous_state =
        conflicted_reducer_state(realm_id, role_id, assigned_user_id, conflict_user_id);
    let input = AssignRolesInput {
        actor: actor.clone(),
        realm_id,
        user_id: assigned_user_id,
        role_ids: HashSet::from([role_id, second_role_id]),
    };
    let target = AdminDocumentTarget::Realm { realm_id };
    let mut operation = RoleWrite::new(input);

    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 3));
    let turn = operation.next(IoResult::Values(vec![
        Some(auth_doc.to_bytes(&actor).unwrap().into()),
        Some(postcard::to_allocvec(&previous_state).unwrap().into()),
        None,
    ]));
    let (updated_auth_doc, reducer_state, outbox_records) = match turn {
        Ok(Next::Call(IoCall::Write(writes))) => {
            let auth_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == AUTH_KEYSPACE)
                .expect("auth doc write is included");
            let reducer_state_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == DOCUMENT_STATE_KEYSPACE)
                .expect("reducer state write is included");
            let outbox_records: Vec<DocumentOutboxRecord> = writes
                .iter()
                .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
                .map(|(_, _, value)| postcard::from_bytes(value).unwrap())
                .collect();
            let conflict_writes: Vec<_> = writes
                .iter()
                .filter(|(keyspace, _, _)| *keyspace == DOCUMENT_CONFLICT_KEYSPACE)
                .collect();
            assert_eq!(conflict_writes.len(), 1);
            let conflict: AdminConflict =
                postcard::from_bytes(conflict_writes[0].2.as_ref()).unwrap();
            assert_eq!(conflict.path, assignment_path(role_id, conflict_user_id));

            (
                RealmAuthorizationDocument::from_bytes(auth_write.2.as_ref()).unwrap(),
                postcard::from_bytes::<AdminDocumentState>(reducer_state_write.2.as_ref()).unwrap(),
                outbox_records,
            )
        }
        other => panic!("unexpected write call: {other:?}"),
    };
    assert_eq!(outbox_records.len(), 3);
    assert!(outbox_records.iter().any(|record| {
        record.target == (DocumentTarget::RealmAuthorization { realm_id })
            && matches!(
                &record.event,
                DocumentOutboxEvent::AdminOperation { event, .. }
                    if event.target == target
                        && matches!(
                            &event.op,
                            AdminDocumentOperation::RealmRoleAdded { role_id: event_role_id }
                                if *event_role_id == second_role_id
                        )
            )
    }));
    for expected_role_id in [role_id, second_role_id] {
        assert!(outbox_records.iter().any(|record| {
            record.target == (DocumentTarget::RealmAuthorization { realm_id })
                && matches!(
                    &record.event,
                    DocumentOutboxEvent::AdminOperation { event, .. }
                        if event.target == target
                            && matches!(
                                &event.op,
                                AdminDocumentOperation::RealmAssignmentAdded {
                                    role_id: event_role_id,
                                    user_id: event_user_id,
                                } if *event_role_id == expected_role_id
                                    && *event_user_id == assigned_user_id
                            )
                )
        }));
    }
    assert!(
        updated_auth_doc
            .roles
            .get(&role_id)
            .unwrap()
            .assigned_users
            .contains(&assigned_user_id)
    );
    assert!(
        updated_auth_doc
            .roles
            .get(&second_role_id)
            .unwrap()
            .assigned_users
            .contains(&assigned_user_id)
    );
    assert_eq!(
        reducer_state.materialized_realm_assignments(),
        BTreeMap::from([
            (role_id, BTreeSet::from([assigned_user_id])),
            (second_role_id, BTreeSet::from([assigned_user_id])),
        ])
    );
    assert!(
        !reducer_state
            .conflicts
            .contains_key(&assignment_path(role_id, assigned_user_id))
    );
    assert!(
        reducer_state
            .conflicts
            .contains_key(&assignment_path(role_id, conflict_user_id))
    );

    let deletes = vec![(
        DOCUMENT_CONFLICT_KEYSPACE,
        reducer_conflict_key(&target, &assignment_path(role_id, assigned_user_id)),
    )];
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(deletes)))
    );
    // The assignment narrows nothing, so it ends without epoch marks and with the outbox.
    let Ok(Next::Done((document, outbox))) = operation.next(IoResult::Done) else {
        panic!("expected the written document");
    };
    assert_eq!(document, updated_auth_doc);
    assert!(outbox);
}

#[tokio::test]
pub async fn test_add_user() {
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
    let (_realm, realm_auth_doc) = drive(realm_operation, &context).await.unwrap();
    drive(
        ClaimInitialOperation::new(ClaimInitialInput {
            actor: realm_config.actor.clone(),
        }),
        &context,
    )
    .await
    .unwrap();

    let admin_role = realm_auth_doc
        .roles
        .iter()
        .filter_map(|(id, r)| {
            if r.name == "realm_admin" {
                Some(*id)
            } else {
                None
            }
        })
        .collect();

    let add_user_input = AssignRolesInput {
        actor: Actor {
            node_id,
            user_id,
            realm_id,
        },
        realm_id,
        user_id: UserId::local(Ulid::generate(), realm_id),
        role_ids: admin_role,
    };

    let add_user_operation = AssignRolesOperation::new(add_user_input.clone());
    let auth_doc = drive(add_user_operation, &context).await.unwrap();

    assert!(
        auth_doc
            .roles
            .iter()
            .any(|(_, role)| role.assigned_users.contains(&add_user_input.user_id))
    );

    assert!(
        auth_doc
            .roles
            .iter()
            .find(|(_, v)| v.name == "realm_admin")
            .unwrap()
            .1
            .assigned_users
            .contains(&add_user_input.user_id)
    );

    net_handle.shutdown().await;
}
