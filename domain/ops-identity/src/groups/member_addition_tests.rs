//! Tests adding group members: commit retries, seeded roles, conflicts and notifications.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{
    AdminAttributeVersion, AdminConflict, AdminConflictValue, AdminDocumentState,
};
use aruna_core::storage_entries::reducer_conflict_key;
use aruna_core::structs::execution::notification::NotificationRecord;
use aruna_core::structs::identity::auth::{Actor, Permission, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

use crate::groups::add_member::{
    AddUserError, AddUserInput, AddUserOperation, MemberAddition, Step,
};
use crate::groups::create_group::{CreateGroupConfig, CreateGroupOperation};
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_runner::driver::{DriverContext, drive};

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
    format!("group.roles.{role_id}.assigned_users.{user_id}")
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

fn assignment_conflict_state(
    group_id: Ulid,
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
        target: AdminDocumentTarget::Group { group_id },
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
            format!("group.roles.{role_id}"),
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

fn role_conflict_state(group_id: Ulid, role_id: RoleId) -> AdminDocumentState {
    let path = format!("group.roles.{role_id}");
    AdminDocumentState {
        target: AdminDocumentTarget::Group { group_id },
        clock: AdminDocumentClock::default(),
        applied_event_ids: BTreeSet::new(),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::from([(
            path.clone(),
            AdminConflict {
                path,
                values: vec![
                    AdminConflictValue {
                        value: Some(role_id.to_string()),
                        dot: dot(21),
                    },
                    AdminConflictValue {
                        value: None,
                        dot: dot(22),
                    },
                ],
            },
        )]),
        user_name: None,
        user_subject_ids: BTreeMap::new(),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    }
}

#[test]
fn rejects_nil_member() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let role_id = Ulid::from_bytes([4u8; 16]);
    let actor = Actor {
        node_id: node(5),
        user_id: owner_id,
        realm_id,
    };
    let mut operation = AddUserOperation::new(AddUserInput {
        actor,
        group_id,
        user_id: UserId::nil(realm_id),
        role_ids: HashSet::from([role_id]),
    });

    assert_eq!(operation.first(), Err(AddUserError::InvalidUserId));
}

#[test]
fn retries_commit_conflict() {
    // A lost commit reruns the whole addition, rereading every row, up to the retry bound.
    let conflict = AddUserError::from(IoError::Conflict);
    assert!(MemberAddition::is_conflict(&conflict));
    assert_eq!(
        MemberAddition::conflict_retries(),
        u32::from(crate::groups::CONFLICT_RETRIES)
    );
}

#[test]
fn seeds_missing_role() {
    let realm_id = RealmId::from_bytes([12u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([13u8; 16]), realm_id);
    let assigned_user_id = UserId::local(Ulid::from_bytes([14u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([15u8; 16]);
    let role_id = Ulid::from_bytes([16u8; 16]);
    let actor = Actor {
        node_id: node(17),
        user_id: owner_id,
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "user".to_string(),
                permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
    };
    let input = AddUserInput {
        actor: actor.clone(),
        group_id,
        user_id: assigned_user_id,
        role_ids: HashSet::from([role_id]),
    };
    let target = AdminDocumentTarget::Group { group_id };
    let mut operation = MemberAddition::new(input);

    let document = Some(auth_doc.to_bytes(&actor).unwrap().into());
    let turn = operation.emit_auth_write([document, None, None], &Default::default());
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
            .all(|record| { record.target == (DocumentTarget::GroupAuthorization { group_id }) })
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
        AdminDocumentOperation::GroupRoleAdded { role_id: event_role_id }
            if *event_role_id == role_id
    ));
    assert_eq!(events[1].target, target);
    assert_eq!(events[1].origin_seq, 2);
    assert_eq!(events[1].observed.sequence_for(&actor.node_id), 1);
    assert!(matches!(
        &events[1].op,
        AdminDocumentOperation::GroupAssignmentAdded {
            role_id: event_role_id,
            user_id: event_user_id,
        } if *event_role_id == role_id && *event_user_id == assigned_user_id
    ));
}

#[test]
fn writes_reducer_conflicts() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let assigned_user_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let conflict_user_id = UserId::local(Ulid::from_bytes([5u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([6u8; 16]);
    let role_id = Ulid::from_bytes([7u8; 16]);
    let actor = Actor {
        node_id: node(8),
        user_id: owner_id,
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "user".to_string(),
                permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
    };
    let previous_state =
        assignment_conflict_state(group_id, role_id, assigned_user_id, conflict_user_id);
    let input = AddUserInput {
        actor: actor.clone(),
        group_id,
        user_id: assigned_user_id,
        role_ids: HashSet::from([role_id]),
    };
    let target = AdminDocumentTarget::Group { group_id };
    let document_target = DocumentTarget::GroupAuthorization { group_id };
    let mut realm_config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    realm_config.seed_default_placement();
    for seed in 20..24u8 {
        realm_config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    let expected_placement = aruna_core::placement::target_placement_ref(
        &realm_config,
        &document_target,
        Default::default(),
    );
    assert_ne!(expected_placement, PlacementRef::NIL);
    let mut operation = MemberAddition::new(input);
    assert_eq!(operation.transaction(), TransactionMode::Write);

    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 5));
    let turn = operation.next(IoResult::Values(vec![
        Some(auth_doc.to_bytes(&actor).unwrap().into()),
        Some(postcard::to_allocvec(&previous_state).unwrap().into()),
        Some(realm_config.to_bytes(&actor).unwrap().into()),
        None,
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
                GroupAuthorizationDocument::from_bytes(auth_write.2.as_ref()).unwrap(),
                postcard::from_bytes::<AdminDocumentState>(reducer_state_write.2.as_ref()).unwrap(),
                outbox_records,
            )
        }
        other => panic!("unexpected write call: {other:?}"),
    };
    assert_eq!(outbox_records.len(), 1);
    assert_eq!(outbox_records[0].target, document_target);
    assert_eq!(outbox_records[0].placement, expected_placement);
    assert!(matches!(
        &outbox_records[0].event,
        DocumentOutboxEvent::AdminOperation { event, .. }
            if event.target == target
                && matches!(
                    &event.op,
                    AdminDocumentOperation::GroupAssignmentAdded {
                        role_id: event_role_id,
                        user_id: event_user_id,
                    } if *event_role_id == role_id && *event_user_id == assigned_user_id
                )
    ));
    assert!(
        updated_auth_doc
            .roles
            .get(&role_id)
            .unwrap()
            .assigned_users
            .contains(&assigned_user_id)
    );
    assert_eq!(
        reducer_state.materialized_group_assignments(),
        BTreeMap::from([(role_id, BTreeSet::from([assigned_user_id]))])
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
    // A realm without a candidate map has no fence to read, so the write ends here.
    assert!(matches!(
        operation.next(IoResult::Done),
        Ok(Next::Done((_, true, true)))
    ));

    // With admin events queued, the drain wake and the new member's notice follow.
    let mut checked = AddUserOperation::new(operation.input.clone());
    checked.step = Step::Write;
    let written = ChildOutcome::new(Ok::<_, AddUserError>(Some((updated_auth_doc, true, true))));
    let Ok(Next::Then { calls, .. }) = checked.next(IoResult::Child(written)) else {
        panic!("expected the document with the calls after the write");
    };
    assert!(matches!(
        calls.as_slice(),
        [IoCall::Effect(_), IoCall::Child(_)]
    ));
}

#[test]
fn conflict_skips_notification() {
    let realm_id = RealmId::from_bytes([31u8; 32]);
    let actor = Actor {
        node_id: node(32),
        user_id: UserId::local(Ulid::from_bytes([33u8; 16]), realm_id),
        realm_id,
    };
    let member_id = UserId::local(Ulid::from_bytes([34u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([35u8; 16]);
    let role_id = Ulid::from_bytes([36u8; 16]);
    let auth_doc = seeded_user_role(group_id, role_id);
    let reducer_state = role_conflict_state(group_id, role_id);
    let input = AddUserInput {
        actor: actor.clone(),
        group_id,
        user_id: member_id,
        role_ids: HashSet::from([role_id]),
    };
    let mut operation = MemberAddition::new(input.clone());
    let documents = [
        Some(auth_doc.to_bytes(&actor).unwrap().into()),
        Some(postcard::to_allocvec(&reducer_state).unwrap().into()),
        None,
    ];
    let turn = operation.emit_auth_write(documents, &Default::default());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Done((result, outbox, newly_added))) = operation.next(IoResult::Done) else {
        panic!("expected the written document");
    };
    assert!(!newly_added);
    assert!(!result.roles[&role_id].assigned_users.contains(&member_id));

    // A user who is no new member gets no notice; only the drain wake follows.
    let mut checked = AddUserOperation::new(input);
    checked.step = Step::Write;
    let written = ChildOutcome::new(Ok::<_, AddUserError>(Some((result, outbox, newly_added))));
    let Ok(Next::Then { calls, .. }) = checked.next(IoResult::Child(written)) else {
        panic!("expected the drain wake after the write");
    };
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[test]
fn deny_assignment_marks() {
    let realm_id = RealmId::from_bytes([41u8; 32]);
    let actor = Actor {
        node_id: node(42),
        user_id: UserId::local(Ulid::from_bytes([43u8; 16]), realm_id),
        realm_id,
    };
    let member_id = UserId::local(Ulid::from_bytes([44u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([45u8; 16]);
    let role_id = Ulid::from_bytes([46u8; 16]);
    let mut auth_doc = seeded_user_role(group_id, role_id);
    let role = auth_doc.roles.get_mut(&role_id).unwrap();
    role.permissions
        .insert("/test".to_string(), Permission::DENY);
    let mut operation = MemberAddition::new(AddUserInput {
        actor: actor.clone(),
        group_id,
        user_id: member_id,
        role_ids: HashSet::from([role_id]),
    });
    let doc = Some(auth_doc.to_bytes(&actor).unwrap().into());
    let written = operation.emit_auth_write([doc, None, None], &Default::default());
    written.unwrap();

    // The existing DENY role's assignment marks epochs due inside its transaction.
    assert!(matches!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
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
        realm_description: "Test realm".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    let realm_operation = CreateRealmOperation::new(realm_config);
    let _ = drive(realm_operation, &context).await.unwrap();

    let group_config = CreateGroupConfig {
        actor: Actor {
            node_id,
            user_id,
            realm_id,
        },
        display_name: "Test group".to_string(),
        owner_cap: None,
    };
    let group_operation = CreateGroupOperation::new(group_config.clone());
    let (group, auth_doc) = drive(group_operation, &context).await.unwrap();

    let reader_writer_roles = auth_doc
        .roles
        .iter()
        .filter_map(|(k, v)| if v.name == "user" { Some(*k) } else { None })
        .collect();

    let add_user_input = AddUserInput {
        actor: Actor {
            node_id,
            user_id,
            realm_id,
        },
        group_id: group.group_id,
        user_id: UserId::local(Ulid::generate(), realm_id),
        role_ids: reader_writer_roles,
    };

    let add_user_operation = AddUserOperation::new(add_user_input.clone());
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
            .find(|(_, v)| v.name == "user")
            .unwrap()
            .1
            .assigned_users
            .contains(&add_user_input.user_id)
    );

    net_handle.shutdown().await;
}

async fn add_context() -> (DriverContext, NetHandle, TempDir) {
    let random_path = tempdir().unwrap();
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
    let context = DriverContext {
        storage_handle,
        net_handle: Some(net_handle.clone()),
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
        blob_handle: None,
    };
    (context, net_handle, random_path)
}

async fn setup_group(context: &DriverContext) -> (Actor, Group, GroupAuthorizationDocument) {
    crate::tests::groups::setup_group(context).await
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

fn seeded_user_role(group_id: Ulid, role_id: Ulid) -> GroupAuthorizationDocument {
    GroupAuthorizationDocument {
        group_id,
        policies: Vec::new(),
        roles: HashMap::from([(
            role_id,
            Role {
                role_id,
                name: "user".to_string(),
                permissions: HashMap::from([("/test".to_string(), Permission::READ)]),
                assigned_users: HashSet::new(),
            },
        )]),
    }
}

#[tokio::test]
async fn emits_membership_notifications() {
    let (context, net_handle, _tmp) = add_context().await;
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
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: named_role_ids(&auth_doc, "user"),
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

    net_handle.shutdown().await;
}

/// The calls after the write of a new member `user_id`, added by the actor seeded with 13.
fn calls_after_write(user_seed: u8) -> Vec<IoCall> {
    let realm_id = RealmId::from_bytes([12u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([user_seed; 16]), realm_id);
    let group_id = Ulid::from_bytes([15u8; 16]);
    let role_id = Ulid::from_bytes([16u8; 16]);
    let actor = Actor {
        node_id: node(17),
        user_id: UserId::local(Ulid::from_bytes([13u8; 16]), realm_id),
        realm_id,
    };
    let mut auth_doc = seeded_user_role(group_id, role_id);
    let role = auth_doc.roles.get_mut(&role_id).unwrap();
    role.assigned_users.insert(user_id);
    let mut operation = AddUserOperation::new(AddUserInput {
        actor,
        group_id,
        user_id,
        role_ids: HashSet::from([role_id]),
    });
    operation.step = Step::Write;
    let written = ChildOutcome::new(Ok::<_, AddUserError>(Some((auth_doc, true, true))));
    match operation.next(IoResult::Child(written)) {
        Ok(Next::Then { output, calls }) => {
            assert!(output.roles[&role_id].assigned_users.contains(&user_id));
            calls
        }
        other => panic!("expected the document with calls after it, got {other:?}"),
    }
}

#[test]
fn notice_after_drain() {
    // The notice runs after the commit like the drain wake, so its failure never fails the
    // addition; an actor adding themselves gets no notice.
    assert!(matches!(
        calls_after_write(14).as_slice(),
        [IoCall::Effect(_), IoCall::Child(_)]
    ));
    assert!(matches!(
        calls_after_write(13).as_slice(),
        [IoCall::Effect(_)]
    ));
}

#[tokio::test]
async fn existing_member_silent() {
    let (context, net_handle, _tmp) = add_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;
    let member = UserId::local(Ulid::generate(), actor.realm_id);

    drive(
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: named_role_ids(&auth_doc, "user"),
        }),
        &context,
    )
    .await
    .unwrap();
    let after_first = read_notification_outbox(&context).await;
    assert_eq!(after_first.len(), 1);
    assert_eq!(after_first[0].recipient, member);

    drive(
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: named_role_ids(&auth_doc, "user"),
        }),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(read_notification_outbox(&context).await.len(), 1);

    drive(
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: named_role_ids(&auth_doc, "viewer"),
        }),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(read_notification_outbox(&context).await.len(), 1);

    net_handle.shutdown().await;
}
