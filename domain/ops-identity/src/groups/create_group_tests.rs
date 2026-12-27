//! Tests group creation: commit retries, fences, the reducer outbox and the group cap.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::groups::create_group::{
    CreateGroupConfig, CreateGroupError, CreateGroupOperation, GroupCreate,
};
use aruna_core::admin_documents::{
    AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use std::collections::{BTreeSet, HashSet};
use ulid::Ulid;

fn actor(realm_id: RealmId, node_seed: u8, user_seed: u8) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[node_seed; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([user_seed; 16]), realm_id),
        realm_id,
    }
}

fn config(actor: Actor) -> CreateGroupConfig {
    CreateGroupConfig {
        actor,
        display_name: "Test group".to_string(),
        owner_cap: None,
    }
}

fn write_values<'a>(writes: &'a [(KeySpace, Key, Value)], keyspace: &str) -> Vec<&'a Value> {
    writes
        .iter()
        .filter(|(candidate, _, _)| *candidate == keyspace)
        .map(|(_, _, value)| value)
        .collect()
}

#[test]
fn retries_commit_conflict() {
    // A background writer's conflict reruns the whole write; only an exhausted budget surfaces
    // the conflict to the caller.
    let conflict = CreateGroupError::from(IoError::Conflict);
    assert!(GroupCreate::is_conflict(&conflict));
    assert_eq!(
        GroupCreate::conflict_retries(),
        super::CONFLICT_RETRIES as u32
    );
    let write = GroupCreate::new(config(actor(RealmId([3; 32]), 1, 2)));
    assert_eq!(write.transaction(), TransactionMode::Write);
}

// Other nodes would refuse the group, and it could not be deleted.
#[test]
fn foreign_owner_refused() {
    let mut foreign = actor(RealmId([3; 32]), 1, 2);
    foreign.user_id = UserId::local(foreign.user_id.user_ulid, RealmId([4; 32]));
    let mut create = CreateGroupOperation::new(config(foreign));
    assert_eq!(create.first().err(), Some(CreateGroupError::ForeignOwner));
}

/// A realm whose buckets are activated at generation one, so a create
/// resolves a generation and takes the group bucket's fence.
fn activated_config(actor: &Actor) -> aruna_core::structs::identity::realm::RealmConfigDocument {
    crate::tests::groups::activated_config(actor)
}

/// Runs a create to the bucket fence read and answers it with `closed`.
fn step_to_fence(
    write: &mut GroupCreate,
    actor: &Actor,
    closed: Option<u64>,
) -> Result<Next<(Group, GroupAuthorizationDocument)>, CreateGroupError> {
    let config = activated_config(actor);
    write.first().unwrap();
    let config = Some(config.to_bytes(actor).unwrap().into());
    let stored = IoResult::Values(vec![config, None, None]);
    assert!(matches!(
        write.next(stored),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Ok(Next::Call(IoCall::Read(reads))) = write.next(IoResult::Done) else {
        panic!("the transaction reads the bucket fence");
    };
    let values = reads
        .iter()
        .map(|_| closed.map(|generation| Value::from(generation.to_be_bytes().to_vec())))
        .collect();
    write.next(IoResult::Values(values))
}

#[test]
fn create_takes_fence() {
    // An admitted create stamps the generation it resolved at onto every
    // admin row, so the drain can bound the predecessor set.
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = actor(realm_id, 3, 4);
    let mut write = GroupCreate::new(config(actor.clone()));

    let finished = step_to_fence(&mut write, &actor, None);
    assert!(matches!(finished, Ok(Next::Then { .. })));
    let writes = write.reducer_seed_writes().unwrap();
    let records = write_values(&writes, SYNC_OUTBOX_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes::<DocumentOutboxRecord>(value.as_ref()).unwrap())
        .collect::<Vec<_>>();
    assert!(!records.is_empty(), "an admitted create publishes");
    for record in records {
        assert_eq!(record.generation, 1, "row for {:?}", record.placement);
    }
}

#[test]
fn fence_rejects_create() {
    // The departing holder closed generation one: the create must not
    // commit a row the drained bucket can no longer publish.
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = actor(realm_id, 3, 4);
    let mut write = GroupCreate::new(config(actor.clone()));

    let fenced = step_to_fence(&mut write, &actor, Some(1));
    assert_eq!(fenced.err(), Some(CreateGroupError::PlacementFenced));
}

#[test]
fn seeds_reducer_outbox() {
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = actor(realm_id, 3, 4);
    let mut write = GroupCreate::new(config(actor.clone()));
    let writes = write.writes().unwrap();
    let group = write.group.clone().unwrap();
    let auth_doc = write.auth_doc.clone().unwrap();
    let stored_group =
        Group::from_bytes(write_values(&writes, GROUP_KEYSPACE)[0].as_ref()).unwrap();
    assert_eq!(
        stored_group.roles,
        auth_doc.roles.keys().copied().collect::<HashSet<_>>()
    );
    assert!(!stored_group.roles.is_empty());

    let target = AdminDocumentTarget::Group {
        group_id: group.group_id,
    };
    let reducer_state = postcard::from_bytes::<AdminDocumentState>(
        write_values(&writes, DOCUMENT_STATE_KEYSPACE)[0].as_ref(),
    )
    .unwrap();
    let outbox_records = write_values(&writes, SYNC_OUTBOX_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes::<DocumentOutboxRecord>(value.as_ref()).unwrap())
        .collect::<Vec<_>>();
    let stored_auth =
        GroupAuthorizationDocument::from_bytes(write_values(&writes, AUTH_KEYSPACE)[0].as_ref())
            .unwrap();

    assert_eq!(stored_auth, auth_doc);
    assert_eq!(reducer_state.target, target);
    assert_eq!(
        reducer_state.materialized_group_roles(),
        auth_doc.roles.keys().copied().collect::<BTreeSet<_>>()
    );
    assert_eq!(
        reducer_state.materialized_group_name().as_deref(),
        Some(group.display_name.as_str())
    );
    assert_eq!(
        reducer_state.materialized_group_realm(),
        Some(group.realm_id)
    );
    assert!(reducer_state.conflicts.is_empty());

    let admin_role = auth_doc
        .roles
        .values()
        .find(|role| role.name == "admin")
        .unwrap();
    assert!(
        reducer_state.materialized_group_assignments()[&admin_role.role_id]
            .contains(&actor.user_id)
    );
    assert_eq!(
        reducer_state.group_location(),
        Some(
            aruna_core::structs::storage::dataset_location::DatasetLocation::group_default(
                group.group_id
            )
        )
    );

    // Creation, the default dataset location, each role and the admin assignment.
    assert_eq!(outbox_records.len(), auth_doc.roles.len() + 3);
    assert!(outbox_records.iter().all(|record| {
        record.target
            == (DocumentTarget::GroupAuthorization {
                group_id: group.group_id,
            })
    }));
    // create_group originates the group authorization document, so every
    // outbox record it writes is allowed to mint the topic genesis.
    assert!(outbox_records.iter().all(|record| record.allow_genesis));
    let events = outbox_records
        .iter()
        .map(|record| match &record.event {
            DocumentOutboxEvent::AdminOperation { event, .. } => event.as_ref(),
            other => panic!("unexpected outbox event: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        &events.first().unwrap().op,
        AdminDocumentOperation::GroupCreated {
            realm_id,
            display_name,
            owner,
        } if *realm_id == group.realm_id
            && display_name == &group.display_name
            && *owner == group.owner
    ));
    assert!(matches!(
        &events[1].op,
        AdminDocumentOperation::GroupLocationSet { location: Some(_) }
    ));
    let role_names = events[2..=auth_doc.roles.len() + 1]
        .iter()
        .map(|event| match &event.op {
            AdminDocumentOperation::GroupRoleCreated { role } => role.name.as_str(),
            other => panic!("unexpected role seed event: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(role_names, vec!["admin", "user", "viewer"]);
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.target, target);
        assert_eq!(event.origin_seq, index as u64 + 1);
        assert_eq!(event.observed.sequence_for(actor.node_id), index as u64);
    }
    assert!(matches!(
        &events.last().unwrap().op,
        AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id }
            if *role_id == admin_role.role_id && *user_id == actor.user_id
    ));
    assert!(
        events[2..=auth_doc.roles.len() + 1]
            .iter()
            .all(|event| matches!(
                &event.op,
                AdminDocumentOperation::GroupRoleCreated { role }
                    if auth_doc.roles.get(&role.role_id).is_some_and(|source| {
                        role == &AdminRoleDefinition::from(source)
                    })
            ))
    );
}

#[test]
fn schedule_finishes() {
    // Without a realm config nothing is fenced: the write commits and wakes the drain.
    let realm_id = RealmId::from_bytes([5; 32]);
    let mut write = GroupCreate::new(config(actor(realm_id, 6, 7)));
    write.first().unwrap();
    write.next(IoResult::Values(vec![None; 3])).unwrap();
    let Ok(Next::Then { output, calls }) = write.next(IoResult::Done) else {
        panic!("expected the group with the drain wake");
    };
    assert_eq!(output.0.display_name, "Test group");
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[tokio::test]
pub async fn test_group_creation() {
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
        blob_handle: None,
        net_handle: Some(net_handle.clone()),
        graph_handle: None,
        task_handle: Some(task_handle),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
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
    let result = drive(group_operation, &context).await.unwrap();
    assert_eq!(result.0.display_name, group_config.display_name);
    assert_eq!(result.0.realm_id, group_config.actor.realm_id);
    assert_eq!(
        result.0.roles,
        result.1.roles.keys().copied().collect::<HashSet<_>>()
    );
    assert_eq!(result.0.roles.len(), 3);
    assert!(
        result
            .0
            .roles
            .iter()
            .all(|r| result.1.roles.iter().any(|(id, _)| id == r))
    );
    assert!(result.1.roles.iter().any(|(_id, role)| {
        role.name == "admin"
            && role
                .assigned_users
                .iter()
                .any(|user| user == &group_config.actor.user_id)
    }));
    assert!(
        result
            .1
            .roles
            .iter()
            .any(|(_id, role)| { role.name == "user" })
    );
    assert!(
        result
            .1
            .roles
            .iter()
            .any(|(_id, role)| { role.name == "viewer" })
    );

    net_handle.shutdown().await;
}

#[tokio::test]
pub async fn owner_cap_blocks() {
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
        blob_handle: None,
        net_handle: Some(net_handle.clone()),
        graph_handle: None,
        task_handle: Some(task_handle),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };

    let capped = |name: &str| CreateGroupConfig {
        actor: actor.clone(),
        display_name: name.to_string(),
        owner_cap: Some(1),
    };

    drive(CreateGroupOperation::new(capped("first")), &context)
        .await
        .unwrap();
    let second = drive(CreateGroupOperation::new(capped("second")), &context).await;
    assert!(matches!(
        second,
        Err(crate::groups::create_group::CreateGroupError::GroupLimitReached { limit: 1 })
    ));

    // Uncapped (realm admin) creation still works past the limit.
    drive(
        CreateGroupOperation::new(CreateGroupConfig {
            actor: actor.clone(),
            display_name: "third".to_string(),
            owner_cap: None,
        }),
        &context,
    )
    .await
    .unwrap();

    net_handle.shutdown().await;
}

#[test]
fn zero_cap_rejects() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([0u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([2u8; 16]), realm_id),
        realm_id,
    };
    let mut create = GroupCreate::new(CreateGroupConfig {
        actor,
        display_name: "blocked".to_string(),
        owner_cap: Some(0),
    });
    assert!(matches!(create.first(), Ok(Next::Call(IoCall::Read(_)))));
    let result = create.next(IoResult::Values(vec![None; 3]));
    assert!(matches!(
        result,
        Err(CreateGroupError::GroupLimitReached { limit: 0 })
    ));
}
