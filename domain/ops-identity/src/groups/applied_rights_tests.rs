//! Tests what a received change of rights finds: the rights of its author may have changed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::document::{
    BatchEvent, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget,
};
use aruna_core::document_apply::batch::{ApplyBatchOperation, BatchOutcome};
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, run_between, task_context, write_entries, write_value};
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

use crate::document_repository::GetConfigOperation;
use crate::groups::add_member::{AddUserInput, AddUserOperation};
use crate::groups::add_role::{AddRoleConfig, AddRoleOperation};
use crate::groups::join_request::{GroupJoinInput, GroupJoinOperation, JoinAction};
use crate::groups::remove_member::{RemoveFromInput, RemoveFromOperation};
use crate::groups::remove_role::{RemoveGroupConfig, RemoveGroupOperation};
use crate::groups::set_policies::{SetGroupConfig, SetGroupOperation};
use crate::groups::update_group::{GroupChange, UpdateGroupConfig, UpdateGroupOperation};
use crate::realm::add_role::{RealmRoleConfig, RealmRoleOperation};
use crate::realm::assign_role::{AssignRolesInput, AssignRolesOperation};
use crate::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use crate::realm::set_admin::{SetAdminConfig, SetAdminOperation};
use crate::sync::outbox::record::new_identified_record;

/// The keys of the two nodes; the fixtures of a realm use the first one.
fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

async fn copy_of(context: &DriverContext) -> Arc<DriverContext> {
    let storage = MemoryStorage::open();
    let rows = MemoryStorage::rows(&context.storage_handle);
    let rows = rows
        .into_iter()
        .map(|((space, key), value)| (space, key, value));
    write_entries(&storage, rows.collect()).await;
    task_context(storage)
}

/// A realm with two management nodes and a group of its first user.
async fn two_nodes() -> (Arc<DriverContext>, Actor, Actor, GroupId, Ulid) {
    let base = task_context(MemoryStorage::open());
    let (first, group, document) = crate::tests::groups::setup_group(&base).await;
    let realm_id = first.realm_id;
    let config = drive(GetConfigOperation::new(realm_id), &base).await;
    let mut config: RealmConfigDocument = config.unwrap();
    config.ensure_node(secret(2).public(), RealmNodeKind::Management);
    let bytes = config.to_bytes(&first).unwrap();
    let key = realm_id.as_bytes().to_vec();
    write_value(&base.storage_handle, REALM_CONFIG_KEYSPACE, key, bytes).await;
    let second = Actor {
        node_id: secret(2).public(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let admin = (document.roles.values()).find(|role| role.name == "admin");
    let role_id = admin.unwrap().role_id;
    (base, first, second, group.group_id, role_id)
}

async fn assigned(
    context: &DriverContext,
    target: DocumentTarget,
    decode: impl Fn(&[u8]) -> Vec<Role>,
    name: &str,
) -> BTreeSet<UserId> {
    let key = target.storage_key().to_vec();
    let stored = read_value(&context.storage_handle, target.storage_keyspace(), key).await;
    let roles = decode(&stored.unwrap()).into_iter();
    let roles = roles.filter(|role| role.name == name);
    roles.flat_map(|role| role.assigned_users).collect()
}

async fn group_admins(context: &DriverContext, group_id: GroupId) -> BTreeSet<UserId> {
    let decode = |bytes: &[u8]| {
        let document = GroupAuthorizationDocument::from_bytes(bytes).unwrap();
        document.roles.into_values().collect()
    };
    let target = DocumentTarget::GroupAuthorization { group_id };
    assigned(context, target, decode, "admin").await
}

async fn realm_admins(context: &DriverContext, realm_id: RealmId) -> BTreeSet<UserId> {
    let decode = |bytes: &[u8]| {
        let document = RealmAuthorizationDocument::from_bytes(bytes).unwrap();
        document.roles.into_values().collect()
    };
    let target = DocumentTarget::RealmAuthorization { realm_id };
    assigned(context, target, decode, "realm_admin").await
}

fn remove(actor: &Actor, group_id: GroupId, user_id: UserId) -> RemoveFromOperation {
    RemoveFromOperation::new(RemoveFromInput {
        actor: actor.clone(),
        group_id,
        user_id,
        role_ids: None,
    })
}

fn set_admin(actor: &Actor, user_id: UserId, admin: bool) -> SetAdminOperation {
    SetAdminOperation::new(SetAdminConfig {
        actor: actor.clone(),
        auth_context: AuthContext::from(actor),
        user_id,
        admin,
    })
}

/// The changes `context` queued for other nodes since it was copied from `base`.
fn sent(base: &DriverContext, context: &DriverContext) -> Vec<DocumentOutboxRecord> {
    let known = MemoryStorage::rows(&base.storage_handle);
    let rows = MemoryStorage::rows(&context.storage_handle).into_iter();
    let rows = rows.filter(|((space, _), _)| *space == SYNC_OUTBOX_KEYSPACE);
    (rows.filter(|(row, _)| !known.contains_key(row)))
        .map(|(_, value)| postcard::from_bytes(&value).unwrap())
        .collect()
}

/// The batch in which another node receives `records` of the node with the key `seed`.
fn batch(realm_id: RealmId, records: &[DocumentOutboxRecord], seed: u8) -> ApplyBatchOperation {
    let key = secret(seed);
    let peer = irokle::PeerId::from_bytes(*key.public().as_bytes());
    let topic_of =
        |record: &DocumentOutboxRecord| (record.target).sync_topic_id(realm_id, &record.placement);
    let topic = topic_of(&records[0]);
    let events = records.iter().enumerate().map(|(index, record)| {
        assert_eq!(topic_of(record), topic);
        let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
            panic!("a change of rights is an admin operation");
        };
        let placement = record.placement.clone();
        let origin_signature = key.sign(&event.signing_bytes(&placement).unwrap());
        BatchEvent {
            event: DocumentEvent::AdminOperation {
                target: record.target.clone(),
                event: event.clone(),
                placement,
                origin_signature,
            },
            actor: irokle::actor_id_for(topic, peer),
            actor_seq: index as u64 + 1,
            position: 0,
            publisher_allowed: true,
        }
    });
    ApplyBatchOperation::new(topic, realm_id, events.collect(), Vec::new())
}

async fn receive(context: &DriverContext, batch: ApplyBatchOperation) -> BatchOutcome {
    drive(batch, context).await.unwrap()
}

// Two admins remove each other, one here and one on another node. Whatever comes first refuses the
// other, so one admin stays.
#[tokio::test]
async fn stale_rights_refused() {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let add = AddUserInput {
        actor: first.clone(),
        group_id,
        user_id: second.user_id,
        role_ids: [role_id].into(),
    };
    drive(AddUserOperation::new(add), &base).await.unwrap();
    assert_eq!(group_admins(&base, group_id).await.len(), 2);

    // The other node removes the first admin and sends the change.
    let remote = copy_of(&base).await;
    let removal = remove(&second, group_id, first.user_id);
    drive(removal, &remote).await.unwrap();
    let records = sent(&base, &remote);
    let received = copy_of(&base).await;
    let applied = receive(&received, batch(first.realm_id, &records, 2)).await;
    assert!(applied.rejections.is_empty(), "{:?}", applied.rejections);
    let left = group_admins(&received, group_id).await;
    assert_eq!(left, [second.user_id].into());

    for at in 0.. {
        let context = copy_of(&base).await;
        let local = async {
            let _ = drive(remove(&first, group_id, second.user_id), &context).await;
        };
        let apply = drive(batch(first.realm_id, &records, 2), &context);
        if run_between(&context.storage_handle, at, apply, local)
            .await
            .is_none()
        {
            assert!(at > 2, "the batch checks and installs");
            return;
        }
        let left = group_admins(&context, group_id).await;
        assert_eq!(left.len(), 1, "changed at call {at}");
    }
}

// Two admins of a group who do not own it remove each other on two nodes, which then hear of each
// other. Both nodes end with the same admins, at least one.
#[tokio::test]
async fn group_removals_agree() {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let third = UserId::local(Ulid::generate(), first.realm_id);
    for user_id in [second.user_id, third] {
        let add = AddUserInput {
            actor: first.clone(),
            group_id,
            user_id,
            role_ids: [role_id].into(),
        };
        drive(AddUserOperation::new(add), &base).await.unwrap();
    }
    let removal = remove(&first, group_id, first.user_id);
    drive(removal, &base).await.unwrap();
    let here = Actor {
        user_id: third,
        ..first.clone()
    };
    let (one, two) = (copy_of(&base).await, copy_of(&base).await);
    drive(remove(&here, group_id, second.user_id), &one)
        .await
        .unwrap();
    drive(remove(&second, group_id, third), &two).await.unwrap();
    let (from_one, from_two) = (sent(&base, &one), sent(&base, &two));
    receive(&one, batch(first.realm_id, &from_two, 2)).await;
    receive(&two, batch(first.realm_id, &from_one, 1)).await;
    let left = group_admins(&one, group_id).await;
    assert_eq!(left, group_admins(&two, group_id).await);
    assert!(!left.is_empty());
}

// The same for the two administrators of a realm.
#[tokio::test]
async fn realm_removals_agree() {
    let (base, first, second, ..) = two_nodes().await;
    let realm_id = first.realm_id;
    let actor = first.clone();
    let claim = ClaimInitialOperation::new(ClaimInitialInput { actor });
    drive(claim, &base).await.unwrap();
    let add = set_admin(&first, second.user_id, true);
    drive(add, &base).await.unwrap();
    assert_eq!(realm_admins(&base, realm_id).await.len(), 2);
    let (one, two) = (copy_of(&base).await, copy_of(&base).await);
    let removal = set_admin(&first, second.user_id, false);
    drive(removal, &one).await.unwrap();
    let removal = set_admin(&second, first.user_id, false);
    drive(removal, &two).await.unwrap();
    let (from_one, from_two) = (sent(&base, &one), sent(&base, &two));
    receive(&one, batch(realm_id, &from_two, 2)).await;
    receive(&two, batch(realm_id, &from_one, 1)).await;
    let left = realm_admins(&one, realm_id).await;
    assert_eq!(left, realm_admins(&two, realm_id).await);
    assert!(!left.is_empty(), "the realm keeps an administrator");
}

// A pass that lost its last commit applies its events again. A change that is installed already is
// not refused then, although its author lost the right to it with a later change.
#[tokio::test]
async fn repeats_refuse_nothing() {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let add = |actor: &Actor, user_id| {
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id,
            user_id,
            role_ids: [role_id].into(),
        })
    };
    drive(add(&first, second.user_id), &base).await.unwrap();
    let third = UserId::local(Ulid::generate(), first.realm_id);
    // The second admin adds a third one on the other node, and is removed there by the first.
    let remote = copy_of(&base).await;
    drive(add(&second, third), &remote).await.unwrap();
    let owner = Actor {
        node_id: second.node_id,
        ..first.clone()
    };
    drive(remove(&owner, group_id, second.user_id), &remote)
        .await
        .unwrap();
    let records = sent(&base, &remote);
    let here = copy_of(&base).await;
    for pass in 1..=2 {
        let applied = receive(&here, batch(first.realm_id, &records, 2)).await;
        let refused: Vec<_> = applied.rejections.iter().map(|one| &one.reason).collect();
        assert!(refused.is_empty(), "pass {pass}: {refused:?}");
        let left = group_admins(&here, group_id).await;
        assert_eq!(left, [first.user_id, third].into());
    }
}
