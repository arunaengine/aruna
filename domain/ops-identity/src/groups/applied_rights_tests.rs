//! Tests what a received change of rights finds: the rights of its author may have changed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget, KnownClocks,
};
use aruna_core::auth::bearer_token_hash;
use aruna_core::document::{
    BatchEvent, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget,
};
use aruna_core::document_apply::batch::{ApplyBatchOperation, BatchOutcome};
use aruna_core::id::NodeId;
use aruna_core::id_mint::NewEvent;
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::node::state::author_series_row;
use aruna_core::placement::target_placement_ref;
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::{reducer_state_entry, reducer_state_key};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, run_between, task_context, write_entries};
use aruna_storage::storage::memory::MemoryStorage;
use byteview::ByteView;
use ulid::Ulid;

use super::named_clocks_tests::{ACCOUNT_CHANGES, by_topic, service_account};
use crate::auth::revoke_token::{RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenOperation};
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
use crate::realm::ensure_config::overlay_reducer_state;
use crate::realm::set_admin::{SetAdminConfig, SetAdminOperation};
use crate::sync::outbox::record::{new_identified_record, outbox_write_entry};

/// The keys of the two nodes; the fixtures of a realm use the first one.
fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

pub(super) async fn copy_of(context: &DriverContext) -> Arc<DriverContext> {
    let storage = MemoryStorage::open();
    let rows = MemoryStorage::rows(&context.storage_handle);
    let rows = rows
        .into_iter()
        .map(|((space, key), value)| (space, key, value));
    write_entries(&storage, rows.collect()).await;
    task_context(storage)
}

/// The node `backup` was made of, after a restore: it numbers its events in `series`.
pub(super) async fn restored(backup: &DriverContext, series: u32) -> Arc<DriverContext> {
    let copy = copy_of(backup).await;
    let (space, key) = author_series_row();
    let row = (space, key, series.to_be_bytes().to_vec().into());
    write_entries(&copy.storage_handle, vec![row]).await;
    task_context(MemoryStorage::reopen(&copy.storage_handle))
}

/// A realm with two management nodes and a group of its first user.
pub(super) async fn two_nodes() -> (Arc<DriverContext>, Actor, Actor, GroupId, Ulid) {
    let base = task_context(MemoryStorage::open());
    let (first, group, document) = crate::tests::groups::setup_group(&base).await;
    let realm_id = first.realm_id;
    let node_id = secret(2).public();
    change_node(&base, &first, node_id, Some(RealmNodeKind::Management)).await;
    let second = Actor {
        node_id,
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

pub(super) fn remove(actor: &Actor, group_id: GroupId, user_id: UserId) -> RemoveFromOperation {
    RemoveFromOperation::new(RemoveFromInput {
        actor: actor.clone(),
        group_id,
        user_id,
        role_ids: None,
    })
}

pub(super) fn set_admin(actor: &Actor, user_id: UserId, admin: bool) -> SetAdminOperation {
    SetAdminOperation::new(SetAdminConfig {
        actor: actor.clone(),
        auth_context: AuthContext::from(actor),
        user_id,
        admin,
    })
}

/// The changes `context` queued for other nodes since it was copied from `base`, by their numbers.
pub(super) fn sent(base: &DriverContext, context: &DriverContext) -> Vec<DocumentOutboxRecord> {
    let known = MemoryStorage::rows(&base.storage_handle);
    let rows = MemoryStorage::rows(&context.storage_handle).into_iter();
    let rows = rows.filter(|((space, _), _)| *space == SYNC_OUTBOX_KEYSPACE);
    let mut records: Vec<DocumentOutboxRecord> = (rows.filter(|(row, _)| !known.contains_key(row)))
        .map(|(_, value)| postcard::from_bytes(&value).unwrap())
        .collect();
    records.sort_by_key(|record| match &record.event {
        DocumentOutboxEvent::AdminOperation { event, .. } => event.origin_seq,
        _ => 0,
    });
    records
}

/// The batch in which another node receives `records` of the node with the key `seed`.
pub(super) fn batch(
    realm_id: RealmId,
    records: &[DocumentOutboxRecord],
    seed: u8,
) -> ApplyBatchOperation {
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
        let placement = record.placement;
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

pub(super) async fn receive(context: &DriverContext, batch: ApplyBatchOperation) -> BatchOutcome {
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

/// The realm of [`two_nodes`] with the users of both nodes as its administrators.
async fn two_administrators() -> (Arc<DriverContext>, Actor, Actor, GroupId, Ulid) {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let actor = first.clone();
    let claim = ClaimInitialOperation::new(ClaimInitialInput { actor });
    drive(claim, &base).await.unwrap();
    let add = set_admin(&first, second.user_id, true);
    drive(add, &base).await.unwrap();
    (base, first, second, group_id, role_id)
}

/// Adds a node to the realm or takes it out, as a change of `actor` that other nodes hear of.
pub(super) async fn change_node(
    context: &DriverContext,
    actor: &Actor,
    node_id: NodeId,
    kind: Option<RealmNodeKind>,
) {
    let realm_id = actor.realm_id;
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = state_of(context, &target).await;
    let op = match kind {
        Some(kind) => AdminDocumentOperation::ConfigNodeEnsured { node_id, kind },
        None => AdminDocumentOperation::ConfigNodeRemoved {
            node_id,
            cutoffs: Vec::new(),
        },
    };
    let event = state.apply_operation(actor, op, Ulid::generate()).unwrap();
    let config = drive(GetConfigOperation::new(realm_id), context).await;
    let mut config: RealmConfigDocument = config.unwrap();
    overlay_reducer_state(&mut config, &state, 1);
    let rows = vec![
        (
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*realm_id.as_bytes()),
            config.to_bytes(actor).unwrap().into(),
        ),
        reducer_state_entry(&state).unwrap(),
        outbox_write_entry(&config_record(actor, event)).unwrap(),
    ];
    write_entries(&context.storage_handle, rows).await;
}

fn config_record(actor: &Actor, event: AdminDocumentEvent) -> DocumentOutboxRecord {
    let realm_id = actor.realm_id;
    new_identified_record(
        event.event_id,
        actor.node_id,
        DocumentTarget::RealmConfig { realm_id },
        Vec::new(),
        DocumentOutboxEvent::admin(event),
        PlacementRef::NIL,
        false,
    )
}

/// Takes the second node out of the realm, as a change of the first one.
async fn drop_node(context: &DriverContext, second: &Actor) {
    let first = Actor {
        node_id: secret(1).public(),
        ..second.clone()
    };
    change_node(context, &first, second.node_id, None).await;
}

pub(super) async fn state_of(
    context: &DriverContext,
    target: &AdminDocumentTarget,
) -> AdminDocumentState {
    let key = reducer_state_key(target).to_vec();
    let stored = read_value(&context.storage_handle, DOCUMENT_STATE_KEYSPACE, key).await;
    decode_reducer_state(&stored.unwrap()).unwrap()
}

/// Whether the changes of `records` count on this node.
pub(super) async fn counted(context: &DriverContext, records: &[DocumentOutboxRecord]) -> bool {
    let mut counted = true;
    for record in records {
        let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
            panic!("a change of rights is an admin operation");
        };
        let state = state_of(context, &event.target).await;
        counted &= state.applied_event_ids.contains(&event.event_id);
    }
    counted
}

/// Config changes of the node of `actor`: two that apply as a run, or one on its own.
async fn config_changes(
    base: &DriverContext,
    actor: &Actor,
    run: bool,
) -> Vec<DocumentOutboxRecord> {
    let realm_id = actor.realm_id;
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = state_of(base, &target).await;
    let ops = match run {
        true => [1, 2]
            .map(|part| AdminDocumentOperation::ConfigTransitionAborted {
                transition_id: Ulid::from_parts(part, 1),
            })
            .to_vec(),
        false => vec![AdminDocumentOperation::ConfigDescriptionSet {
            description: "changed".to_string(),
        }],
    };
    let record = |op| {
        let event = state.apply_operation(actor, op, Ulid::generate()).unwrap();
        config_record(actor, event)
    };
    ops.into_iter().map(record).collect()
}

/// A change of the realm administrators, a config change and a run of them, made on the second node.
async fn node_changes(
    base: &DriverContext,
    second: &Actor,
) -> Vec<(&'static str, Vec<DocumentOutboxRecord>)> {
    let remote = copy_of(base).await;
    let third = UserId::local(Ulid::generate(), second.realm_id);
    let grant = set_admin(second, third, true);
    drive(grant, &remote).await.unwrap();
    vec![
        ("administrators", sent(base, &remote)),
        ("config", config_changes(base, second, false).await),
        ("config run", config_changes(base, second, true).await),
    ]
}

// The node that made a change leaves the realm while another one applies the change. The change
// names a config without the removal, so it counts, whatever comes first.
#[tokio::test]
async fn left_node_counts() {
    let (base, first, second, ..) = two_administrators().await;
    for (name, records) in node_changes(&base, &second).await {
        for at in 0.. {
            let context = copy_of(&base).await;
            let leave = drop_node(&context, &second);
            let apply = drive(batch(first.realm_id, &records, 2), &context);
            let ran = run_between(&context.storage_handle, at, apply, leave).await;
            let Some(applied) = ran else {
                assert!(at > 2, "the batch checks and installs");
                break;
            };
            assert!(applied.unwrap().rejections.is_empty());
            assert!(counted(&context, &records).await, "{name} at call {at}");
        }
    }
}

// A node forgets its last changes with a restore and changes the same role again. The number must
// not be one that other nodes know already, or they would take the new change for an old one.
#[tokio::test]
async fn restored_node_counts() {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let realm_id = second.realm_id;
    let member = UserId::local(Ulid::generate(), realm_id);
    let add = |actor: &Actor, user_id| {
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id,
            user_id,
            role_ids: [role_id].into(),
        })
    };
    drive(add(&first, second.user_id), &base).await.unwrap();
    let node = copy_of(&base).await;
    drive(add(&second, member), &node).await.unwrap();
    let backup = copy_of(&node).await;
    drive(remove(&second, group_id, member), &node)
        .await
        .unwrap();
    drive(add(&second, member), &node).await.unwrap();
    let peer = copy_of(&base).await;
    receive(&peer, batch(realm_id, &sent(&base, &node), 2)).await;

    let restored = restored(&backup, 7).await;
    let again = remove(&second, group_id, member);
    drive(again, &restored).await.unwrap();
    let (lost, again) = (sent(&backup, &node), sent(&backup, &restored));
    assert_eq!((lost.len(), again.len()), (2, 1));
    receive(&peer, batch(realm_id, &again, 2)).await;
    assert!(counted(&peer, &again).await);
    receive(&restored, batch(realm_id, &lost, 2)).await;
    assert!(counted(&restored, &lost).await);
    let target = AdminDocumentTarget::Group { group_id };
    let state = state_of(&peer, &target).await;
    assert_eq!(state_of(&restored, &target).await, state);
    let members = group_admins(&peer, group_id).await;
    assert_eq!(group_admins(&restored, group_id).await, members);
}

// A management node may name a new account without a person behind it, also after a restore, where
// its first number is a large one.
#[tokio::test]
async fn nameless_change_counts() {
    let (base, first, ..) = two_nodes().await;
    let realm_id = first.realm_id;
    let nobody = Actor {
        user_id: UserId::nil(realm_id),
        ..first.clone()
    };
    let config = AdminDocumentTarget::RealmConfig { realm_id };
    let rights = AdminDocumentTarget::Realm { realm_id };
    let known = KnownClocks {
        nodes: state_of(&base, &config).await.node_clock(),
        rights: state_of(&base, &rights).await.clock,
        group: None,
    };
    let config = drive(GetConfigOperation::new(realm_id), &base).await;
    for series in [0, 7] {
        let user_id = UserId::local(Ulid::generate(), realm_id);
        let mut state = AdminDocumentState::new(AdminDocumentTarget::User { user_id });
        let name = "somebody".to_string();
        let id = Ulid::generate();
        let op = AdminDocumentOperation::UserNameSet { name };
        let event = state.apply_operation(&nobody, op, NewEvent { id, series });
        let target = DocumentTarget::User { user_id };
        let placement = target_placement_ref(config.as_ref().unwrap(), &target, Default::default());
        let event = DocumentOutboxEvent::known_admin(event.unwrap(), &known);
        let node_id = first.node_id;
        let record = new_identified_record(id, node_id, target, Vec::new(), event, placement, true);
        let applied = receive(&base, batch(realm_id, &[record], 1)).await;
        assert!(applied.rejections.is_empty(), "series {series}");
    }
}

// A revocation that expired before it was sent has a number like every change, and what comes after
// it names that number. So it still goes out, or the later changes would wait for ever.
#[tokio::test]
async fn expired_revocation_sent() {
    let (base, _, second, ..) = two_nodes().await;
    let remote = copy_of(&base).await;
    for (token, now) in [("stale", 1_000), ("fresh", 3_000)] {
        let revoke = RevokeTokenOperation::new(RevokeTokenConfig {
            actor: second.clone(),
            token_hash: bearer_token_hash(token),
            expires_at: now + 1_000,
            token_owner: second.user_id,
            admission: RevokeTokenAdmission::SelfService,
            now,
        });
        drive(revoke, &remote).await.unwrap();
    }
    let records = sent(&base, &remote);
    let context = copy_of(&base).await;
    receive(&context, batch(second.realm_id, &records, 2)).await;
    let realm_id = second.realm_id;
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let made = state_of(&remote, &target).await.clock;
    assert!(state_of(&context, &target).await.clock.covers(&made));
}

// A change of a node that already knew of its removal counts nowhere, not even where the removal
// has not arrived: there it waits first.
#[tokio::test]
async fn known_removal_refused() {
    let (base, first, second, group_id, role_id) = two_nodes().await;
    let add = |actor: &Actor| {
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id,
            user_id: UserId::local(Ulid::generate(), first.realm_id),
            role_ids: [role_id].into(),
        })
    };
    let owner = Actor {
        node_id: second.node_id,
        ..first.clone()
    };
    let remote = copy_of(&base).await;
    drop_node(&remote, &second).await;
    let removal = sent(&base, &remote);
    let before = copy_of(&remote).await;
    drive(add(&owner), &remote).await.unwrap();
    let records = sent(&before, &remote);

    let here = copy_of(&base).await;
    let early = receive(&here, batch(first.realm_id, &records, 2)).await;
    assert!(early.rejections.is_empty() && !early.took_in, "it waits");
    receive(&here, batch(first.realm_id, &removal, 1)).await;
    let applied = receive(&here, batch(first.realm_id, &records, 2)).await;
    assert_eq!(applied.rejections.len(), records.len());
    assert!(!counted(&here, &records).await);
}

// A pass that lost its last commit reads its events again after their node left the realm. What
// counts already is not refused then.
#[tokio::test]
async fn installed_change_stays() {
    let (base, first, second, ..) = two_administrators().await;
    for (name, records) in node_changes(&base, &second).await {
        let context = copy_of(&base).await;
        for pass in 1..=2 {
            let applied = receive(&context, batch(first.realm_id, &records, 2)).await;
            let refused: Vec<_> = applied.rejections.iter().map(|one| &one.reason).collect();
            assert!(refused.is_empty(), "{name}, pass {pass}: {refused:?}");
            assert!(counted(&context, &records).await);
            drop_node(&context, &second).await;
        }
    }
}

pub(super) type Running<'a> = Pin<Box<dyn Future<Output = bool> + 'a>>;
pub(super) type LocalChange = (
    &'static str,
    for<'a> fn(&'a DriverContext, &'a Case) -> Running<'a>,
);

/// Who changes what in [`LOCAL_CHANGES`].
pub(super) struct Case {
    pub(super) actor: Actor,
    pub(super) group_id: GroupId,
    /// The administrator role of the group.
    admin: Ulid,
    /// The administrator role of the realm.
    realm_admin: Ulid,
    /// A role of the group and a request to join it.
    role_id: Ulid,
    request_id: Ulid,
    member: UserId,
}

impl Case {
    fn join(&self, actor: &Actor, action: JoinAction) -> GroupJoinOperation {
        GroupJoinOperation::new(GroupJoinInput {
            actor: actor.clone(),
            auth: AuthContext::from(actor),
            group_id: self.group_id,
            action,
            now_ms: 1,
        })
    }

    fn role(&self, path: String) -> Role {
        Role {
            role_id: Ulid::generate(),
            name: "readers".to_string(),
            permissions: HashMap::from([(path, Permission::READ)]),
            assigned_users: HashSet::new(),
        }
    }
}

pub(super) const GROUP_CHANGES: [LocalChange; 7] = [
    ("grant", |context, case| {
        let add = AddUserOperation::new(AddUserInput {
            actor: case.actor.clone(),
            group_id: case.group_id,
            user_id: case.member,
            role_ids: [case.admin].into(),
        });
        Box::pin(async { drive(add, context).await.is_ok() })
    }),
    ("approval", |context, case| {
        let action = JoinAction::Decide {
            request_id: case.request_id,
            approve: true,
            role_ids: [case.admin].into(),
            reason: None,
        };
        let decide = case.join(&case.actor, action);
        Box::pin(async { drive(decide, context).await.is_ok() })
    }),
    ("removal", |context, case| {
        let remove = RemoveFromOperation::new(RemoveFromInput {
            actor: case.actor.clone(),
            group_id: case.group_id,
            user_id: case.member,
            role_ids: Some([case.role_id].into()),
        });
        Box::pin(async { drive(remove, context).await.is_ok() })
    }),
    ("new role", |context, case| {
        let (realm_id, group_id) = (case.actor.realm_id, case.group_id);
        let add = AddRoleOperation::new(AddRoleConfig {
            auth_context: AuthContext::from(&case.actor),
            actor: case.actor.clone(),
            realm_id,
            group_id,
            role: case.role(format!("/{realm_id}/g/{group_id}/data/**")),
        });
        Box::pin(async { drive(add, context).await.is_ok() })
    }),
    ("role removal", |context, case| {
        let remove = RemoveGroupOperation::new(RemoveGroupConfig {
            auth_context: AuthContext::from(&case.actor),
            actor: case.actor.clone(),
            realm_id: case.actor.realm_id,
            group_id: case.group_id,
            role_id: case.role_id,
        });
        Box::pin(async { drive(remove, context).await.is_ok() })
    }),
    ("policies", |context, case| {
        let set = SetGroupOperation::new(SetGroupConfig {
            actor: case.actor.clone(),
            auth_context: AuthContext::from(&case.actor),
            group_id: case.group_id,
            policies: Vec::new(),
            expected_hash: None,
        });
        Box::pin(async { drive(set, context).await.is_ok() })
    }),
    ("name", |context, case| {
        let update = UpdateGroupOperation::new(UpdateGroupConfig {
            actor: case.actor.clone(),
            auth_context: AuthContext::from(&case.actor),
            group_id: case.group_id,
            change: GroupChange::Name("another".to_string()),
        });
        Box::pin(async { drive(update, context).await.is_ok() })
    }),
];

pub(super) const REALM_CHANGES: [LocalChange; 3] = [
    ("realm administrator", |context, case| {
        let grant = set_admin(&case.actor, case.member, true);
        Box::pin(async { drive(grant, context).await.is_ok() })
    }),
    ("realm assignment", |context, case| {
        let assign = AssignRolesOperation::new(AssignRolesInput {
            actor: case.actor.clone(),
            realm_id: case.actor.realm_id,
            user_id: case.member,
            role_ids: [case.realm_admin].into(),
        });
        Box::pin(async { drive(assign, context).await.is_ok() })
    }),
    ("realm role", |context, case| {
        let realm_id = case.actor.realm_id;
        let add = RealmRoleOperation::new(RealmRoleConfig {
            actor: case.actor.clone(),
            realm_id,
            role: case.role(format!("/{realm_id}/g/**")),
        });
        Box::pin(async { drive(add, context).await.is_ok() })
    }),
];

/// Two administrators of a realm and its group, a member of the group and their open request.
pub(super) async fn local_case() -> (Arc<DriverContext>, Actor, Case) {
    let (base, first, second, group_id, admin) = two_administrators().await;
    let realm_id = first.realm_id;
    let document = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let realm_admin = document.roles.into_keys().next().unwrap();
    let member = UserId::local(Ulid::generate(), realm_id);
    let asking = Actor {
        user_id: member,
        ..first.clone()
    };
    let mut case = Case {
        actor: second.clone(),
        group_id,
        admin,
        realm_admin,
        role_id: Ulid::nil(),
        request_id: Ulid::nil(),
        member,
    };
    let ask = case.join(&asking, JoinAction::Request { message: None });
    case.request_id = drive(ask, &base).await.unwrap().request.request_id;
    let role = case.role(format!("/{realm_id}/g/{group_id}/meta/**"));
    case.role_id = role.role_id;
    let role = Role {
        assigned_users: [member].into(),
        ..role
    };
    let add = AddRoleOperation::new(AddRoleConfig {
        auth_context: AuthContext::from(&first),
        actor: first.clone(),
        realm_id,
        group_id,
        role,
    });
    drive(add, &base).await.unwrap();
    let add = AddUserInput {
        actor: first.clone(),
        group_id,
        user_id: second.user_id,
        role_ids: [admin].into(),
    };
    drive(AddUserOperation::new(add), &base).await.unwrap();
    (base, first, case)
}

/// The rights rows of a node: both documents and their reducer states.
fn rights(context: &DriverContext, group_id: GroupId, realm_id: RealmId) -> Vec<Option<Vec<u8>>> {
    let rows = MemoryStorage::rows(&context.storage_handle);
    let documents = [
        DocumentTarget::GroupAuthorization { group_id },
        DocumentTarget::RealmAuthorization { realm_id },
    ];
    let states = [
        AdminDocumentTarget::Group { group_id },
        AdminDocumentTarget::Realm { realm_id },
    ];
    let documents = documents.map(|target| (target.storage_keyspace(), target.storage_key()));
    let states = states.map(|target| (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target)));
    (documents.iter().chain(&states))
        .map(|row| rows.get(row).map(|value| value.to_vec()))
        .collect()
}

// The author of a local change loses the right to it between two storage calls of the change. The
// change ends before the loss or not at all: another node counts everything this one did.
#[tokio::test]
async fn local_change_checked() {
    let (base, first, case) = local_case().await;
    let account = service_account(&first, &case, "first");
    drive(account, &base).await.unwrap();
    let (group_id, realm_id) = (case.group_id, first.realm_id);
    let elsewhere = Actor {
        node_id: case.actor.node_id,
        ..first.clone()
    };
    let remote = copy_of(&base).await;
    let removal = remove(&elsewhere, group_id, case.actor.user_id);
    drive(removal, &remote).await.unwrap();
    let from_group = sent(&base, &remote);
    let before = copy_of(&remote).await;
    let removal = set_admin(&elsewhere, case.actor.user_id, false);
    drive(removal, &remote).await.unwrap();
    let from_realm = sent(&before, &remote);
    // The change is made on the node of the first administrator, so its events have one origin.
    let case = Case {
        actor: Actor {
            node_id: first.node_id,
            ..case.actor
        },
        ..case
    };
    let of_group = GROUP_CHANGES
        .iter()
        .map(|change| (change, vec![&from_group]));
    let of_realm = REALM_CHANGES
        .iter()
        .map(|change| (change, vec![&from_realm]));
    let both = || vec![&from_group, &from_realm];
    let of_account = ACCOUNT_CHANGES.iter().map(|change| (change, both()));
    for ((name, change), losses) in of_group.chain(of_realm).chain(of_account) {
        let mut refused = false;
        for at in 0.. {
            let context = copy_of(&base).await;
            let lose = async {
                for loss in &losses {
                    receive(&context, batch(realm_id, loss, 2)).await;
                }
            };
            let running = change(&context, &case);
            let ran = run_between(&context.storage_handle, at, running, lose).await;
            let Some(changed) = ran else {
                assert!(refused, "{name} never lost its right");
                break;
            };
            refused |= !changed;
            let other = copy_of(&base).await;
            for loss in &losses {
                receive(&other, batch(realm_id, loss, 2)).await;
            }
            for records in by_topic(sent(&base, &context), &case) {
                let applied = receive(&other, batch(realm_id, &records, 1)).await;
                let reasons: Vec<_> = applied.rejections.iter().map(|one| &one.reason).collect();
                assert!(reasons.is_empty(), "{name} at call {at}: {reasons:?}");
            }
            let (here, there) = (&context, &other);
            assert_eq!(
                rights(here, group_id, realm_id),
                rights(there, group_id, realm_id),
                "{name} at call {at}"
            );
        }
    }
}

// The administrator who stayed as the last one gives the role to somebody else. The removal then
// takes effect, on the node of the change as on the others.
#[tokio::test]
async fn last_administrator_leaves() {
    let (base, first, case) = local_case().await;
    let (group_id, realm_id) = (case.group_id, first.realm_id);
    let second = &case.actor;
    let (one, two) = (copy_of(&base).await, copy_of(&base).await);
    drive(remove(&first, group_id, second.user_id), &one)
        .await
        .unwrap();
    drive(remove(second, group_id, first.user_id), &two)
        .await
        .unwrap();
    let removals = (sent(&base, &one), sent(&base, &two));
    receive(&one, batch(realm_id, &removals.1, 2)).await;
    receive(&two, batch(realm_id, &removals.0, 1)).await;
    let before = (copy_of(&one).await, copy_of(&two).await);
    drive(set_admin(&first, second.user_id, false), &one)
        .await
        .unwrap();
    drive(set_admin(second, first.user_id, false), &two)
        .await
        .unwrap();
    let removals = (sent(&before.0, &one), sent(&before.1, &two));
    receive(&one, batch(realm_id, &removals.1, 2)).await;
    receive(&two, batch(realm_id, &removals.0, 1)).await;

    let kept = |admins: BTreeSet<UserId>| Actor {
        user_id: admins.into_iter().next().unwrap(),
        ..first.clone()
    };
    let group_admin = kept(group_admins(&one, group_id).await);
    let realm_admin = kept(realm_admins(&one, realm_id).await);
    let last = remove(&group_admin, group_id, group_admin.user_id);
    assert!(drive(last, &one).await.is_err(), "the last one stays");
    let last = set_admin(&realm_admin, realm_admin.user_id, false);
    assert!(drive(last, &one).await.is_err(), "the last one stays");

    let grants = (GROUP_CHANGES[..2].iter().map(|change| (change, false)))
        .chain(REALM_CHANGES[..2].iter().map(|change| (change, true)));
    for ((name, grant), realm) in grants {
        let actor = if realm { &realm_admin } else { &group_admin };
        let case = Case {
            actor: actor.clone(),
            ..case
        };
        let (here, there) = (copy_of(&one).await, copy_of(&two).await);
        assert!(grant(&here, &case).await, "{name}");
        let applied = receive(&there, batch(realm_id, &sent(&one, &here), 1)).await;
        assert!(applied.rejections.is_empty(), "{name}");
        let left = match realm {
            true => realm_admins(&here, realm_id).await,
            false => group_admins(&here, group_id).await,
        };
        assert_eq!(left, [case.member].into(), "{name}");
        assert_eq!(
            rights(&here, group_id, realm_id),
            rights(&there, group_id, realm_id),
            "{name}"
        );
    }
}
