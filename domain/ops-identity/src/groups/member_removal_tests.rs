//! Tests removing group members: commit retries, the removal outbox and notices.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::keyspaces::{AUTH_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::notification::NotificationRecord;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::auth::{Permission, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use tempfile::TempDir;
use ulid::Ulid;

use crate::document_repository::{GetGroupConfig, GetGroupOperation};
use crate::groups::add_member::{AddUserInput, AddUserOperation};
use crate::groups::remove_member::{
    MemberRemoval, RemoveFromError, RemoveFromInput, RemoveFromOperation,
};
use aruna_runner::driver::{DriverContext, drive};

async fn test_context() -> (DriverContext, NetHandle, TempDir) {
    crate::tests::groups::net_context().await
}

async fn setup_group(context: &DriverContext) -> (Actor, Group, GroupAuthorizationDocument) {
    crate::tests::groups::setup_group(context).await
}

fn named_role_ids(auth_doc: &GroupAuthorizationDocument, name: &str) -> HashSet<RoleId> {
    auth_doc
        .roles
        .iter()
        .filter_map(|(k, v)| (v.name == name).then_some(*k))
        .collect()
}

#[test]
fn rejects_nil_target() {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([2u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let role_id = Ulid::from_bytes([4u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
        user_id: owner_id,
        realm_id,
    };
    let mut operation = RemoveFromOperation::new(RemoveFromInput {
        actor,
        group_id,
        user_id: UserId::nil(realm_id),
        role_ids: Some(HashSet::from([role_id])),
    });

    assert_eq!(operation.first(), Err(RemoveFromError::InvalidUserId));
}

#[test]
fn retries_commit_conflict() {
    // A lost commit reruns the whole removal, rereading every row, up to the retry bound.
    let conflict = RemoveFromError::from(IoError::Conflict);
    assert!(MemberRemoval::is_conflict(&conflict));
    assert_eq!(
        MemberRemoval::conflict_retries(),
        u32::from(crate::groups::CONFLICT_RETRIES)
    );
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([9u8; 16]), realm_id),
        realm_id,
    };
    let input = RemoveFromInput {
        actor,
        group_id: Ulid::from_bytes([7u8; 16]),
        user_id: UserId::local(Ulid::from_bytes([10u8; 16]), realm_id),
        role_ids: None,
    };
    assert_eq!(
        MemberRemoval::new(input).transaction(),
        TransactionMode::Write
    );
}

#[test]
fn queues_removal_outbox() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let member_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([5u8; 16]);
    let role_id = Ulid::from_bytes([6u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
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
                assigned_users: HashSet::from([member_id]),
            },
        )]),
    };
    let mut operation = MemberRemoval::new(RemoveFromInput {
        actor: actor.clone(),
        group_id,
        user_id: member_id,
        role_ids: Some(HashSet::from([role_id])),
    });

    let turn =
        operation.emit_auth_write(Some(auth_doc.to_bytes(&actor).unwrap().into()), None, None);

    let (stored_auth_doc, outbox_records) = match turn {
        Ok(Next::Call(IoCall::Write(writes))) => {
            let auth_write = writes
                .iter()
                .find(|(keyspace, _, _)| *keyspace == AUTH_KEYSPACE)
                .expect("auth doc write is included");
            let outbox_records: Vec<DocumentOutboxRecord> = writes
                .iter()
                .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
                .map(|(_, _, value)| postcard::from_bytes(value.as_ref()).unwrap())
                .collect();
            (
                GroupAuthorizationDocument::from_bytes(auth_write.2.as_ref()).unwrap(),
                outbox_records,
            )
        }
        other => panic!("unexpected write call: {other:?}"),
    };

    assert!(
        !stored_auth_doc.roles[&role_id]
            .assigned_users
            .contains(&member_id)
    );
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
    assert_eq!(events[0].target, AdminDocumentTarget::Group { group_id });
    assert!(matches!(
        &events[0].op,
        AdminDocumentOperation::GroupRoleAdded { role_id: event_role_id }
            if *event_role_id == role_id
    ));
    assert!(matches!(
        &events[1].op,
        AdminDocumentOperation::GroupAssignmentRemoved {
            role_id: event_role_id,
            user_id: event_user_id,
        } if *event_role_id == role_id && *event_user_id == member_id
    ));
}

#[tokio::test]
pub async fn removes_all_roles() {
    let (context, net_handle, _tmp) = test_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;

    let member_id = UserId::local(Ulid::generate(), actor.realm_id);
    let add_input = AddUserInput {
        actor: actor.clone(),
        group_id: group.group_id,
        user_id: member_id,
        role_ids: named_role_ids(&auth_doc, "user"),
    };
    let auth_doc = drive(AddUserOperation::new(add_input), &context)
        .await
        .unwrap();
    assert!(
        auth_doc
            .roles
            .values()
            .any(|role| role.assigned_users.contains(&member_id))
    );

    let remove_input = RemoveFromInput {
        actor,
        group_id: group.group_id,
        user_id: member_id,
        role_ids: None,
    };
    let auth_doc = drive(RemoveFromOperation::new(remove_input), &context)
        .await
        .unwrap();
    assert!(
        auth_doc
            .roles
            .values()
            .all(|role| !role.assigned_users.contains(&member_id))
    );

    net_handle.shutdown().await;
}

#[tokio::test]
pub async fn protects_last_admin() {
    let (context, net_handle, _tmp) = test_context().await;
    let (actor, group, _auth_doc) = setup_group(&context).await;

    let remove_input = RemoveFromInput {
        actor: actor.clone(),
        group_id: group.group_id,
        user_id: actor.user_id,
        role_ids: None,
    };
    let result = drive(RemoveFromOperation::new(remove_input), &context).await;
    assert_eq!(result.unwrap_err(), RemoveFromError::LastAdmin);

    let (_, auth_doc) = drive(
        GetGroupOperation::new(GetGroupConfig {
            group_id: group.group_id,
        }),
        &context,
    )
    .await
    .unwrap();
    assert!(
        auth_doc
            .roles
            .values()
            .filter(|role| role.name == "admin")
            .all(|role| role.assigned_users.contains(&actor.user_id))
    );

    net_handle.shutdown().await;
}

#[tokio::test]
pub async fn test_self_leave() {
    let (context, net_handle, _tmp) = test_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;

    let member_id = UserId::local(Ulid::generate(), actor.realm_id);
    let add_input = AddUserInput {
        actor: actor.clone(),
        group_id: group.group_id,
        user_id: member_id,
        role_ids: named_role_ids(&auth_doc, "user"),
    };
    drive(AddUserOperation::new(add_input), &context)
        .await
        .unwrap();

    let member_actor = Actor {
        node_id: actor.node_id,
        user_id: member_id,
        realm_id: actor.realm_id,
    };
    let remove_input = RemoveFromInput {
        actor: member_actor,
        group_id: group.group_id,
        user_id: member_id,
        role_ids: None,
    };
    let auth_doc = drive(RemoveFromOperation::new(remove_input), &context)
        .await
        .unwrap();
    assert!(
        auth_doc
            .roles
            .values()
            .all(|role| !role.assigned_users.contains(&member_id))
    );

    net_handle.shutdown().await;
}

async fn read_notification_outbox(context: &DriverContext) -> Vec<NotificationRecord> {
    crate::tests::groups::read_notification_outbox(context).await
}

#[tokio::test]
async fn emits_removed_notice() {
    let (context, net_handle, _tmp) = test_context().await;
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

    drive(
        RemoveFromOperation::new(RemoveFromInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: None,
        }),
        &context,
    )
    .await
    .unwrap();

    let removed: Vec<_> = read_notification_outbox(&context)
        .await
        .into_iter()
        .filter(|record| record.kind.name() == "removed_from_group")
        .collect();
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].recipient, member);

    net_handle.shutdown().await;
}

#[test]
fn emit_failure_succeeds() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let owner_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let member_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let group_id = Ulid::from_bytes([5u8; 16]);
    let role_id = Ulid::from_bytes([6u8; 16]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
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
                assigned_users: HashSet::from([member_id]),
            },
        )]),
    };
    let mut operation = MemberRemoval::new(RemoveFromInput {
        actor: actor.clone(),
        group_id,
        user_id: member_id,
        role_ids: Some(HashSet::from([role_id])),
    });
    operation.first().unwrap();
    let document = Some(auth_doc.to_bytes(&actor).unwrap().into());
    let rows = vec![document, None, None, None, None];
    assert!(matches!(
        operation.next(IoResult::Values(rows)),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert!(matches!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    // The drain timer and the removal notice run after the commit; their failure is only
    // logged, so the removal is the outcome.
    let Ok(Next::Then { output, calls }) = operation.next(empty) else {
        panic!("expected the removal with the calls after commit");
    };
    assert!(matches!(
        calls.as_slice(),
        [IoCall::Effect(_), IoCall::Child(_)]
    ));
    assert!(!output.roles[&role_id].assigned_users.contains(&member_id));
}

#[tokio::test]
async fn non_member_silent() {
    let (context, net_handle, _tmp) = test_context().await;
    let (actor, group, _auth_doc) = setup_group(&context).await;

    let stranger = UserId::local(Ulid::generate(), actor.realm_id);
    drive(
        RemoveFromOperation::new(RemoveFromInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: stranger,
            role_ids: None,
        }),
        &context,
    )
    .await
    .unwrap();

    assert!(read_notification_outbox(&context).await.is_empty());

    net_handle.shutdown().await;
}

#[tokio::test]
async fn role_revoke_silent() {
    let (context, net_handle, _tmp) = test_context().await;
    let (actor, group, auth_doc) = setup_group(&context).await;

    let member = UserId::local(Ulid::generate(), actor.realm_id);
    let mut both_roles = named_role_ids(&auth_doc, "user");
    both_roles.extend(named_role_ids(&auth_doc, "admin"));
    drive(
        AddUserOperation::new(AddUserInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: both_roles,
        }),
        &context,
    )
    .await
    .unwrap();

    drive(
        RemoveFromOperation::new(RemoveFromInput {
            actor: actor.clone(),
            group_id: group.group_id,
            user_id: member,
            role_ids: Some(named_role_ids(&auth_doc, "user")),
        }),
        &context,
    )
    .await
    .unwrap();

    assert!(
        read_notification_outbox(&context)
            .await
            .into_iter()
            .all(|record| record.kind.name() != "removed_from_group")
    );

    net_handle.shutdown().await;
}
