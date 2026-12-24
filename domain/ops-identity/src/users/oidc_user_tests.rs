//! Tests OIDC user resolution: user index, sync sidecar, subject scans and initial email.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{ResolveOidcInput, ResolveOidcOperation, Stage};
use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget,
};
use aruna_core::keyspaces::{SUBJECT_CLAIMS_KEYSPACE, SUBJECT_INDEX_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::{reducer_state_key, sync_revision_key};
use aruna_core::structs::identity::auth::{Actor, oidc_subject_key};
use aruna_core::structs::identity::user::User;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use std::collections::BTreeSet;
use ulid::Ulid;

fn write_call(turn: Next<User>) -> Vec<(KeySpace, Key, Value)> {
    match turn {
        Next::Call(IoCall::Write(writes)) => writes,
        _ => panic!("expected one write"),
    }
}

/// Answers the subject index and realm config read with `subject` and no config.
fn answer_subject(operation: &mut ResolveOidcOperation, subject: Option<UserId>) -> Next<User> {
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    let subject = subject.map(|user_id| user_id.to_storage_key().into());
    let turn = operation.next(IoResult::Values(vec![subject, None]));
    match (operation.stage == Stage::Clocks, turn) {
        // A new user names what is known of the realm; here that is nothing.
        (true, Ok(Next::Call(IoCall::Read(rows)))) => operation
            .next(IoResult::Values(vec![None; rows.len()]))
            .unwrap(),
        (_, turn) => turn.unwrap(),
    }
}

#[test]
fn private_name_unmatched() {
    // A chosen display name must not probe for a private name; a verified email still matches.
    let realm_id = aruna_core::structs::identity::realm::RealmId([5u8; 32]);
    let mut user = User {
        user_id: UserId::local(Ulid::from_bytes([6u8; 16]), realm_id),
        name: "Anna Smith".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(
            aruna_core::user::validation::EMAIL_HASH_ATTRIBUTE.to_string(),
            "hash".to_string(),
        )]
        .into(),
    };
    assert!(super::may_match(&user, " anna smith ", "other"));
    user.attributes.insert(
        format!("{}name", aruna_core::user::profile::VISIBILITY_PREFIX),
        "private".to_string(),
    );
    assert!(!super::may_match(&user, "Anna Smith", "other"));
    assert!(super::may_match(&user, "Someone", "hash"));
}

#[tokio::test]
async fn creates_user_index() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([3u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: actor.clone(),
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-1".to_string(),
        name: "alice".to_string(),
        user_id,
        email_hash: None,
        email: None,
        create_new: false,
    });
    let expected_user = User {
        user_id,
        name: "alice".to_string(),
        subject_ids: vec![oidc_subject_key("https://issuer.example", "subject-1").unwrap()],
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };

    let writes = write_call(answer_subject(&mut operation, None));
    let subject_id = oidc_subject_key("https://issuer.example", "subject-1").unwrap();
    let admin_target = AdminDocumentTarget::User { user_id };
    let document_target = DocumentTarget::User { user_id };
    assert_eq!(writes.len(), 7);
    let user_write = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::USER_KEYSPACE)
        .expect("user write is included");
    let stored_user = User::from_bytes(user_write.2.as_ref()).unwrap();
    assert_eq!(stored_user, expected_user);
    assert!(
        writes
            .iter()
            .any(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::SYNC_REVISION_KEYSPACE)
    );
    let reducer_state_write = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE)
        .expect("reducer state write is included");
    assert_eq!(reducer_state_write.1, reducer_state_key(&admin_target));
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(reducer_state_write.2.as_ref()).unwrap();
    assert_eq!(reducer_state.target, admin_target);
    assert_eq!(
        reducer_state.materialized_user_name(),
        Some("alice".to_string())
    );
    assert_eq!(reducer_state.materialized_subject_ids().len(), 1);
    assert!(
        reducer_state
            .materialized_subject_ids()
            .contains(&subject_id)
    );
    assert_eq!(reducer_state.applied_event_ids.len(), 2);
    assert_eq!(reducer_state.clock.sequence_for(&actor.node_id), 2);

    let outbox_records: Vec<DocumentOutboxRecord> = writes
        .iter()
        .filter(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE)
        .map(|(_, _, value)| postcard::from_bytes(value).unwrap())
        .collect();
    assert_eq!(outbox_records.len(), 2);
    let mut saw_name = false;
    let mut saw_subject = false;
    for record in outbox_records {
        assert_eq!(record.target, document_target);
        assert_eq!(record.node_id, actor.node_id);
        assert!(record.peers.is_empty());
        let DocumentOutboxEvent::AdminOperation { event, .. } = record.event else {
            panic!("unexpected outbox event");
        };
        assert_eq!(record.outbox_id, event.event_id);
        assert_eq!(event.target, admin_target);
        assert_eq!(event.origin_node_id, actor.node_id);
        match event.op {
            AdminDocumentOperation::UserNameSet { name } => {
                assert_eq!(name, "alice");
                assert_eq!(event.origin_seq, 1);
                saw_name = true;
            }
            AdminDocumentOperation::SubjectIdAdded {
                subject_id: event_subject,
            } => {
                assert_eq!(event_subject, subject_id);
                assert_eq!(event.origin_seq, 2);
                saw_subject = true;
            }
            other => panic!("unexpected admin operation: {other:?}"),
        }
    }
    assert!(saw_name);
    assert!(saw_subject);
    assert!(writes.iter().any(|(keyspace, _, value)| {
        *keyspace == SUBJECT_INDEX_KEYSPACE && value.as_ref() == user_id.to_storage_key().as_slice()
    }));
    let claims = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == SUBJECT_CLAIMS_KEYSPACE)
        .map(|(_, _, value)| value)
        .expect("subject claims write exists");
    assert_eq!(
        postcard::from_bytes::<BTreeSet<UserId>>(claims).expect("claims decode"),
        BTreeSet::from([user_id])
    );

    // Without a realm config there is no fence: the user comes out with the drain wake.
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the new user with the drain wake");
    };
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
    assert_eq!(output, expected_user);
}

#[tokio::test]
async fn writes_sync_sidecar() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([7u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: actor.clone(),
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-3".to_string(),
        name: "carol".to_string(),
        user_id,
        email_hash: None,
        email: None,
        create_new: false,
    });
    let document_target = DocumentTarget::User { user_id };
    // The run's stamp is the first revision's time and generation.
    operation.stamp(5_000);

    let writes = write_call(answer_subject(&mut operation, None));
    assert_eq!(writes.len(), 7);
    assert!(
        writes
            .iter()
            .any(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::USER_KEYSPACE)
    );

    let (revision_key, revision): (_, DocumentChange) = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::SYNC_REVISION_KEYSPACE)
        .map(|(_, key, value)| {
            (
                key,
                postcard::from_bytes(value).expect("revision sidecar decodes"),
            )
        })
        .expect("revision sidecar write exists");
    assert_eq!(revision_key, &sync_revision_key(&document_target));
    assert_eq!(revision.base, None);
    assert_eq!(revision.current.actor, actor.node_id);
    assert_eq!(revision.current.generation, 5_000);
    assert_eq!(revision.current.updated_at_ms, 5_000);
    assert_eq!(revision.kind, DocumentChangeKind::Upsert);
}

#[tokio::test]
async fn returns_existing_user() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([5u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let existing_user = User {
        user_id,
        name: "bob".to_string(),
        subject_ids: vec![oidc_subject_key("https://issuer.example", "subject-2").unwrap()],
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: Actor {
            node_id: iroh::SecretKey::from_bytes(&[6u8; 32]).public(),
            user_id: UserId::nil(realm_id),
            realm_id,
        },
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-2".to_string(),
        name: "ignored".to_string(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        email_hash: None,
        email: None,
        create_new: false,
    });

    let turn = answer_subject(&mut operation, Some(user_id));
    assert!(matches!(turn, Next::Call(IoCall::Read(_))));
    let value = existing_user.to_bytes(&operation.input.actor).unwrap();
    // A known subject commits without new rows, so no drain wake follows.
    assert_eq!(
        operation.next(IoResult::Values(vec![Some(value.into())])),
        Ok(Next::Done(existing_user))
    );
}

#[test]
fn scan_finds_match() {
    // A new identity whose verified email an active account holds is refused, not created.
    let realm_id = aruna_core::structs::identity::realm::RealmId([9u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let existing = User {
        user_id: UserId::local(Ulid::generate(), realm_id),
        name: "Dana".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(
            aruna_core::user::validation::EMAIL_HASH_ATTRIBUTE.to_string(),
            "hash".to_string(),
        )]
        .into(),
    };
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: actor.clone(),
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-4".to_string(),
        name: "Someone".to_string(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        email_hash: Some("hash".to_string()),
        email: None,
        create_new: false,
    });
    let turn = answer_subject(&mut operation, None);
    assert!(matches!(turn, Next::Call(IoCall::Page { .. })));
    let row = (
        existing.user_id.to_storage_key().into(),
        existing.to_bytes(&actor).unwrap().into(),
    );
    assert_eq!(
        operation.next(IoResult::Page {
            rows: vec![row],
            next: None,
        }),
        Err(super::ResolveOidcError::MatchPending)
    );
}

#[tokio::test]
async fn subject_skips_scan() {
    // A known subject signs in to its own account, though its email and name match it.
    let realm_id = aruna_core::structs::identity::realm::RealmId([5u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[6u8; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let subject = oidc_subject_key("https://issuer.example", "subject-3").unwrap();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let existing_user = User {
        user_id,
        name: "Aruna Admin".to_string(),
        subject_ids: vec![subject.clone()],
        alias_user_ids: Default::default(),
        attributes: [(
            aruna_core::user::validation::EMAIL_HASH_ATTRIBUTE.to_string(),
            "hash".to_string(),
        )]
        .into(),
    };
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: actor.clone(),
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-3".to_string(),
        name: "Aruna Admin".to_string(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        email_hash: Some("hash".to_string()),
        email: None,
        create_new: false,
    });

    let turn = answer_subject(&mut operation, Some(user_id));
    assert!(matches!(turn, Next::Call(IoCall::Read(_))));
    let value = existing_user.to_bytes(&actor).unwrap();
    assert_eq!(
        operation.next(IoResult::Values(vec![Some(value.into())])),
        Ok(Next::Done(existing_user))
    );
}

#[test]
fn stores_initial_email() {
    let realm_id = aruna_core::structs::identity::realm::RealmId([4u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let mut operation = ResolveOidcOperation::new(ResolveOidcInput {
        actor: actor.clone(),
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-email".to_string(),
        name: "Alice Example".to_string(),
        user_id,
        email_hash: Some("verified-hash".to_string()),
        email: Some("  alice@example.org  ".to_string()),
        create_new: true,
    });
    let writes = write_call(answer_subject(&mut operation, None));
    let user_write = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::USER_KEYSPACE)
        .unwrap();
    let stored_user = User::from_bytes(user_write.2.as_ref()).unwrap();
    assert_eq!(
        stored_user
            .attributes
            .get(super::EMAIL_ATTRIBUTE)
            .map(String::as_str),
        Some("alice@example.org")
    );
    assert_eq!(
        stored_user
            .attributes
            .get(super::EMAIL_HASH_ATTRIBUTE)
            .map(String::as_str),
        Some("verified-hash")
    );
    let state_write = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE)
        .unwrap();
    let state: AdminDocumentState = postcard::from_bytes(state_write.2.as_ref()).unwrap();
    assert_eq!(state.applied_event_ids.len(), 4);

    // Control characters in email are ignored instead of failing registration.
    let mut bad = ResolveOidcOperation::new(ResolveOidcInput {
        actor,
        issuer: "https://issuer.example".to_string(),
        subject_id: "subject-bad-email".to_string(),
        name: "Bob".to_string(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        email_hash: None,
        email: Some("bob\n@example.org".to_string()),
        create_new: true,
    });
    let writes = write_call(answer_subject(&mut bad, None));
    let user_write = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == aruna_core::keyspaces::USER_KEYSPACE)
        .unwrap();
    let stored_user = User::from_bytes(user_write.2.as_ref()).unwrap();
    assert!(!stored_user.attributes.contains_key(super::EMAIL_ATTRIBUTE));
}
