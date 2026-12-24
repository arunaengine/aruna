//! Tests where the state of a whole document is installed and what it leaves alone.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use ulid::Ulid;

use super::super::fixtures::{node, realm, signer};
use super::super::plan_tests::{Stored, run};
use super::*;
use crate::admin_documents::AdminDocumentOperation;
use crate::keyspaces::{FEDERATION_KEYSPACE, SUBJECT_INDEX_KEYSPACE};
use crate::link::alias_claims_key;
use crate::reducer::AdminDocumentState;
use crate::storage_entries::subject_index_key;
use crate::structs::identity::auth::Actor;
use crate::structs::identity::user::User;
use crate::user::id::UserId;

fn account() -> UserId {
    UserId::local(Ulid::from_parts(6, 6), realm())
}

fn alias() -> UserId {
    UserId::local(Ulid::from_parts(8, 8), RealmId::from_bytes([9; 32]))
}

/// The state of a user with a login, a linked login and a name.
fn user_state() -> AdminDocumentState {
    let mut state = AdminDocumentState::new(AdminDocumentTarget::User { user_id: account() });
    let actor = Actor {
        node_id: node(),
        user_id: account(),
        realm_id: realm(),
    };
    let ops = [
        AdminDocumentOperation::UserNameSet {
            name: "Anna".to_string(),
        },
        AdminDocumentOperation::SubjectIdAdded {
            subject_id: "login".to_string(),
        },
        AdminDocumentOperation::UserAliasAdded { alias: alias() },
    ];
    for (number, op) in ops.into_iter().enumerate() {
        let event_id = Ulid::from_parts(number as u64 + 1, 1);
        state.apply_operation(&actor, op, event_id).unwrap();
    }
    state
}

fn plan(state: AdminDocumentState) -> StatePlan {
    let event = StateEvent {
        event_id: Ulid::from_parts(1, 9),
        realm_id: realm(),
        cut: 1,
        state,
    };
    StatePlan {
        target: event.sync_target(),
        signed: event.sign(&signer()).unwrap(),
        realm_id: realm(),
    }
}

// A node without a state gets the document with its login rows. What it refused before stays taken
// in, or changes that name it would wait for ever.
#[test]
fn empty_node_installs() {
    let mut refused = AdminDocumentState::new(user_state().target);
    let other = iroh::SecretKey::from_bytes(&[7; 32]).public();
    refused.clock.advance(other, 4);
    let (space, key, value) = reducer_state_entry(&refused).unwrap();
    for before in [Stored::new(), Stored::from([((space, key), value)])] {
        let ran = run(plan(user_state()), &before);
        assert_eq!(ran.output, Ok(Ok(true)));
        let written = |space: &str, key: &[u8]| {
            let row = ran.writes.iter();
            let mut row = row.filter(|(at, name, _)| *at == space && name.as_ref() == key);
            row.next().map(|(_, _, value)| value.clone())
        };
        let target = DocumentTarget::User { user_id: account() };
        let user = written(target.storage_keyspace(), &target.storage_key()).unwrap();
        let user = User::from_bytes(&user).unwrap();
        assert_eq!(user.name, "Anna");
        assert_eq!(user.subject_ids, ["login"]);
        assert!(user.alias_user_ids.contains(&alias()));
        assert!(written(SUBJECT_INDEX_KEYSPACE, &subject_index_key("login")).is_some());
        assert!(written(FEDERATION_KEYSPACE, &alias_claims_key(&alias())).is_some());
        let mut state = user_state();
        if !before.is_empty() {
            state.clock.advance(other, 4);
        }
        let (space, key, value) = reducer_state_entry(&state).unwrap();
        assert_eq!(written(space, &key), Some(value));
    }
}

// A node with a state keeps it, and an event of another target or key changes nothing.
#[test]
fn stored_state_stays() {
    let mut older = user_state();
    older.user_name = None;
    let (space, key, value) = reducer_state_entry(&older).unwrap();
    let before = Stored::from([((space, key), value)]);
    let ran = run(plan(user_state()), &before);
    assert_eq!(ran.output, Ok(Ok(false)));
    assert!(ran.writes.is_empty() && ran.deletes.is_empty());

    let mut moved = plan(user_state());
    moved.target = DocumentTarget::RealmConfig { realm_id: realm() };
    let mut forged = plan(user_state());
    forged.signed.payload.cut = 2;
    for plan in [moved, forged] {
        let ran = run(plan, &Stored::new());
        assert!(matches!(ran.output, Ok(Err(_))));
        assert!(ran.writes.is_empty());
    }
}

// The decided documents replace all the node had. What only an old one said goes too, such as the
// claim to a login that the account lost on another node.
#[test]
fn decision_replaces_documents() {
    let mut rows = Stored::new();
    let mut gone = AdminDocumentState::new(AdminDocumentTarget::Group {
        group_id: Ulid::from_parts(4, 4),
    });
    gone.applied_event_ids.insert(Ulid::from_parts(1, 1));
    let (space, key, value) = reducer_state_entry(&gone).unwrap();
    rows.insert((space, key.clone()), value);
    for (space, key, value) in run(plan(user_state()), &Stored::new()).writes {
        rows.insert((space, key), value);
    }
    let mut decided = user_state();
    let actor = Actor {
        node_id: node(),
        user_id: account(),
        realm_id: realm(),
    };
    let removals = [
        AdminDocumentOperation::UserAliasRemoved { alias: alias() },
        AdminDocumentOperation::SubjectIdRemoved {
            subject_id: "login".to_string(),
        },
    ];
    for (number, op) in removals.into_iter().enumerate() {
        let event_id = Ulid::from_parts(number as u64 + 10, 1);
        decided.apply_operation(&actor, op, event_id).unwrap();
    }
    let ran = run(
        DecidedPlan {
            events: vec![plan(decided.clone()).signed],
            realm_id: realm(),
            deletes: Vec::new(),
            writes: Vec::new(),
        },
        &rows,
    );
    ran.output.unwrap();
    rows.retain(|row, _| !ran.deletes.contains(row));
    for (space, key, value) in ran.writes {
        rows.insert((space, key), value);
    }
    let target = DocumentTarget::User { user_id: account() };
    let user = &rows[&(target.storage_keyspace(), target.storage_key())];
    assert_eq!(
        User::from_bytes(user).unwrap(),
        decided.whole_user(account())
    );
    let (space, key, value) = reducer_state_entry(&decided).unwrap();
    assert_eq!(rows.get(&(space, key)), Some(&value));
    // Only the account and its state are left.
    assert_eq!(rows.len(), 2, "{:?}", rows.keys());
}
