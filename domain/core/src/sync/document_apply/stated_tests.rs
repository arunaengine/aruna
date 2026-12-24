//! Tests where the state of a whole document is installed and what it leaves alone.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use ulid::Ulid;

use super::super::fixtures::{node, realm, signer};
use super::super::plan_tests::{Stored, run};
use super::*;
use crate::admin_documents::{AdminDocumentOperation, AdminRoleDefinition};
use crate::auth::{bearer_token_hash, user_cutoff_expiry};
use crate::keyspaces::{
    ABE_DUE_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, FEDERATION_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE,
    SUBJECT_INDEX_KEYSPACE,
};
use crate::link::alias_claims_key;
use crate::reducer::AdminDocumentState;
use crate::reducer::paths::group_role_path;
use crate::storage_entries::subject_index_key;
use crate::structs::identity::auth::{Actor, Role};
use crate::structs::identity::realm::{MetadataReplicationConfig, RealmDiscoveryConfig};
use crate::structs::identity::user::User;
use crate::structs::storage::encryption::{BucketEncryption, EncryptionMode};
use crate::user::id::UserId;
use crate::user::validation::DEACTIVATED_ATTRIBUTE;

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

/// Who the decided changes let read: two members of a group and an account.
fn readers() -> (Role, [AdminDocumentState; 3]) {
    let group_id = Ulid::from_parts(4, 4);
    let roles = GroupAuthorizationDocument::default_group_doc(account(), realm(), group_id).roles;
    let role = (roles.into_values().find(|role| role.name == "admin")).unwrap();
    let role_id = role.role_id;
    let member = |seed| UserId::local(Ulid::from_parts(seed, 7), realm());
    let mut group = AdminDocumentState::new(AdminDocumentTarget::Group { group_id });
    let created = AdminDocumentOperation::GroupCreated {
        realm_id: realm(),
        display_name: "readers".to_string(),
        owner: account(),
    };
    let defined = AdminDocumentOperation::GroupRoleCreated {
        role: AdminRoleDefinition::from(&role),
    };
    let joined = |user_id| AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    for op in [created, defined, joined(member(1)), joined(member(2))] {
        next(&mut group, op);
    }
    let mut config =
        AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id: realm() });
    let settings = AdminDocumentOperation::ConfigSettingsSet {
        metadata_replication: MetadataReplicationConfig::new(1),
        discovery: RealmDiscoveryConfig::Dynamic {
            methods: Vec::new(),
        },
    };
    next(&mut config, settings);
    let mut user = user_state();
    let subject_id = "second login".to_string();
    next(
        &mut user,
        AdminDocumentOperation::SubjectIdAdded { subject_id },
    );
    (role, [group, config, user])
}

fn next(state: &mut AdminDocumentState, op: AdminDocumentOperation) {
    let actor = Actor {
        node_id: node(),
        user_id: account(),
        realm_id: realm(),
    };
    let event_id = Ulid::from_parts(state.applied_event_ids.len() as u64 + 20, 1);
    state.apply_operation(&actor, op, event_id).unwrap();
}

// The keys of encrypted buckets change if the decision takes readers away of whom this node had not
// heard. For anything else the buckets stay as they are, since an owner may have to unlock them.
#[test]
fn decision_marks_buckets() {
    let bucket_id = Ulid::from_parts(5, 5);
    let settings = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        bucket_id: Some(bucket_id),
        key_generation: 1,
        ..Default::default()
    };
    let (role, states) = readers();
    let role_id = role.role_id;
    let index = [&Ulid::from_parts(4, 4).to_bytes()[..], b"photos"].concat();
    let mut rows = Stored::new();
    rows.insert((GROUP_ENCRYPTED_KEYSPACE, index.into()), Key::from(&[][..]));
    let value = settings.to_bytes().unwrap().into();
    rows.insert(
        (BUCKET_ENCRYPTION_KEYSPACE, Key::from(&b"photos"[..])),
        value,
    );
    let marks = |rows: &Stored, states: &[AdminDocumentState]| {
        let decided = DecidedPlan {
            events: states
                .iter()
                .map(|state| plan(state.clone()).signed)
                .collect(),
            realm_id: realm(),
            deletes: Vec::new(),
            writes: Vec::new(),
        };
        let writes = run(decided, rows).writes;
        let due = writes
            .iter()
            .filter(|(space, _, _)| *space == ABE_DUE_KEYSPACE);
        due.map(|(_, key, _)| assert_eq!(key[..], bucket_id.to_bytes()))
            .count()
            > 0
    };
    assert!(!marks(&rows, &states), "all documents are new here");
    // A group that comes back alone later may have lost readers in between.
    let returned = run(plan(states[0].clone()), &rows).writes;
    assert!(
        returned
            .iter()
            .any(|(space, _, _)| *space == ABE_DUE_KEYSPACE)
    );
    for state in &states {
        for (space, key, value) in run(plan(state.clone()), &Stored::new()).writes {
            rows.insert((space, key), value);
        }
    }
    // The old release wrote logins in no order and knew a role that was only added by its id.
    let target = DocumentTarget::User { user_id: account() };
    let row = (rows.get_mut(&(target.storage_keyspace(), target.storage_key()))).unwrap();
    let mut user = User::from_bytes(row).unwrap();
    user.subject_ids.reverse();
    *row = postcard::to_allocvec(&user).unwrap().into();
    let mut bare = states[0].clone();
    let path = group_role_path(&role_id);
    bare.user_subject_ids.get_mut(&path).unwrap().value = Some(role_id.to_string());
    let (space, key, value) = reducer_state_entry(&bare).unwrap();
    rows.insert((space, key), value);
    assert!(!marks(&rows, &states));
    assert!(!marks(&rows, &states[1..]), "the group left with its shard");

    let member = |seed| UserId::local(Ulid::from_parts(seed, 7), realm());
    let after = |number: usize, op| {
        let mut states = states.clone();
        next(&mut states[number], op);
        marks(&rows, &states)
    };
    let user_id = member(3);
    let added = AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id };
    assert!(!after(0, added));
    let description = "another one".to_string();
    assert!(!after(
        1,
        AdminDocumentOperation::ConfigDescriptionSet { description }
    ));
    let user_id = member(2);
    let removed = AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id };
    assert!(after(0, removed));
    let key = DEACTIVATED_ATTRIBUTE.to_string();
    let value = "true".to_string();
    assert!(after(
        2,
        AdminDocumentOperation::UserAttributeSet { key, value }
    ));
    let revoked = |token_hash| AdminDocumentOperation::ConfigTokenRevoked {
        token_hash,
        expires_at: user_cutoff_expiry(100),
        token_owner: member(2),
    };
    assert!(!after(1, revoked(bearer_token_hash("one token"))));
    assert!(after(1, revoked(user_cutoff_hash(&member(2)))));
}
