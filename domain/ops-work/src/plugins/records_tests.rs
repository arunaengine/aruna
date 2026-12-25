//! Tests the install record decisions as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::user::id::UserId;

use super::*;
use crate::plugins::work::tests::sample_install;

fn config(expected: Option<u64>) -> InstallEntryConfig {
    let install = sample_install(Ulid::from_parts(1, 1));
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let actor = Actor {
        node_id: install.receiver,
        user_id: UserId::local(Ulid::from_parts(1, 2), realm_id),
        realm_id,
    };
    InstallEntryConfig {
        auth_context: AuthContext::from(&actor),
        actor,
        install_id: install.install_id,
        group_id: install.group_id,
        expected,
        install: Some(install),
        audit: None,
        proven: BTreeSet::new(),
    }
}

/// The rows of the check: the rights of the realm and those of the group, whose admin is `admin`.
fn rights(admin: UserId) -> IoResult {
    IoResult::Values(group_rights(config(None).group_id, admin))
}

fn group_rights(group_id: GroupId, admin: UserId) -> Vec<Option<Value>> {
    let config = config(None);
    let (actor, realm_id) = (&config.actor, config.actor.realm_id);
    let realm = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let group = GroupAuthorizationDocument::default_group_doc(admin, realm_id, group_id);
    let rows = [realm.to_bytes(actor), group.to_bytes(actor)];
    rows.map(|row| Some(row.unwrap().into())).into()
}

#[test]
fn checks_before_reading() {
    // The record must raise the revision the caller read by one.
    let mut skipped = InstallEntryOperation::new(config(Some(4)));
    assert_eq!(skipped.first(), Err(RecordError::Mismatch));
    let mut write = InstallEntryOperation::new(config(None));
    assert_eq!(
        write.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    // The check reads its rows by itself: a child would run outside of the transaction.
    let Ok(Next::Call(IoCall::Read(check))) = write.first() else {
        panic!("the check reads the rights");
    };
    assert!(check.iter().all(|(space, _)| *space == AUTH_KEYSPACE));
    let mut refused = InstallEntryOperation::new(config(None));
    refused.first().unwrap();
    assert_eq!(
        refused.next(rights(UserId::local(
            Ulid::from_parts(9, 9),
            config(None).actor.realm_id
        ))),
        Err(RecordError::Unauthorized)
    );
    let Ok(Next::Call(IoCall::Read(reads))) = write.next(rights(config(None).actor.user_id)) else {
        panic!("an allowed caller reads the config and its reducer state");
    };
    assert_eq!(reads.len(), 2);
    let missing = IoResult::Values(vec![None, None]);
    assert_eq!(write.next(missing), Err(RecordError::ConfigMissing));
}

#[test]
fn conflict_stays_storage() {
    assert_eq!(
        RecordError::from(IoError::Conflict),
        RecordError::StorageError(StorageError::TransactionConflict)
    );
    assert!(InstallEntryOperation::is_conflict(&RecordError::from(
        IoError::Conflict
    )));
}

#[test]
fn drains_after_commit() {
    let config = config(None);
    let install = config.install.clone();
    let drain = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
    let finish = InstallEntryOperation::new(config).finish();
    assert_eq!(
        finish,
        Next::Then {
            output: install,
            calls: drain
        }
    );
}

#[test]
fn removed_path_refused() {
    let none = BTreeSet::new();
    assert_eq!(entry_admits(&InstallEntry::Absent, true, &none), Ok(()));
    let deleted = InstallEntry::Settled(None);
    // A delayed retry with the original id finds the deletion and writes nothing.
    assert_eq!(
        entry_admits(&deleted, true, &none),
        Err(RecordError::Retired)
    );
    let live = InstallEntry::Settled(Some(Box::new(sample_install(Ulid::from_parts(1, 1)))));
    assert_eq!(entry_admits(&live, true, &none), Ok(()));
}

// A deletion that settles a conflict between groups needs the right for each of them, still in the
// transaction that stores it.
#[test]
fn checks_every_group() {
    let admin = config(None).actor.user_id;
    let stranger = UserId::local(Ulid::from_parts(9, 9), config(None).actor.realm_id);
    for (second, is_allowed) in [(admin, true), (stranger, false)] {
        let mut config = config(None);
        config.install = None;
        let groups = [config.group_id, Ulid::from_bytes([8; 16])];
        config.proven = groups.into();
        let mut write = InstallEntryOperation::new(config);
        let Ok(Next::Call(IoCall::Read(reads))) = write.first() else {
            panic!("the check reads the rights");
        };
        assert_eq!(reads.len(), 4);
        let rows = [
            group_rights(groups[0], admin),
            group_rights(groups[1], second),
        ];
        match write.next(IoResult::Values(rows.concat())) {
            Ok(Next::Call(IoCall::Read(_))) => assert!(is_allowed),
            answer => assert_eq!(
                (answer, is_allowed),
                (Err(RecordError::Unauthorized), false)
            ),
        }
    }
}

#[test]
fn conflict_resolves_deletion() {
    let (a, mut b) = (
        sample_install(Ulid::from_parts(1, 1)),
        sample_install(Ulid::from_parts(1, 1)),
    );
    b.group_id = Ulid::from_bytes([8; 16]);
    let conflict = InstallEntry::Conflict {
        deletion: true,
        installs: vec![a.clone(), b.clone()],
    };
    // No write may settle the replacement over the deletion.
    let all = BTreeSet::from([a.group_id, b.group_id]);
    assert_eq!(
        entry_admits(&conflict, true, &all),
        Err(RecordError::Retired)
    );
    // The resolving deletion needs every candidate group proven.
    let one = BTreeSet::from([a.group_id]);
    assert_eq!(
        entry_admits(&conflict, false, &one),
        Err(RecordError::Unproven)
    );
    assert_eq!(entry_admits(&conflict, false, &all), Ok(()));
    let values = InstallEntry::Conflict {
        deletion: false,
        installs: vec![a, b],
    };
    assert_eq!(entry_admits(&values, true, &BTreeSet::new()), Ok(()));
}
