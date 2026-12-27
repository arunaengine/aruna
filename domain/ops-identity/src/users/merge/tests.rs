//! Merge decisions and transitions, tested without I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    MergeError, MergeOutcome, MergeState, MergeUsersConfig, MergeUsersOperation, Phase, plan,
};
use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentOperation, AdminDocumentTarget, KnownClocks,
};
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::events::{Event, SubOperationEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, FEDERATION_KEYSPACE, ONBOARDING_KEYSPACE, SUBJECT_INDEX_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::link::alias_claims_key;
use aruna_core::operation::Operation;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::storage_entries::subject_index_value;
use aruna_core::structs::identity::auth::{
    Actor, AuthContext, Permission, Role, SessionKind, SessionRef,
};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, MERGED_PREFIX, SERVICE_GROUP_ATTRIBUTE,
};
use byteview::ByteView;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;
use ulid::Ulid;

const NOW: u64 = 1_000_000;
const REALM: RealmId = RealmId([9u8; 32]);

fn id(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), REALM)
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[9u8; 32]).public()
}

fn actor(user_id: UserId) -> Actor {
    Actor {
        node_id: node(),
        user_id,
        realm_id: REALM,
    }
}

fn portal(user_id: UserId) -> AuthContext {
    AuthContext {
        user_id,
        realm_id: REALM,
        path_restrictions: None,
        session: Some(SessionRef {
            sid: Ulid::generate().to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        }),
    }
}

fn user(seed: u8, subjects: &[&str]) -> User {
    User {
        user_id: id(seed),
        name: format!("user {seed}"),
        subject_ids: subjects.iter().map(ToString::to_string).collect(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    }
}

fn config(survivor: UserId, merged: UserId) -> MergeUsersConfig {
    MergeUsersConfig {
        actor: actor(survivor),
        survivor: portal(survivor),
        survivor_login: Some(NOW - 10),
        survivor_token: None,
        merged: portal(merged),
        merged_login: Some(NOW - 10),
        merged_live: true,
        merged_token: None,
        vault_deadline: Duration::from_secs(1),
        now: NOW,
    }
}

fn bytes(user: &User) -> Option<Value> {
    Some(user.to_bytes(&actor(user.user_id)).unwrap().into())
}

fn read(values: Vec<Option<Value>>) -> IoResult {
    IoResult::Values(values)
}

fn role(name: &str, permission: Permission, users: &[UserId]) -> Role {
    Role {
        role_id: Ulid::generate(),
        name: name.to_string(),
        permissions: HashMap::from([("/realm/g/1/**".to_string(), permission)]),
        assigned_users: users.iter().copied().collect::<HashSet<_>>(),
    }
}

fn roles(list: Vec<Role>) -> HashMap<Ulid, Role> {
    list.into_iter().map(|role| (role.role_id, role)).collect()
}

type Turn = Result<Next<MergeOutcome>, MergeError>;

fn writes(turn: &Turn) -> Vec<(&'static str, ByteView, ByteView)> {
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes.clone(),
        _ => panic!("expected a batch write"),
    }
}

fn written<'a>(
    rows: &'a [(&'static str, ByteView, ByteView)],
    key_space: &str,
    key: &[u8],
) -> &'a ByteView {
    &rows
        .iter()
        .find(|(space, row_key, _)| *space == key_space && row_key.as_ref() == key)
        .unwrap_or_else(|| panic!("no row in {key_space}"))
        .2
}

#[test]
fn refuses_unmergeable_accounts() {
    let survivor = user(1, &[]);
    assert_eq!(
        plan::check_accounts(&survivor, &survivor),
        Err(MergeError::SameAccount)
    );
    let mut inactive = user(2, &[]);
    inactive
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    assert_eq!(
        plan::check_accounts(&survivor, &inactive),
        Err(MergeError::Inactive)
    );
    let mut service = user(3, &[]);
    service.attributes.insert(
        SERVICE_GROUP_ATTRIBUTE.to_string(),
        Ulid::generate().to_string(),
    );
    assert_eq!(
        plan::check_accounts(&survivor, &service),
        Err(MergeError::ServiceAccount)
    );
    let mut other = user(4, &[]);
    other.user_id.realm_id = RealmId([3u8; 32]);
    assert_eq!(
        plan::check_accounts(&survivor, &other),
        Err(MergeError::OtherRealm)
    );
}

#[test]
fn repeat_is_recognized() {
    let survivor = user(1, &["subject"]);
    let mut merged = user(2, &[]);
    merged
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    merged.attributes.insert(
        MERGED_INTO_ATTRIBUTE.to_string(),
        survivor.user_id.to_string(),
    );
    assert_eq!(plan::check_accounts(&survivor, &merged), Ok(true));
}

fn paths(name: &str, entries: &[(&str, Permission)], users: &[UserId]) -> Role {
    Role {
        role_id: Ulid::generate(),
        name: name.to_string(),
        permissions: entries
            .iter()
            .map(|(path, permission)| (path.to_string(), permission.clone()))
            .collect(),
        assigned_users: users.iter().copied().collect(),
    }
}

#[test]
fn higher_role_wins() {
    let (survivor, merged) = (id(1), id(2));
    let member = role("member", Permission::READ, &[survivor]);
    let admin = role("admin", Permission::WRITE, &[merged]);
    let roles_up = roles(vec![member.clone(), admin.clone()]);
    let plans = plan::hand_over(&[&roles_up], &[], survivor, merged).unwrap();
    assert_eq!(plans, vec![(vec![admin.role_id], vec![admin.role_id])]);

    let admin = role("admin", Permission::WRITE, &[survivor]);
    let member = role("member", Permission::READ, &[merged]);
    let roles_down = roles(vec![member.clone(), admin]);
    let plans = plan::hand_over(&[&roles_down], &[], survivor, merged).unwrap();
    assert_eq!(plans, vec![(Vec::new(), vec![member.role_id])]);
}

#[test]
fn deny_follows_grant() {
    // B reads everything but the secret; A gets the deny too, never more than B had.
    let (survivor, merged) = (id(1), id(2));
    let all = paths("all", &[("/r/g/1/**", Permission::READ)], &[merged]);
    let secret = paths(
        "no-secret",
        &[("/r/g/1/secret/**", Permission::DENY)],
        &[merged],
    );
    let roles = roles(vec![all.clone(), secret.clone()]);
    let plans = plan::hand_over(&[&roles], &[], survivor, merged).unwrap();
    let mut expected = vec![all.role_id, secret.role_id];
    expected.sort();
    assert_eq!(plans[0].0, expected);
}

#[test]
fn realm_deny_follows() {
    let (survivor, merged) = (id(1), id(2));
    let deny = paths(
        "no-secret",
        &[("/r/g/1/secret/**", Permission::DENY)],
        &[merged],
    );
    let grant = paths("all", &[("/r/g/1/**", Permission::WRITE)], &[merged]);
    let (realm, group) = (roles(vec![deny.clone()]), roles(vec![grant.clone()]));
    let plans = plan::hand_over(&[&realm, &group], &[], survivor, merged).unwrap();
    assert_eq!(plans[0].0, vec![deny.role_id]);
    assert_eq!(plans[1].0, vec![grant.role_id]);
}

#[test]
fn own_deny_refused() {
    // Moving the deny would cut A's own access, and dropping it would widen B's: refuse.
    let (survivor, merged) = (id(1), id(2));
    let own = paths(
        "own",
        &[("/r/g/1/secret/**", Permission::READ)],
        &[survivor],
    );
    let all = paths("all", &[("/r/g/1/**", Permission::WRITE)], &[merged]);
    let secret = paths(
        "no-secret",
        &[("/r/g/1/secret/**", Permission::DENY)],
        &[merged],
    );
    let roles = roles(vec![own, all, secret]);
    assert_eq!(
        plan::hand_over(&[&roles], &[], survivor, merged),
        Err(MergeError::RoleConflict("no-secret".to_string()))
    );
}

#[test]
fn foreign_deny_refused() {
    // A realm deny moving with B's grant would cut A's access in a group only A is in.
    let (survivor, merged) = (id(1), id(2));
    let deny = paths("no-groups", &[("/r/g/**", Permission::DENY)], &[merged]);
    let grant = paths("g1", &[("/r/g/1/**", Permission::READ)], &[merged]);
    let own = paths("own", &[("/r/g/2/**", Permission::WRITE)], &[survivor]);
    let realm = roles(vec![deny, grant]);
    let other = roles(vec![own]);
    assert_eq!(
        plan::hand_over(&[&realm], &[&other], survivor, merged),
        Err(MergeError::RoleConflict("no-groups".to_string()))
    );
}

#[test]
fn late_deny_refused() {
    // The grant was handed over before; its deny arrived only now and must not vanish.
    let (survivor, merged) = (id(1), id(2));
    let all = paths("all", &[("/r/g/1/**", Permission::WRITE)], &[survivor]);
    let deny = |path| paths("no-secret", &[(path, Permission::DENY)], &[merged]);
    let late = roles(vec![all.clone(), deny("/r/g/1/secret/**")]);
    assert_eq!(
        plan::refuse_late(&[&late], &[], survivor, merged),
        Err(MergeError::RoleConflict("no-secret".to_string()))
    );
    let elsewhere = roles(vec![all, deny("/r/g/2/**")]);
    let unrelated = plan::refuse_late(&[&elsewhere], &[], survivor, merged);
    assert_eq!(unrelated, Ok(()));
}

#[test]
fn unrelated_deny_stays() {
    let (survivor, merged) = (id(1), id(2));
    let data = paths("data", &[("/r/g/1/data/**", Permission::READ)], &[merged]);
    let other = paths("no-other", &[("/r/g/2/**", Permission::DENY)], &[merged]);
    let documents = roles(vec![data.clone(), other.clone()]);
    let plans = plan::hand_over(&[&documents], &[], survivor, merged).unwrap();
    // The deny stays with the older account, for a grant that may still arrive.
    assert_eq!(plans[0], (vec![data.role_id], vec![data.role_id]));
    let late = paths("late", &[("/r/g/2/**", Permission::READ)], &[merged]);
    let mut expected = vec![other.role_id, late.role_id];
    expected.sort();
    let documents = roles(vec![other, late]);
    let plans = plan::hand_over(&[&documents], &[], survivor, merged).unwrap();
    assert_eq!(plans[0], (expected.clone(), expected));
    // One that would only limit what the survivor has already goes, so a repeat finds nothing late.
    let own = paths("own", &[("/r/g/3/**", Permission::READ)], &[survivor]);
    let deny = paths("no-raw", &[("/r/g/3/raw/**", Permission::DENY)], &[merged]);
    let documents = roles(vec![own, deny.clone()]);
    let plans = plan::hand_over(&[&documents], &[], survivor, merged).unwrap();
    assert_eq!(plans[0], (Vec::new(), vec![deny.role_id]));
}

#[test]
fn copies_missing_attributes() {
    let mut survivor = user(1, &[]);
    survivor
        .attributes
        .insert("ui.theme".to_string(), "dark".to_string());
    let mut merged = user(2, &[]);
    merged
        .attributes
        .insert("ui.theme".to_string(), "light".to_string());
    merged
        .attributes
        .insert("orcid".to_string(), "0000-0002-1825-0097".to_string());
    merged
        .attributes
        .insert(format!("{MERGED_PREFIX}{}", Ulid::nil()), id(5).to_string());
    assert_eq!(
        plan::copied_attributes(&survivor, &merged),
        (
            vec![("orcid".to_string(), "0000-0002-1825-0097".to_string())],
            Vec::new()
        )
    );
}

#[test]
fn copies_what_fits() {
    // A full survivor takes what fits; merge markers never count towards its own attributes.
    let mut survivor = user(1, &[]);
    for index in 0..127 {
        survivor
            .attributes
            .insert(format!("own.{index:03}"), "x".to_string());
    }
    for seed in 3..6 {
        survivor.attributes.insert(
            format!("{MERGED_PREFIX}{}", id(seed).user_ulid),
            id(seed).to_string(),
        );
    }
    let mut merged = user(2, &[]);
    for key in ["a", "b", "c"] {
        merged.attributes.insert(key.to_string(), "y".to_string());
    }
    let (copied, skipped) = plan::copied_attributes(&survivor, &merged);
    assert_eq!(copied, vec![("a".to_string(), "y".to_string())]);
    assert_eq!(skipped, vec!["b".to_string(), "c".to_string()]);
    survivor.attributes.extend(copied);
    let counted = aruna_core::user::validation::counted_attributes(survivor.attributes.keys());
    assert_eq!(
        aruna_core::user::validation::validate_attribute_count(counted),
        Ok(())
    );
}

#[test]
fn claims_reach_survivor() {
    let claims = plan::moved_claims(BTreeSet::from([id(2)]), id(1), id(2));
    assert_eq!(claims, BTreeSet::from([id(1)]));
}

#[test]
fn stale_login_refused() {
    let mut stale = config(id(1), id(2));
    stale.survivor_login = Some(NOW - 600);
    let mut operation = MergeUsersOperation::new(stale);
    assert_eq!(operation.first().err(), Some(MergeError::StaleLogin));

    let mut other = config(id(1), id(2));
    other.merged.realm_id = RealmId([3u8; 32]);
    let mut operation = MergeUsersOperation::new(other);
    assert_eq!(operation.first().err(), Some(MergeError::OtherRealm));
}

#[test]
fn cut_token_refused() {
    let mut cut = config(id(1), id(2));
    cut.merged_live = false;
    let mut operation = MergeUsersOperation::new(cut);
    operation.first().unwrap();
    let accounts = read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]);
    assert_eq!(
        operation.next(accounts).err(),
        Some(MergeError::TokenInvalid)
    );
}

/// The answer of a vault read.
fn vault(result: Result<Vec<[u8; 32]>, String>) -> IoResult {
    IoResult::Event(Box::new(Event::SubOperation(
        SubOperationEvent::VaultHeld { result },
    )))
}

/// A merge whose accounts hold vaults with the given payload digests, after both vault reads.
fn vaults(merged: [u8; 32], survivor: [u8; 32]) -> (MergeUsersOperation, Turn) {
    let mut operation = MergeUsersOperation::new(config(id(1), id(2)));
    operation.first().unwrap();
    let turn = operation.next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(vault(Ok(vec![merged])));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(vault(Ok(vec![[9u8; 32], survivor])));
    (operation, turn)
}

#[test]
fn held_vault_refused() {
    let (_, turn) = vaults([1u8; 32], [2u8; 32]);
    assert_eq!(turn.err(), Some(MergeError::VaultPresent));
}

#[test]
fn copied_vault_accepted() {
    // The portal copied the sealed vault unchanged to the survivor, so the merge goes on.
    let (operation, turn) = vaults([1u8; 32], [1u8; 32]);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, MergeState::Transaction);
}

/// The merge transaction of a merge with `config`, before its first call.
fn writer(config: MergeUsersConfig) -> MergeUsersOperation {
    MergeUsersOperation {
        phase: Phase::Write,
        ..MergeUsersOperation::new(config)
    }
}

/// Answers the cutoff folded into the merge transaction, with `realm` as the realm config.
fn cut_off(operation: &mut MergeUsersOperation, realm: Option<Value>) -> Turn {
    let turn = staged_cutoff(operation, realm);
    if operation.state != MergeState::RecheckVault {
        return turn;
    }
    operation.next(vault(Ok(Vec::new()))).unwrap();
    no_secrets(operation)
}

/// Answers the read of the merged account's named secrets with none.
fn no_secrets(operation: &mut MergeUsersOperation) -> Turn {
    assert_eq!(operation.state, MergeState::CheckSecrets);
    operation.next(read(vec![None])).unwrap();
    operation.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    })
}

/// Answers the cutoff only, up to the vault read that follows it.
fn staged_cutoff(operation: &mut MergeUsersOperation, realm: Option<Value>) -> Turn {
    let mut config = Some(read(vec![realm, None]));
    let mut turn = operation.first();
    while operation.state == MergeState::JoinedCutoff {
        let result = match turn {
            Ok(Next::Call(IoCall::Read(_))) => config.take().expect("one config read"),
            Ok(Next::Call(IoCall::Page { .. })) => IoResult::Page {
                rows: Vec::new(),
                next: None,
            },
            Ok(Next::Call(IoCall::Write(_) | IoCall::Delete(_))) => IoResult::Done,
            other => return other,
        };
        turn = operation.next(result);
    }
    turn
}

#[test]
fn late_save_refused() {
    // The checks found payload 1 on the survivor; a device of the merged account then saved
    // payload 5, acknowledged before the cutoff reached the holders.
    let (checked, _) = vaults([1u8; 32], [1u8; 32]);
    assert_eq!(checked.vault, vec![[1u8; 32]]);
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    let realm_bytes: Option<Value> = Some(realm.to_bytes(&actor(id(1))).unwrap().into());
    let staged = |vault: Vec<[u8; 32]>| {
        let mut operation = MergeUsersOperation {
            vault,
            ..writer(config(id(1), id(2)))
        };
        let turn = staged_cutoff(&mut operation, realm_bytes.clone());
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(operation.state, MergeState::RecheckVault);
        operation
    };

    let mut operation = staged(checked.vault.clone());
    let late = operation.next(vault(Ok(vec![[1u8; 32], [5u8; 32]])));
    assert_eq!(late.err(), Some(MergeError::VaultPresent));

    // A first save after the checks found no vault is refused the same way.
    let mut operation = staged(Vec::new());
    let late = operation.next(vault(Ok(vec![[5u8; 32]])));
    assert_eq!(late.err(), Some(MergeError::VaultPresent));

    let mut operation = staged(checked.vault);
    let unchanged = operation.next(vault(Ok(vec![[1u8; 32]])));
    assert!(matches!(unchanged, Ok(Next::Call(IoCall::Read(_)))));
    let clean = no_secrets(&mut operation);
    assert!(matches!(clean, Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(operation.state, MergeState::ReadDocuments);
}

#[test]
fn failed_cutoff_aborts() {
    // Without the realm config the cutoff fails, and its error aborts the merge transaction.
    let mut operation = writer(config(id(1), id(2)));
    let failed = cut_off(&mut operation, None);
    assert!(matches!(failed, Err(MergeError::Cutoff(_))));

    let mut operation = MergeUsersOperation::new(config(id(1), id(2)));
    operation.first().unwrap();
    operation
        .next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]))
        .unwrap();
    operation.next(vault(Ok(Vec::new()))).unwrap();
    let error = || MergeError::Cutoff("capacity".to_string());
    let failed = IoResult::Child(ChildOutcome::new(Err::<MergeOutcome, _>(error())));
    assert_eq!(operation.next(failed).err(), Some(error()));
}

/// The config reducer state naming `pinned` as merge coordinator, if any.
fn pin(pinned: Option<NodeId>) -> Option<Value> {
    let mut state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id: REALM });
    if let Some(node_id) = pinned {
        state
            .apply_operation(
                &actor(id(1)),
                AdminDocumentOperation::MergeCoordinatorSet { node_id },
                ulid::Ulid::generate(),
            )
            .unwrap();
    }
    Some(reducer_state_entry(&state).unwrap().2)
}

#[test]
fn only_coordinator_merges() {
    // Another management node is pinned, or none is: this node refuses before any write.
    let other = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    realm.ensure_node(other, RealmNodeKind::Management);
    for pinned in [Some(other), None] {
        let realm_bytes: Option<Value> = Some(realm.to_bytes(&actor(id(1))).unwrap().into());
        let mut operation = writer(config(id(1), id(2)));
        let reads = cut_off(&mut operation, realm_bytes.clone());
        assert!(matches!(reads, Ok(Next::Call(IoCall::Read(_)))));
        let mut values = vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))];
        values.extend([None, None, None, None, realm_bytes, pin(pinned), None, None]);
        assert_eq!(
            operation.next(read(values)).err(),
            Some(MergeError::NotCoordinator)
        );
    }
}

#[test]
fn pinned_node_coordinates() {
    // An unknown pinned node stays pinned, never absent; a known demoted one has left.
    use super::Coordinator;
    let other = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    let state = |pinned| {
        aruna_core::reducer::decode_reducer_state(pin(Some(pinned)).unwrap().as_ref()).unwrap()
    };
    assert_eq!(
        super::coordinator(&realm, Some(&state(node()))),
        Coordinator::Pinned(node())
    );
    assert_eq!(
        super::coordinator(&realm, Some(&state(other))),
        Coordinator::Pinned(other)
    );
    assert_eq!(super::coordinator(&realm, None), Coordinator::Unpinned);
    realm.ensure_node(other, RealmNodeKind::Server);
    assert_eq!(
        super::coordinator(&realm, Some(&state(other))),
        Coordinator::Left
    );
}

#[test]
fn repeat_cuts_off() {
    let mut merged = user(2, &[]);
    merged
        .attributes
        .insert(MERGED_INTO_ATTRIBUTE.to_string(), id(1).to_string());
    merged
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    let mut repeat = config(id(1), id(2));
    repeat.merged_live = false;
    repeat.merged_login = None;
    let mut operation = MergeUsersOperation::new(repeat);
    operation.first().unwrap();
    let turn = operation.next(read(vec![bytes(&user(1, &["s"])), bytes(&merged)]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, MergeState::Transaction);
    let expected = operation.empty_outcome(true);
    let done = IoResult::Child(ChildOutcome::new(Ok::<_, MergeError>(expected.clone())));
    let Ok(Next::Done(outcome)) = operation.next(done) else {
        panic!("expected the repeat outcome");
    };
    assert_eq!(outcome, expected);
}

// Changes of the status of one of the accounts contradict, although it is stored as active. The
// merge is refused in its transaction, as for an account that is switched off.
#[test]
fn contradicted_account_refused() {
    let (a, b) = (id(1), id(2));
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    let realm: Option<Value> = Some(realm.to_bytes(&actor(a)).unwrap().into());
    let path = format!("user.attributes.{DEACTIVATED_ATTRIBUTE}");
    for contradicted in [None, Some(a), Some(b)] {
        let states = [a, b].map(|user_id| {
            let mut state = AdminDocumentState::new(AdminDocumentTarget::User { user_id });
            if contradicted == Some(user_id) {
                let mut contradiction = aruna_core::testing::admin_conflict(&path, 13, 14);
                contradiction.values[0].value = Some("true".to_string());
                contradiction.values[1].value = None;
                state.conflicts.insert(path.clone(), contradiction);
            }
            Some(reducer_state_entry(&state).unwrap().2)
        });
        let mut operation = writer(config(a, b));
        cut_off(&mut operation, realm.clone()).unwrap();
        let mut values = vec![bytes(&user(1, &[])), bytes(&user(2, &[]))];
        values.extend(states);
        let pinned = pin(Some(node()));
        values.extend([None, None, realm.clone(), pinned, None, None]);
        operation.next(read(values)).unwrap();
        let groups = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        operation.next(groups).unwrap();
        let staged = operation.next(read(Vec::new()));
        match contradicted {
            None => assert!(matches!(staged, Ok(Next::Call(IoCall::Write(_))))),
            Some(_) => assert_eq!(staged, Err(MergeError::Inactive)),
        }
    }
}

/// Drives a full merge: B holds a subject, a group role, a device, a secondary of its own and
/// linked logins of two realms, one of which A has a login of already.
#[test]
fn merge_moves_everything() {
    let (a, b, c) = (id(1), id(2), id(3));
    let foreign =
        |seed: u8, realm: u8| UserId::new(Ulid::from_bytes([seed; 16]), RealmId([realm; 32]));
    let (moved, own, freed) = (foreign(1, 1), foreign(3, 2), foreign(2, 2));
    let mut survivor = user(1, &["subject-a"]);
    survivor.alias_user_ids.insert(own);
    let mut merged = user(2, &["subject-b"]);
    merged.alias_user_ids.extend([moved, freed]);
    merged
        .attributes
        .insert("orcid".to_string(), "0000-0002-1825-0097".to_string());
    merged
        .attributes
        .insert(format!("{MERGED_PREFIX}{}", c.user_ulid), c.to_string());
    let mut secondary = user(3, &[]);
    secondary
        .attributes
        .insert(MERGED_INTO_ATTRIBUTE.to_string(), b.to_string());
    let device = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    realm.ensure_node(device, RealmNodeKind::User { owner: b });
    let admin = role("admin", Permission::WRITE, &[b]);
    let group_id = Ulid::from_bytes([7u8; 16]);
    let group = GroupAuthorizationDocument {
        group_id,
        roles: roles(vec![admin.clone()]),
        policies: Vec::new(),
    };
    let realm_bytes: Option<Value> = Some(realm.to_bytes(&actor(a)).unwrap().into());
    let mut config_state =
        AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id: REALM });
    let node_id = node();
    let kind = RealmNodeKind::Management;
    for op in [
        AdminDocumentOperation::ConfigNodeEnsured { node_id, kind },
        AdminDocumentOperation::MergeCoordinatorSet { node_id },
    ] {
        let event_id = Ulid::generate();
        config_state
            .apply_operation(&actor(a), op, event_id)
            .unwrap();
    }
    let mut realm_state = AdminDocumentState::new(AdminDocumentTarget::Realm { realm_id: REALM });
    realm_state.clock.advance(node_id, 7);
    let stored = |state| Some(reducer_state_entry(state).unwrap().2);

    let mut operation = MergeUsersOperation::new(config(a, b));
    operation.first().unwrap();
    operation
        .next(read(vec![bytes(&survivor), bytes(&merged)]))
        .unwrap();
    let write = operation.next(vault(Ok(Vec::new())));
    assert!(matches!(write, Ok(Next::Call(IoCall::Child(_)))));

    // The cutoff is written first, inside the merge transaction.
    let mut operation = writer(config(a, b));
    let reads = cut_off(&mut operation, realm_bytes.clone());
    assert!(matches!(reads, Ok(Next::Call(IoCall::Read(_)))));
    let scan = operation.next(read(vec![
        bytes(&survivor),
        bytes(&merged),
        None,
        None,
        None,
        None,
        realm_bytes,
        stored(&config_state),
        None,
        stored(&realm_state),
    ]));
    assert!(matches!(
        scan,
        Ok(Next::Call(IoCall::Page { space, .. })) if space == AUTH_KEYSPACE
    ));
    operation
        .next(IoResult::Page {
            rows: vec![(
                ByteView::from(group_id.to_bytes().to_vec()),
                group.to_bytes(&actor(b)).unwrap().into(),
            )],
            next: None,
        })
        .unwrap();
    // Group state, the secondary's row, state and revision, then the subject's claims and index
    // and the claims of each linked login.
    let linked: Value = postcard::to_allocvec(&BTreeSet::from([b])).unwrap().into();
    let staged = operation.next(read(vec![
        None,
        bytes(&secondary),
        None,
        None,
        None,
        Some(subject_index_value(b)),
        Some(linked.clone()),
        Some(linked),
    ]));
    let rows = writes(&staged);
    // The merge moves the devices and touches no enrollment secret.
    assert!(
        rows.iter()
            .all(|(space, _, _)| *space != ONBOARDING_KEYSPACE)
    );

    let stored = |user_id: UserId| {
        let target = DocumentTarget::User { user_id };
        User::from_bytes(written(
            &rows,
            target.storage_keyspace(),
            &target.storage_key(),
        ))
        .unwrap()
    };
    let (a_after, b_after, c_after) = (stored(a), stored(b), stored(c));
    assert!(a_after.subject_ids.iter().any(|item| item == "subject-b"));
    assert_eq!(a_after.merged_user_ids(), vec![b, c]);
    assert_eq!(
        a_after.attributes.get("orcid").map(String::as_str),
        Some("0000-0002-1825-0097")
    );
    assert!(b_after.subject_ids.is_empty() && b_after.is_deactivated());
    assert_eq!(b_after.merged_into(), Some(a));
    assert!(b_after.merged_user_ids().is_empty());
    assert_eq!(c_after.merged_into(), Some(a));
    assert_eq!(
        written(&rows, SUBJECT_INDEX_KEYSPACE, b"subject-b"),
        &subject_index_value(a)
    );
    // A linked login opens A from now on; one of a realm A has a login of is free again.
    assert_eq!(a_after.alias_user_ids, HashSet::from([moved, own]));
    assert!(b_after.alias_user_ids.is_empty());
    let claims = written(&rows, FEDERATION_KEYSPACE, &alias_claims_key(&moved));
    let claims: BTreeSet<UserId> = postcard::from_bytes(claims).unwrap();
    assert_eq!(claims, BTreeSet::from([a]));
    let freed = (
        FEDERATION_KEYSPACE,
        ByteView::from(alias_claims_key(&freed)),
    );
    assert!(operation.batch.deletes.contains(&freed));

    let group_target = DocumentTarget::GroupAuthorization { group_id };
    let group_after = GroupAuthorizationDocument::from_bytes(written(
        &rows,
        AUTH_KEYSPACE,
        &group_target.storage_key(),
    ))
    .unwrap();
    let admin_after = &group_after.roles[&admin.role_id];
    assert!(admin_after.assigned_users.contains(&a));
    assert!(!admin_after.assigned_users.contains(&b));

    let config_target = DocumentTarget::RealmConfig { realm_id: REALM };
    let realm_after = RealmConfigDocument::from_bytes(written(
        &rows,
        config_target.storage_keyspace(),
        &config_target.storage_key(),
    ))
    .unwrap();
    let owner = realm_after
        .nodes
        .iter()
        .find(|node| node.node_id == device.to_string())
        .and_then(|node| node.kind.owner());
    assert_eq!(owner, Some(a));

    // Every change but that of the config names what this node knew before the merge.
    let events: Vec<_> = rows
        .iter()
        .filter(|(space, _, _)| *space == SYNC_OUTBOX_KEYSPACE)
        .filter_map(|(_, _, value)| postcard::from_bytes::<DocumentOutboxRecord>(value).ok())
        .filter_map(|record| match record.event {
            DocumentOutboxEvent::AdminOperation { event, .. } => Some(*event),
            _ => None,
        })
        .collect();
    let known = KnownClocks {
        nodes: AdminDocumentClock::default().with_observed(node(), 1),
        rights: realm_state.clock.clone(),
        group: None,
    };
    for event in &events {
        let named = event.target.names_clocks().then(|| known.clone());
        assert_eq!(event.known_clocks, named, "{:?}", event.target);
    }

    // The group grant is authored by B, so peers check that B held the role.
    let grant = events
        .iter()
        .find(|event| {
            matches!(event.op, AdminDocumentOperation::GroupAssignmentAdded { user_id, .. } if user_id == a)
        })
        .expect("the role grant is queued");
    assert_eq!(grant.actor.user_id, b);

    let mut turn = operation.next(IoResult::Done);
    // Stale deletes and the fence read come before the epoch marks of the encrypted buckets.
    let turn = loop {
        turn = match turn {
            Ok(Next::Call(IoCall::Delete(keys))) => {
                assert!(keys.iter().all(|(space, _)| *space != ONBOARDING_KEYSPACE));
                operation.next(IoResult::Done)
            }
            Ok(Next::Call(IoCall::Write(rows))) => {
                assert!(
                    rows.iter()
                        .all(|(space, _, _)| *space != ONBOARDING_KEYSPACE)
                );
                operation.next(IoResult::Done)
            }
            Ok(Next::Call(IoCall::Read(_))) => operation.next(read(Vec::new())),
            Ok(Next::Call(IoCall::Page { .. })) => operation.next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            }),
            other => break other,
        };
    };
    // Only the drain timer runs after the commit, and a lost one leaves the outbox retryable.
    let Ok(Next::Then {
        output: outcome,
        calls,
    }) = turn
    else {
        panic!("expected the outcome with the drain wake");
    };
    assert_eq!(calls.len(), 1);
    assert_eq!(
        (
            outcome.subjects,
            outcome.groups,
            outcome.devices,
            outcome.secondaries
        ),
        (1, 1, 1, 1)
    );
    assert!(!outcome.repeated);
}

/// Runs a handoff to `target` on this node, the config pinning `pinned`, up to its write.
fn hand_off(target: NodeId, pinned: Option<NodeId>) -> Result<Option<NodeId>, MergeError> {
    hand_off_in(target, pinned, &[])
}

/// As [`hand_off`], with `extra` nodes of the given kinds in the realm config.
fn hand_off_in(
    target: NodeId,
    pinned: Option<NodeId>,
    extra: &[(NodeId, RealmNodeKind)],
) -> Result<Option<NodeId>, MergeError> {
    use super::handoff::{HandoffConfig, HandoffWrite};
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    realm.ensure_node(target, RealmNodeKind::Management);
    for (node_id, kind) in extra {
        realm.ensure_node(*node_id, kind.clone());
    }
    let mut write = HandoffWrite::new(HandoffConfig {
        actor: actor(id(1)),
        auth_context: portal(id(1)),
        node_id: target,
    });
    write.first().unwrap();
    let realm_bytes = Some(realm.to_bytes(&actor(id(1))).unwrap().into());
    let writes = match write.next(read(vec![realm_bytes, pin(pinned)])) {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        Err(error) => return Err(error),
        _ => panic!("expected the handoff write"),
    };
    let state = writes
        .iter()
        .find(|(space, _, _)| *space == aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE)
        .map(|(_, _, value)| aruna_core::reducer::decode_reducer_state(value).unwrap())
        .unwrap();
    Ok(state.materialized_merge_coordinator())
}

#[test]
fn handoff_needs_permission() {
    // A denied check refuses the handoff; an allowed one hands it to the write transaction.
    use super::handoff::{HandoffConfig, HandoffOperation};
    use aruna_core::errors::AuthorizationError;
    let handoff = || {
        let mut operation = HandoffOperation::new(HandoffConfig {
            actor: actor(id(1)),
            auth_context: portal(id(1)),
            node_id: node(),
        });
        operation.first().unwrap();
        operation
    };
    let allowed =
        |allowed| IoResult::Child(ChildOutcome::new(Ok::<_, AuthorizationError>(allowed)));
    assert_eq!(
        handoff().next(allowed(false)).err(),
        Some(MergeError::Unauthorized)
    );
    let mut operation = handoff();
    let write = operation.next(allowed(true));
    assert!(matches!(write, Ok(Next::Call(IoCall::Child(_)))));
    let finished = IoResult::Child(ChildOutcome::new(Ok::<_, MergeError>(Some(()))));
    assert!(matches!(operation.next(finished), Ok(Next::Done(()))));
}

#[test]
fn coordinator_hands_off() {
    // The pinned node hands on; an administrator names one only while none is recorded or the
    // recorded one has left management. An unknown recorded node is never replaced here.
    let target = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let old = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    assert_eq!(hand_off(target, Some(node())), Ok(Some(target)));
    assert_eq!(hand_off(target, None), Ok(Some(target)));
    assert_eq!(
        hand_off(target, Some(target)),
        Err(MergeError::NotCoordinator)
    );
    assert_eq!(hand_off(target, Some(old)), Err(MergeError::NotCoordinator));
    let demoted = [(old, RealmNodeKind::Server)];
    assert_eq!(hand_off_in(target, Some(old), &demoted), Ok(Some(target)));
}

fn signed_head(
    seed: u8,
    user_id: UserId,
    rev: u8,
    predecessors: &[u8],
    payload: Option<&str>,
) -> aruna_core::structs::identity::user::vault::VaultRevision {
    use aruna_core::structs::identity::user::vault::VaultRevision;
    use aruna_core::structs::placement::record::PlacementRef;
    let secret = iroh::SecretKey::from_bytes(&[seed; 32]);
    let mut head = VaultRevision {
        realm_id: REALM,
        user_id,
        revision_id: Ulid::from_bytes([rev; 16]),
        predecessors: predecessors
            .iter()
            .map(|id| Ulid::from_bytes([*id; 16]))
            .collect(),
        payload: payload.map(str::to_string),
        node_id: secret.public(),
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    head.signature = Some(secret.sign(&head.signing_bytes().unwrap()));
    head
}

fn vault_config(peers: &[NodeId]) -> Value {
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), peers.len().max(1) as u32);
    realm.seed_default_placement();
    for peer in peers {
        realm.ensure_node(*peer, RealmNodeKind::Management);
    }
    realm.to_bytes(&actor(id(1))).unwrap().into()
}

type VaultPeer<'a> =
    &'a mut dyn FnMut(
        NodeId,
        aruna_core::effects::VaultQuery,
    )
        -> Result<Vec<aruna_core::structs::identity::user::vault::VaultRevision>, ()>;

fn step_vault(
    effect: aruna_core::effects::Effect,
    config_bytes: &Value,
    local_rows: &[(aruna_core::types::Key, Value)],
    peer_reply: VaultPeer<'_>,
) -> Event {
    use aruna_core::effects::{Effect, IterStart, NetEffect, StorageEffect};
    use aruna_core::events::{
        GroupEvent, GroupResult, MetadataAnswer, NetEvent, PeerRequestError, StorageEvent,
    };
    use aruna_core::metadata::protocol::{
        MetadataTransportMessage, decode_message, encode_message,
    };
    use aruna_core::structs::identity::user::vault::VaultRecords;

    match effect {
        Effect::Storage(StorageEffect::BatchRead { reads, .. }) => {
            let values = reads
                .into_iter()
                .map(|(_, key)| (key, Some(config_bytes.clone())))
                .collect();
            Event::Storage(StorageEvent::BatchReadResult { values })
        }
        Effect::Storage(StorageEffect::Iter {
            prefix,
            start,
            limit,
            ..
        }) => {
            let mut rows: Vec<_> = local_rows
                .iter()
                .filter(|(key, _)| {
                    prefix
                        .as_ref()
                        .is_none_or(|pref| key.starts_with(pref.as_ref()))
                        && match &start {
                            None => true,
                            Some(IterStart::After(after)) => key > after,
                            Some(IterStart::At(at)) => key >= at,
                            Some(IterStart::Before(_)) => {
                                unreachable!("no read goes backwards here")
                            }
                        }
                })
                .take(limit + 1)
                .cloned()
                .collect();
            let next_start_after = if rows.len() > limit {
                rows.truncate(limit);
                rows.last().map(|(key, _)| key.clone())
            } else {
                None
            };
            Event::Storage(StorageEvent::IterResult {
                values: rows,
                next_start_after,
            })
        }
        Effect::Net(NetEffect::MetadataRequest(req)) => {
            let MetadataTransportMessage::FetchVaultRecords { query, .. } =
                decode_message(&req.frame).unwrap()
            else {
                panic!("expected vault fetch");
            };
            let result = match peer_reply(req.peer, query) {
                Ok(heads) => Ok(
                    encode_message(&MetadataTransportMessage::FetchedVaultRecords {
                        result: Ok(VaultRecords::Heads(heads)),
                    })
                    .unwrap(),
                ),
                Err(()) => Err(PeerRequestError::TimedOut),
            };
            Event::Net(NetEvent::MetadataAnswer(Box::new(MetadataAnswer {
                peer: req.peer,
                elapsed: Duration::ZERO,
                result,
            })))
        }
        Effect::Group(group) => {
            let mut results = Vec::with_capacity(group.members.len());
            for member in group.members {
                let ev = step_vault(member, config_bytes, local_rows, peer_reply);
                results.push(GroupResult::Done(Box::new(ev)));
            }
            Event::Group(GroupEvent::Finished { results })
        }
        Effect::SubOperation(mut sub) => {
            let mut effects = sub.start();
            while !sub.is_complete() {
                let eff = effects.into_iter().next().expect("sub effect");
                let ev = step_vault(eff, config_bytes, local_rows, peer_reply);
                effects = sub.step(ev);
            }
            sub.finalize()
        }
        other => panic!("unexpected vault effect: {other:?}"),
    }
}

/// Drives a vault check child against local rows and per-peer vault answers.
fn drive_vault(
    turn: Turn,
    config_bytes: &Value,
    local_rows: &[(aruna_core::types::Key, Value)],
    peer_reply: VaultPeer<'_>,
) -> IoResult {
    let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
        panic!("expected vault check child");
    };
    let mut effects = child.start();
    while !child.is_complete() {
        let eff = effects.into_iter().next().expect("vault effect");
        let ev = step_vault(eff, config_bytes, local_rows, peer_reply);
        effects = child.step(ev);
    }
    IoResult::Event(Box::new(child.finalize()))
}

#[test]
fn stale_holder_refused() {
    // Returning stale holder has orig; peer accepted newer; primary copied only orig -> refused.
    let (a, b) = (id(1), id(2));
    let peer = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let cfg = vault_config(&[node(), peer]);
    let orig = signed_head(9, b, 1, &[], Some("orig"));
    let newer = signed_head(4, b, 2, &[1], Some("newer"));
    let copied = signed_head(9, a, 3, &[], Some("orig"));
    let local_rows = vec![
        (orig.target().storage_key(), orig.to_bytes().unwrap().into()),
        (
            copied.target().storage_key(),
            copied.to_bytes().unwrap().into(),
        ),
    ];

    let mut operation = MergeUsersOperation::new(config(a, b));
    operation.first().unwrap();
    let check_b = operation.next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]));
    let b_res = drive_vault(check_b, &cfg, &local_rows, &mut |_, _| {
        Ok(vec![newer.clone()])
    });
    let check_a = operation.next(b_res);
    let a_res = drive_vault(check_a, &cfg, &local_rows, &mut |_, _| {
        Ok(vec![copied.clone()])
    });
    assert_eq!(operation.next(a_res).err(), Some(MergeError::VaultPresent));
    assert_ne!(operation.state, MergeState::Transaction);

    // When the peer holder does not answer, the merge fails unavailable instead of committing.
    let mut unavailable = MergeUsersOperation::new(config(a, b));
    unavailable.first().unwrap();
    let check_b = unavailable.next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]));
    let b_res = drive_vault(check_b, &cfg, &local_rows, &mut |_, _| Err(()));
    assert!(matches!(unavailable.next(b_res), Err(MergeError::Vault(_))));
}

#[test]
fn fresh_copy_accepted() {
    // Opposite case: primary holds the newer payload the peer accepted, so merge proceeds.
    let (a, b) = (id(1), id(2));
    let peer = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let cfg = vault_config(&[node(), peer]);
    let orig = signed_head(9, b, 1, &[], Some("orig"));
    let newer = signed_head(4, b, 2, &[1], Some("newer"));
    let copied = signed_head(9, a, 3, &[], Some("newer"));
    let local_rows = vec![
        (orig.target().storage_key(), orig.to_bytes().unwrap().into()),
        (
            copied.target().storage_key(),
            copied.to_bytes().unwrap().into(),
        ),
    ];

    let mut operation = MergeUsersOperation::new(config(a, b));
    operation.first().unwrap();
    let check_b = operation.next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]));
    let b_res = drive_vault(check_b, &cfg, &local_rows, &mut |_, _| {
        Ok(vec![newer.clone()])
    });
    let check_a = operation.next(b_res);
    let a_res = drive_vault(check_a, &cfg, &local_rows, &mut |_, _| {
        Ok(vec![copied.clone()])
    });
    let turn = operation.next(a_res);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, MergeState::Transaction);
}

#[test]
fn paged_vault_checked() {
    // 33 ordered heads on B: first 32 hold "same", 33rd holds "extra"; A holds only "same".
    let (a, b) = (id(1), id(2));
    let cfg = vault_config(&[node()]);
    let mut local_rows: Vec<_> = (1..=33u8)
        .map(|rev| {
            let payload = if rev == 33 { "extra" } else { "same" };
            let head = signed_head(9, b, rev, &[], Some(payload));
            (head.target().storage_key(), head.to_bytes().unwrap().into())
        })
        .collect();
    let copied = signed_head(9, a, 1, &[], Some("same"));
    local_rows.push((
        copied.target().storage_key(),
        copied.to_bytes().unwrap().into(),
    ));
    local_rows.sort_by(|left, right| left.0.cmp(&right.0));

    let mut operation = MergeUsersOperation::new(config(a, b));
    operation.first().unwrap();
    let check_b = operation.next(read(vec![bytes(&user(1, &[])), bytes(&user(2, &["s"]))]));
    let b_res = drive_vault(check_b, &cfg, &local_rows, &mut |_, _| {
        panic!("single holder asks no peer")
    });
    let check_a = operation.next(b_res);
    let a_res = drive_vault(check_a, &cfg, &local_rows, &mut |_, _| {
        panic!("single holder asks no peer")
    });
    assert_eq!(operation.next(a_res).err(), Some(MergeError::VaultPresent));
    assert_ne!(operation.state, MergeState::Transaction);
}

#[test]
fn repeat_moves_late() {
    // A delayed group assignment lands on B after the first merge; repeating moves it to A.
    let (a, b) = (id(1), id(2));
    let manager = iroh::SecretKey::from_bytes(&[5u8; 32]).public();
    let manager_actor = Actor {
        node_id: manager,
        user_id: id(8),
        realm_id: REALM,
    };
    let group_id = Ulid::from_bytes([7u8; 16]);
    let target = AdminDocumentTarget::Group { group_id };
    let editor = role("editor", Permission::READ, &[]);
    let mut peer_state = AdminDocumentState::new(target.clone());
    let seed_event = peer_state
        .apply_operation(
            &manager_actor,
            AdminDocumentOperation::GroupRoleAdded {
                role_id: editor.role_id,
            },
            Ulid::from_bytes([10u8; 16]),
        )
        .unwrap();
    let mut coord_state = AdminDocumentState::new(target);
    coord_state.apply(&seed_event).unwrap();

    // Manager commits the assignment while the coordinator is away and merges B into A first.
    let delayed = peer_state
        .apply_operation(
            &manager_actor,
            AdminDocumentOperation::GroupAssignmentAdded {
                role_id: editor.role_id,
                user_id: b,
            },
            Ulid::from_bytes([11u8; 16]),
        )
        .unwrap();
    // Now the delayed assignment arrives on the coordinator after the initial merge finished.
    coord_state.apply(&delayed).unwrap();
    let mut late_editor = editor.clone();
    late_editor.assigned_users.insert(b);
    let group = GroupAuthorizationDocument {
        group_id,
        roles: roles(vec![late_editor]),
        policies: Vec::new(),
    };

    let mut merged = user(2, &[]);
    merged
        .attributes
        .insert(MERGED_INTO_ATTRIBUTE.to_string(), a.to_string());
    merged
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    realm.ensure_node(manager, RealmNodeKind::Management);
    let realm_bytes: Option<Value> = Some(realm.to_bytes(&actor(a)).unwrap().into());

    let mut repeat = config(a, b);
    repeat.merged_live = false;
    repeat.merged_login = None;
    let mut operation = MergeUsersOperation {
        phase: Phase::Write,
        repeated: true,
        ..MergeUsersOperation::new(repeat)
    };
    let reads = staged_cutoff(&mut operation, realm_bytes.clone());
    assert!(matches!(reads, Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(operation.state, MergeState::ReadDocuments);
    let scan = operation.next(read(vec![
        bytes(&user(1, &["s"])),
        bytes(&merged),
        None,
        None,
        None,
        None,
        realm_bytes,
        pin(Some(node())),
        None,
        None,
    ]));
    assert!(matches!(
        scan,
        Ok(Next::Call(IoCall::Page { space, .. })) if space == AUTH_KEYSPACE
    ));
    let details = operation.next(IoResult::Page {
        rows: vec![(
            ByteView::from(group_id.to_bytes().to_vec()),
            group.to_bytes(&actor(b)).unwrap().into(),
        )],
        next: None,
    });
    assert!(matches!(details, Ok(Next::Call(IoCall::Read(ref r))) if r.len() == 1));
    let state_bytes = Some(reducer_state_entry(&coord_state).unwrap().2);
    let staged = operation.next(read(vec![state_bytes]));
    let rows = writes(&staged);

    let group_target = DocumentTarget::GroupAuthorization { group_id };
    let group_after = GroupAuthorizationDocument::from_bytes(written(
        &rows,
        AUTH_KEYSPACE,
        &group_target.storage_key(),
    ))
    .unwrap();
    let role_after = &group_after.roles[&editor.role_id];
    assert!(role_after.assigned_users.contains(&a));
    assert!(!role_after.assigned_users.contains(&b));

    // Replicating the emitted admin events converges the peer's reducer to A holding the role.
    let emitted: Vec<_> = rows
        .iter()
        .filter(|(space, _, _)| *space == SYNC_OUTBOX_KEYSPACE)
        .filter_map(|(_, _, value)| postcard::from_bytes::<DocumentOutboxRecord>(value).ok())
        .filter_map(|record| match record.event {
            DocumentOutboxEvent::AdminOperation { event, .. } => Some(*event),
            _ => None,
        })
        .collect();
    assert_eq!(emitted.len(), 2);
    assert_eq!(emitted[0].actor.user_id, b);
    assert_eq!(emitted[1].actor.user_id, b);
    for event in &emitted {
        peer_state.apply(event).unwrap();
    }
    let assigned = peer_state.materialized_group_assignments();
    assert!(assigned[&editor.role_id].contains(&a));
    assert!(!assigned[&editor.role_id].contains(&b));

    let mut turn = operation.next(IoResult::Done);
    let turn = loop {
        turn = match turn {
            Ok(Next::Call(IoCall::Read(_))) => operation.next(read(Vec::new())),
            Ok(Next::Call(IoCall::Page { .. })) => operation.next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            }),
            Ok(Next::Call(IoCall::Write(_) | IoCall::Delete(_))) => operation.next(IoResult::Done),
            other => break other,
        };
    };
    let Ok(Next::Then { output, .. }) = turn else {
        panic!("expected repeat commit with outbox wake");
    };
    assert!(output.repeated);
    assert_eq!(output.groups, 1);
}

#[test]
fn repeat_refuses_conflict() {
    // Opposite case: a delayed deny that overlaps A's own grant is still refused on repeat.
    let (a, b) = (id(1), id(2));
    let group_id = Ulid::from_bytes([8u8; 16]);
    let own = paths("own", &[("/r/g/1/secret/**", Permission::READ)], &[a]);
    let all = paths("all", &[("/r/g/1/**", Permission::WRITE)], &[b]);
    let deny = paths("no-secret", &[("/r/g/1/secret/**", Permission::DENY)], &[b]);
    let group = GroupAuthorizationDocument {
        group_id,
        roles: roles(vec![own, all, deny]),
        policies: Vec::new(),
    };
    let mut merged = user(2, &[]);
    merged
        .attributes
        .insert(MERGED_INTO_ATTRIBUTE.to_string(), a.to_string());
    merged
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    let mut realm = RealmConfigDocument::new(REALM, Vec::new(), 3);
    realm.ensure_node(node(), RealmNodeKind::Management);
    let realm_bytes: Option<Value> = Some(realm.to_bytes(&actor(a)).unwrap().into());

    let mut repeat = config(a, b);
    repeat.merged_live = false;
    repeat.merged_login = None;
    let mut operation = MergeUsersOperation {
        phase: Phase::Write,
        repeated: true,
        ..MergeUsersOperation::new(repeat)
    };
    staged_cutoff(&mut operation, realm_bytes.clone()).unwrap();
    operation
        .next(read(vec![
            bytes(&user(1, &["s"])),
            bytes(&merged),
            None,
            None,
            None,
            None,
            realm_bytes,
            pin(Some(node())),
            None,
            None,
        ]))
        .unwrap();
    operation
        .next(IoResult::Page {
            rows: vec![(
                ByteView::from(group_id.to_bytes().to_vec()),
                group.to_bytes(&actor(b)).unwrap().into(),
            )],
            next: None,
        })
        .unwrap();
    assert_eq!(
        operation.next(read(vec![None])).err(),
        Some(MergeError::RoleConflict("no-secret".to_string()))
    );
}
