//! Tests user updates: attributes, sync sidecar, audit, deactivation, scopes and fences.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::UserWritten;
use super::{Step, UpdateUserError, UpdateUserInput, UpdateUserOperation, UserWrite};
use crate::auth::known_clocks::clock_reads;
use aruna_core::admin_documents::{AdminDocumentClock, AdminDocumentDot, AdminDocumentTarget};
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentSyncRevision, DocumentTarget,
};
use aruna_core::errors::AuthorizationError;
use aruna_core::keyspaces::{
    DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminConflict, AdminDocumentState};
use aruna_core::storage_entries::{reducer_conflict_key, reducer_state_key, sync_revision_key};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use ulid::Ulid;

type Turn = Result<Next<UserWritten>, UpdateUserError>;

fn actor(realm_id: RealmId, user_id: UserId) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        user_id,
        realm_id,
    }
}

fn auth_context(realm_id: RealmId, user_id: UserId) -> AuthContext {
    AuthContext::new(user_id, realm_id)
}

fn input(realm_id: RealmId, caller_id: UserId, user_id: UserId) -> UpdateUserInput {
    UpdateUserInput {
        actor: actor(realm_id, caller_id),
        auth_context: auth_context(realm_id, caller_id),
        self_realm_id: realm_id,
        user_id: user_id.to_string(),
        name: Some("Alice Updated".to_string()),
        set_attributes: HashMap::from([
            ("orcid".to_string(), "0000-0002-1825-0097".to_string()),
            ("department".to_string(), "biology".to_string()),
        ]),
        remove_attributes: vec!["old".to_string()],
        system: false,
        alias: None,
        subject: None,
    }
}

fn stored_user(user_id: UserId) -> User {
    User {
        user_id,
        name: "Alice".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: HashMap::from([
            ("old".to_string(), "remove-me".to_string()),
            ("department".to_string(), "physics".to_string()),
        ]),
    }
}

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

fn document_revision(seed: u8, generation: u64) -> DocumentSyncRevision {
    DocumentSyncRevision {
        generation,
        event_id: Ulid::from_bytes([seed; 16]),
        actor: node(seed),
        updated_at_ms: generation,
    }
}

fn conflict(path: &str, first_seed: u8, second_seed: u8) -> AdminConflict {
    aruna_core::testing::admin_conflict(path, first_seed, second_seed)
}

fn conflict_state(user_id: UserId) -> AdminDocumentState {
    let name_first = dot(11);
    let name_second = dot(12);
    let title_first = dot(13);
    let title_second = dot(14);
    let mut clock = AdminDocumentClock::default();
    for dot in [name_first, name_second, title_first, title_second] {
        clock.advance(dot.origin_node_id, dot.origin_seq);
    }

    AdminDocumentState {
        target: AdminDocumentTarget::User { user_id },
        clock,
        applied_event_ids: BTreeSet::from([
            name_first.event_id,
            name_second.event_id,
            title_first.event_id,
            title_second.event_id,
        ]),
        user_attributes: BTreeMap::new(),
        conflicts: BTreeMap::from([
            ("user.name".to_string(), conflict("user.name", 11, 12)),
            (
                "user.attributes.title".to_string(),
                conflict("user.attributes.title", 13, 14),
            ),
        ]),
        user_name: None,
        user_subject_ids: BTreeMap::new(),
        equivalent_value_dots: BTreeMap::new(),
        revocation_floor: 0,
        revocation_next_expiry: None,
    }
}

/// The user transaction of `input`, as the update runs it after its checks.
fn write(input: UpdateUserInput) -> UserWrite {
    let target = UserId::from_string(&input.user_id).unwrap();
    UserWrite::new(input, target)
}

/// The transaction of `input` answered with the stored `user`, its state, its revision and the
/// realm config, nothing known of the realm, and then the rows of an alias or a subject.
fn read_user(input: UpdateUserInput, user: &User, rows: Vec<Option<Value>>) -> (UserWrite, Turn) {
    let mut operation = write(input);
    operation.first().unwrap();
    let owner = actor(user.user_id.realm_id, user.user_id);
    let mut values = vec![Some(user.to_bytes(&owner).unwrap().into())];
    values.extend(rows);
    // Nothing is known of the realm.
    values.splice(4..4, [None, None]);
    let turn = operation.next(IoResult::Values(values));
    (operation, turn)
}

fn writes(turn: Turn) -> Vec<(KeySpace, Key, Value)> {
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        other => panic!("expected the user write, got {other:?}"),
    }
}

fn row<'a>(writes: &'a [(KeySpace, Key, Value)], space: &str) -> &'a Value {
    &writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == space)
        .unwrap()
        .2
}

#[test]
fn stale_claim_ignored() {
    // A merge elsewhere may leave the merged account's claim here for a while.
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let owner = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let merged = UserId::local(Ulid::from_bytes([5u8; 16]), realm_id);
    let mut user = stored_user(owner);
    user.subject_ids.push("subject".to_string());
    let claims = postcard::to_allocvec(&BTreeSet::from([owner, merged])).unwrap();
    let rows = [Some(ByteView::from(claims)), None];
    assert_eq!(super::attach_subject(&mut user, "subject", &rows), Ok(None));
    assert_eq!(
        super::attach_subject(&mut user, "other", &rows),
        Err(UpdateUserError::SubjectClaimed)
    );
}

#[test]
fn attach_needs_coordinator() {
    // An attach commits only on the pinned merge coordinator, whatever routed it here.
    use aruna_core::admin_documents::AdminDocumentOperation;
    use aruna_core::storage_entries::reducer_state_entry;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let local = actor(realm_id, user_id);
    let other = node(5);
    let mut realm = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    realm.ensure_node(local.node_id, RealmNodeKind::Management);
    realm.ensure_node(other, RealmNodeKind::Management);
    let realm_bytes = ByteView::from(realm.to_bytes(&local).unwrap());
    let pinned = |node_id| {
        let config = AdminDocumentTarget::RealmConfig { realm_id };
        let mut state = AdminDocumentState::new(config);
        let pin = AdminDocumentOperation::MergeCoordinatorSet { node_id };
        state
            .apply_operation(&local, pin, ulid::Ulid::generate())
            .unwrap();
        reducer_state_entry(&state).unwrap().2
    };
    for (coordinator, refused) in [(other, true), (local.node_id, false)] {
        let request = UpdateUserInput {
            name: None,
            set_attributes: HashMap::new(),
            remove_attributes: Vec::new(),
            system: true,
            subject: Some("subject".to_string()),
            ..input(realm_id, user_id, user_id)
        };
        let rows = vec![
            None,
            None,
            Some(realm_bytes.clone()),
            None,
            None,
            Some(pinned(coordinator)),
        ];
        let (_, turn) = read_user(request, &stored_user(user_id), rows);
        if refused {
            assert_eq!(turn, Err(UpdateUserError::NotCoordinator));
        } else {
            assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
        }
    }
}

#[test]
fn updates_user_attributes() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let original = stored_user(user_id);
    // A caller updating itself needs no permission check.
    let mut checked = UpdateUserOperation::new(input(realm_id, user_id, user_id));
    assert!(matches!(checked.first(), Ok(Next::Call(IoCall::Child(_)))));

    let mut operation = write(input(realm_id, user_id, user_id));
    assert_eq!(operation.transaction(), TransactionMode::Write);
    let target = AdminDocumentTarget::User { user_id };
    let document = DocumentTarget::User { user_id };
    let Ok(Next::Call(IoCall::Read(reads))) = operation.first() else {
        panic!("expected the user reads");
    };
    assert_eq!(reads.len(), 6);
    assert_eq!(reads[0].0, USER_KEYSPACE);
    assert_eq!(reads[0].1.as_ref(), user_id.to_bytes().as_slice());
    assert_eq!(reads[1].0, DOCUMENT_STATE_KEYSPACE);
    assert_eq!(reads[1].1, reducer_state_key(&target));
    assert_eq!(reads[2].0, SYNC_REVISION_KEYSPACE);
    assert_eq!(reads[2].1, sync_revision_key(&document));
    assert_eq!(reads[3].0, REALM_CONFIG_KEYSPACE);
    assert_eq!(reads[4..], clock_reads(realm_id));

    let values = vec![
        Some(original.to_bytes(&actor(realm_id, user_id)).unwrap().into()),
        None,
        None,
        None,
        None,
        None,
    ];
    let writes = writes(operation.next(IoResult::Values(values)));
    assert!(
        writes
            .iter()
            .all(|(keyspace, _, _)| *keyspace != DOCUMENT_CONFLICT_KEYSPACE)
    );
    let outbox_records: Vec<DocumentOutboxRecord> = writes
        .iter()
        .filter(|(keyspace, _, _)| *keyspace == SYNC_OUTBOX_KEYSPACE)
        .map(|(_, _, value)| postcard::from_bytes(value).unwrap())
        .collect();
    assert_eq!(outbox_records.len(), 4);
    assert!(
        outbox_records
            .iter()
            .all(|record| record.target == document)
    );
    assert!(outbox_records.iter().any(|record| matches!(
        &record.event,
        DocumentOutboxEvent::AdminOperation { event, .. } if matches!(
            &event.op,
            aruna_core::admin_documents::AdminDocumentOperation::UserNameSet { .. }
        )
    )));
    let updated = User::from_bytes(row(&writes, USER_KEYSPACE)).unwrap();
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(row(&writes, DOCUMENT_STATE_KEYSPACE)).unwrap();
    assert_eq!(updated.name, "Alice Updated");
    assert_eq!(
        updated.attributes.get("orcid").map(String::as_str),
        Some("0000-0002-1825-0097")
    );
    assert_eq!(
        updated.attributes.get("department").map(String::as_str),
        Some("biology")
    );
    assert!(!updated.attributes.contains_key("old"));
    assert_eq!(
        reducer_state.materialized_user_name(),
        Some(updated.name.clone())
    );
    assert_eq!(
        reducer_state
            .materialized_user_attributes()
            .get("department")
            .map(String::as_str),
        Some("biology")
    );
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Done((updated.clone(), true)))
    );

    // With admin events queued, the outbox drain wakes after the commit.
    checked.step = Step::Write;
    let written = Some((updated.clone(), true));
    let written = ChildOutcome::new(Ok::<_, UpdateUserError>(written));
    let Ok(Next::Then { output, calls }) = checked.next(IoResult::Child(written)) else {
        panic!("expected the user with the drain wake");
    };
    assert_eq!(output, updated);
    assert!(matches!(calls.as_slice(), [IoCall::Effect(_)]));
}

#[test]
fn writes_sync_sidecar() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let request = input(realm_id, user_id, user_id);
    let expected_actor = request.actor.clone();
    let document_target = DocumentTarget::User { user_id };
    let previous_revision = DocumentChange {
        base: None,
        current: document_revision(21, 42),
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    };
    let previous = Some(postcard::to_allocvec(&previous_revision).unwrap().into());
    // The run's stamp is the revision's time and, above the previous one, its generation.
    let mut operation = write(request);
    operation.stamp(5_000);
    operation.first().unwrap();
    let owner = actor(realm_id, user_id);
    let stored = stored_user(user_id).to_bytes(&owner).unwrap().into();
    let rows = vec![Some(stored), None, previous, None, None, None];
    let writes = writes(operation.next(IoResult::Values(rows)));
    let updated = User::from_bytes(row(&writes, USER_KEYSPACE)).unwrap();
    assert_eq!(updated.name, "Alice Updated");

    let (revision_key, revision): (_, DocumentChange) = writes
        .iter()
        .find(|(keyspace, _, _)| *keyspace == SYNC_REVISION_KEYSPACE)
        .map(|(_, key, value)| {
            (
                key,
                postcard::from_bytes(value).expect("revision sidecar decodes"),
            )
        })
        .expect("revision sidecar write exists");
    assert_eq!(revision_key, &sync_revision_key(&document_target));
    assert_eq!(revision.base, Some(previous_revision.current));
    assert_eq!(revision.current.actor, expected_actor.node_id);
    assert!(revision.current.generation > previous_revision.current.generation);
    assert_eq!(revision.current.generation, 5_000);
    assert_eq!(revision.current.updated_at_ms, 5_000);
    assert_eq!(revision.kind, DocumentChangeKind::Upsert);
}

#[test]
fn audit_shares_transaction() {
    use aruna_core::keyspaces::ADMIN_AUDIT_KEYSPACE;
    use aruna_core::structs::identity::admin_audit::{AdminAuditAction, AdminAuditRecord};
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let original = stored_user(user_id);
    let mut record = AdminAuditRecord::new(
        Ulid::from_parts(1, 1),
        AdminAuditAction::AccountDeactivated,
        user_id,
        user_id,
    );
    record.group_id = Some(Ulid::from_bytes([4u8; 16]));
    let mut operation = write(input(realm_id, user_id, user_id));
    operation.audit = Some(record.clone());
    operation.first().unwrap();
    let values = vec![
        Some(original.to_bytes(&actor(realm_id, user_id)).unwrap().into()),
        None,
        None,
        None,
        None,
        None,
    ];
    let writes = writes(operation.next(IoResult::Values(values)));
    assert!(writes.iter().any(|row| row.0 == USER_KEYSPACE));
    let audit: Vec<_> = writes
        .iter()
        .filter(|row| row.0 == ADMIN_AUDIT_KEYSPACE)
        .collect();
    assert_eq!(audit.len(), 2, "one realm row and one group row");
    assert_eq!(AdminAuditRecord::from_bytes(&audit[0].2).unwrap(), record);
}

#[test]
fn writes_reducer_conflicts() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let previous_state = conflict_state(user_id);
    let target = AdminDocumentTarget::User { user_id };
    let previous = Some(postcard::to_allocvec(&previous_state).unwrap().into());
    let request = input(realm_id, user_id, user_id);
    let (mut operation, turn) =
        read_user(request, &stored_user(user_id), vec![previous, None, None]);
    let writes = writes(turn);
    let conflict_writes: Vec<_> = writes
        .iter()
        .filter(|(keyspace, _, _)| *keyspace == DOCUMENT_CONFLICT_KEYSPACE)
        .collect();
    assert_eq!(conflict_writes.len(), 1);
    let conflict: AdminConflict = postcard::from_bytes(conflict_writes[0].2.as_ref()).unwrap();
    assert_eq!(conflict.path, "user.attributes.title");
    let updated = User::from_bytes(row(&writes, USER_KEYSPACE)).unwrap();
    let reducer_state: AdminDocumentState =
        postcard::from_bytes(row(&writes, DOCUMENT_STATE_KEYSPACE)).unwrap();

    assert_eq!(updated.name, "Alice Updated");
    assert_eq!(reducer_state.materialized_user_name(), Some(updated.name));
    assert_eq!(reducer_state.conflicts.len(), 1);
    assert!(
        reducer_state
            .conflicts
            .contains_key("user.attributes.title")
    );
    assert!(!reducer_state.conflicts.contains_key("user.name"));

    let deletes = vec![(
        DOCUMENT_CONFLICT_KEYSPACE,
        reducer_conflict_key(&target, "user.name"),
    )];
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(deletes)))
    );
    assert!(matches!(operation.next(IoResult::Done), Ok(Next::Done(_))));
}

#[test]
fn rejects_attribute_key() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let mut input = input(realm_id, user_id, user_id);
    input.remove_attributes = vec!["display name".to_string()];
    input.set_attributes.clear();
    let mut user = stored_user(user_id);

    assert_eq!(
        super::apply_updates(&mut user, &input),
        Err(UpdateUserError::InvalidAttributeKey(
            "display name".to_string()
        ))
    );
}

#[test]
fn deactivation_marks_due() {
    // Turning inactive marks encrypted buckets due inside the user transaction; a repeat
    // does not.
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let run = |stored: User| {
        let mut request = input(realm_id, user_id, user_id);
        request.set_attributes =
            HashMap::from([(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string())]);
        request.remove_attributes.clear();
        request.system = true;
        let (mut operation, turn) = read_user(request, &stored, vec![None, None, None]);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
        operation.next(IoResult::Done)
    };

    assert!(matches!(
        run(stored_user(user_id)),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let mut inactive = stored_user(user_id);
    inactive
        .attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    assert!(matches!(run(inactive), Ok(Next::Done(_))));
}

#[test]
fn contradicted_status_held() {
    // Changes of the status contradict, and the account is stored as active. A new name switches
    // it off here as on every other node, and marks encrypted buckets due.
    use aruna_core::storage_entries::reducer_state_entry;
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let path = format!("user.attributes.{DEACTIVATED_ATTRIBUTE}");
    let mut state = conflict_state(user_id);
    let mut contradiction = conflict(&path, 13, 14);
    contradiction.values[0].value = Some("true".to_string());
    contradiction.values[1].value = None;
    state.conflicts = BTreeMap::from([(path, contradiction)]);
    let state = reducer_state_entry(&state).unwrap().2;

    let stored = stored_user(user_id);
    let request = input(realm_id, user_id, user_id);
    let (mut operation, turn) = read_user(request, &stored, vec![Some(state), None, None]);
    let written = User::from_bytes(row(&writes(turn), USER_KEYSPACE)).unwrap();
    assert_eq!(written.name, "Alice Updated");
    assert!(written.is_deactivated());
    let marks = operation.next(IoResult::Done);
    assert!(matches!(marks, Ok(Next::Call(IoCall::Page { .. }))));
}

#[test]
fn reserved_needs_system() {
    // Account status and service ownership change only through their own operations.
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    let mut input = input(realm_id, user_id, user_id);
    input.remove_attributes = vec![DEACTIVATED_ATTRIBUTE.to_string()];
    input.set_attributes.clear();
    let mut user = stored_user(user_id);
    user.attributes
        .insert(DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());

    assert_eq!(
        super::apply_updates(&mut user, &input),
        Err(UpdateUserError::InvalidAttributeKey(
            DEACTIVATED_ATTRIBUTE.to_string()
        ))
    );
    input.system = true;
    assert_eq!(super::apply_updates(&mut user, &input), Ok(()));
    assert!(!user.is_deactivated());
}

#[test]
fn unauthorized_update_fails() {
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let caller_id = UserId::local(Ulid::from_bytes([4u8; 16]), realm_id);
    let user_id = UserId::local(Ulid::from_bytes([5u8; 16]), realm_id);
    let mut operation = UpdateUserOperation::new(input(realm_id, caller_id, user_id));
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let denied = ChildOutcome::new(Ok::<bool, AuthorizationError>(false));
    assert_eq!(
        operation.next(IoResult::Child(denied)),
        Err(UpdateUserError::Unauthorized)
    );
}

#[test]
fn rejects_scoped_update() {
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([7u8; 16]), realm_id);
    let mut input = input(realm_id, user_id, user_id);
    input.auth_context.path_restrictions = Some(Vec::new());
    let mut operation = UpdateUserOperation::new(input);
    assert_eq!(operation.first(), Err(UpdateUserError::Unauthorized));
}

/// A realm whose buckets are activated at generation one, so an update
/// resolves a generation and takes the user bucket's fence.
fn activated_config(
    realm_id: RealmId,
    actor: &Actor,
) -> aruna_core::structs::identity::realm::RealmConfigDocument {
    let mut config =
        aruna_core::structs::identity::realm::RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(
        actor.node_id,
        aruna_core::structs::identity::realm::RealmNodeKind::Server,
    );
    config
        .strategies
        .push(aruna_core::structs::placement::record::PlacementStrategy {
            strategy_id: Ulid::from_bytes([5; 16]),
            name: "default".to_string(),
            replica_count: Some(1),
            distinct_locations: false,
            affinity: Vec::new(),
            shard_count: 16,
        });
    config.default_strategy_id = Some(config.strategies[0].strategy_id);
    config.snapshot_candidate_map();
    config
}

/// Runs a user transaction to the bucket fence read and answers it with `closed`.
fn step_to_fence(realm_id: RealmId, user_id: UserId, closed: Option<u64>) -> Turn {
    let caller = actor(realm_id, user_id);
    let config = activated_config(realm_id, &caller);
    let rows = vec![None, None, Some(config.to_bytes(&caller).unwrap().into())];
    let request = input(realm_id, user_id, user_id);
    let (mut operation, turn) = read_user(request, &stored_user(user_id), rows);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(IoResult::Done) else {
        panic!("the transaction reads the bucket fence");
    };
    let values = reads
        .iter()
        .map(|_| {
            closed
                .map(|generation| aruna_core::types::Value::from(generation.to_be_bytes().to_vec()))
        })
        .collect();
    operation.next(IoResult::Values(values))
}

#[test]
fn update_takes_fence() {
    // An admitted user update commits only after taking the bucket's fence.
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    assert!(matches!(
        step_to_fence(realm_id, user_id, None),
        Ok(Next::Done(_))
    ));
}

#[test]
fn fence_rejects_user() {
    // The departing holder closed generation one: the update must not
    // commit a row the drained bucket can no longer publish.
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
    assert_eq!(
        step_to_fence(realm_id, user_id, Some(1)),
        Err(UpdateUserError::PlacementFenced)
    );
}
