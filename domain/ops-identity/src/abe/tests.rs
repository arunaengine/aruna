//! Tests key requests and grant admission: snapshots, paged holders, conflicts and fences.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::permission_rules::{CollectedRole, PermissionRules};
use aruna_core::effects::BlobEffect;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::auth::{Permission, Role};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::abe::{AbeEffect, AbeParameters};
use aruna_core::structs::storage::encryption::{BucketKeyRecord, BucketKeyRef};

#[test]
fn foreign_user_starts() {
    // A federated user served by realm 1 requests keys there under the ordinary checks.
    let foreign = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), RealmId([9; 32]));
    let auth = AuthContext {
        user_id: foreign,
        realm_id: RealmId([1; 32]),
        path_restrictions: None,
        session: None,
    };
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let action = KeyAction::Request(KeyScope::Subtree("foo/".into()));
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    assert_eq!(operation.transaction(), TransactionMode::Write);
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
}

#[test]
fn listings_read_snapshot() {
    // Listings never open a write transaction; their sweep and the other actions do.
    let realm_id = RealmId([1; 32]);
    let user_id = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let auth = AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let mode = |action, sweep| {
        let operation = KeyOperation::new("bucket".into(), auth.clone(), node, action, 1);
        KeyOperation { sweep, ..operation }.transaction()
    };
    assert_eq!(
        mode(KeyAction::Open(None), false),
        TransactionMode::ReadSnapshot
    );
    assert_eq!(
        mode(KeyAction::Grants(None), false),
        TransactionMode::ReadSnapshot
    );
    assert_eq!(mode(KeyAction::Grants(None), true), TransactionMode::Write);
    assert_eq!(
        mode(KeyAction::Member(user_id), false),
        TransactionMode::Write
    );
}

#[test]
fn unreadable_rows_fail() {
    // A stored bucket or settings row that does not decode is an error, never a skip.
    let realm_id = RealmId([1; 32]);
    let user_id = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let auth = AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let action = KeyAction::Member(user_id);
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    operation.first().unwrap();
    let garbage = || IoResult::Values(vec![Some(Value::from(vec![0xff; 3]))]);
    assert_eq!(
        operation.next(garbage()),
        Err(KeyError::Abe(AbeError::Context))
    );
    operation.state = State::Settings;
    let unreadable = operation.settings_read(Some(Value::from(vec![0xff; 3])));
    assert_eq!(unreadable, Err(KeyError::Abe(AbeError::Context)));
    let absent = IoResult::Values(vec![None]);
    operation.state = State::Bucket;
    assert_eq!(operation.next(absent), Err(KeyError::Missing));
}

#[test]
fn missing_records_unprepared() {
    // An absent authorization, parameter or epoch row is no vanished bucket.
    let realm_id = RealmId([1; 32]);
    let user_id = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let auth = AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let action = KeyAction::Member(user_id);
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    let mut values = vec![None; 8];
    values[7] = Some(Value::from(b"user".to_vec()));
    assert_eq!(operation.snapshot_read(values), Err(KeyError::Unprepared));
}

/// A request of user 5 in realm 1 for a bucket whose snapshot names `holders`.
fn holder_fixture(
    holders: std::collections::BTreeSet<aruna_core::user::id::UserId>,
) -> KeyOperation {
    let realm_id = RealmId([1; 32]);
    let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let auth = AuthContext {
        user_id: user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let action = KeyAction::Request(KeyScope::Subtree("foo/".into()));
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    operation.info = Some(BucketInfo {
        group_id: Ulid::from_bytes([8; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    });
    operation.snapshot = Some(Snapshot {
        parameters: AbeParameters {
            realm_id,
            node_id: node,
            key: BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1),
            fingerprint: [7; 32],
            parameters: vec![9; 3],
        },
        epoch: 1,
        revisions: Vec::new(),
        rules: PermissionRules::from_roles(Vec::new(), None).unwrap(),
        holder: false,
        holders,
        policies: false,
        due: false,
        checks: Default::default(),
    });
    operation
}

#[test]
fn role_holders_chunked() {
    // Many role holders are told in bounded writes before the explicit holder pages.
    let realm_id = RealmId([1; 32]);
    let holders = (0..300u128)
        .map(|n| aruna_core::user::id::UserId::new(Ulid::from_parts(1, n), realm_id))
        .collect();
    let mut operation = holder_fixture(holders);
    let Some(Ok(Next::Call(IoCall::Read(reads)))) = operation.holders() else {
        panic!("expected the first user batch");
    };
    assert_eq!(reads.len(), requests::HOLDER_PAGE);
    let Ok(Next::Call(IoCall::Write(first))) =
        operation.next(IoResult::Values(vec![None; requests::HOLDER_PAGE]))
    else {
        panic!("expected the first chunk");
    };
    assert_eq!(first.len(), requests::HOLDER_PAGE);
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(IoResult::Done) else {
        panic!("expected the remaining user batch");
    };
    assert_eq!(reads.len(), 300 - requests::HOLDER_PAGE);
    let Ok(Next::Call(IoCall::Write(rest))) =
        operation.next(IoResult::Values(vec![None; 300 - requests::HOLDER_PAGE]))
    else {
        panic!("expected the rest of the role holders");
    };
    assert_eq!(rest.len(), 300 - requests::HOLDER_PAGE);
    let turn = operation.next(IoResult::Done);
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Page { .. }))),
        "then the explicit pages"
    );
}

#[test]
fn holders_told_paged() {
    // A holder page writes its own notices before the next page is read.
    let realm_id = RealmId([1; 32]);
    let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let holder = aruna_core::user::id::UserId::new(Ulid::from_bytes([6; 16]), realm_id);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let auth = AuthContext {
        user_id: user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let action = KeyAction::Request(KeyScope::Subtree("foo/".into()));
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    let bucket_id = Ulid::from_bytes([4; 16]);
    operation.info = Some(BucketInfo {
        group_id: Ulid::from_bytes([8; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    });
    operation.snapshot = Some(Snapshot {
        parameters: AbeParameters {
            realm_id,
            node_id: node,
            key: BucketKeyRef::new(bucket_id, 1),
            fingerprint: [7; 32],
            parameters: vec![9; 3],
        },
        epoch: 1,
        revisions: Vec::new(),
        rules: PermissionRules::from_roles(Vec::new(), None).unwrap(),
        holder: false,
        holders: Default::default(),
        policies: false,
        due: false,
        checks: Default::default(),
    });
    let row = aruna_core::structs::storage::encryption::BucketHolder {
        bucket_id,
        user_id: holder,
        origin: aruna_core::structs::storage::encryption::HolderOrigin::Explicit,
        state: aruna_core::structs::storage::encryption::GrantState::Ready,
        granted_by: user,
        granted_at_ms: 1,
    };
    let page = vec![(Key::from(row.key()), Value::from(row.to_bytes().unwrap()))];
    let next = Some(Key::from(row.key()));
    let Ok(Next::Call(IoCall::Read(reads))) = operation.holders_read((page, next)) else {
        panic!("expected the holder user read");
    };
    assert_eq!(reads.len(), 1);
    let Ok(Next::Call(IoCall::Write(notices))) = operation.next(IoResult::Values(vec![None]))
    else {
        panic!("expected the page's notices");
    };
    assert_eq!(notices.len(), 1);
    let turn = operation.next(IoResult::Done);
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Page { .. }))),
        "then the next page"
    );
}

#[test]
fn merged_holder_notified() {
    use aruna_core::structs::execution::notification::NotificationOutboxRecord;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::user::User;
    use aruna_core::user::validation::MERGED_INTO_ATTRIBUTE;

    let realm_id = RealmId([1; 32]);
    let member = UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let self_old = UserId::new(Ulid::from_bytes([4; 16]), realm_id);
    let old = UserId::new(Ulid::from_bytes([6; 16]), realm_id);
    let primary = UserId::new(Ulid::from_bytes([9; 16]), realm_id);
    let holders = [self_old, old, primary].into_iter().collect();
    let mut operation = holder_fixture(holders);
    let Some(Ok(Next::Call(IoCall::Read(reads)))) = operation.holders() else {
        panic!("expected holder user reads");
    };
    assert_eq!(reads.len(), 3);
    let actor = Actor {
        node_id: operation.node,
        user_id: member,
        realm_id,
    };
    let merged = |user_id, target: UserId| {
        let user = User {
            user_id,
            name: "old".into(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: [(MERGED_INTO_ATTRIBUTE.to_string(), target.to_string())].into(),
        };
        Some(Value::from(user.to_bytes(&actor).unwrap()))
    };
    // Order is [self_old (4), old (6), primary (9)]: self_old skips member, old joins primary.
    let values = vec![merged(self_old, member), merged(old, primary), None];
    let Ok(Next::Call(IoCall::Write(notices))) = operation.next(IoResult::Values(values)) else {
        panic!("expected one notice write");
    };
    assert_eq!(notices.len(), 1);
    let outbox = NotificationOutboxRecord::from_bytes(&notices[0].2).unwrap();
    assert_eq!(outbox.record.recipient, primary);
}

#[test]
fn reports_conflicts() {
    // Only a transaction conflict is rerun by `drive_key`; other storage faults stay final.
    for (error, expected) in [
        (IoError::Conflict, KeyError::Conflict),
        (IoError::Storage(StorageError::Timeout), KeyError::Storage),
    ] {
        let error = KeyError::from(error);
        assert_eq!(error, expected);
        let conflict = <KeyOperation as Operation>::is_conflict(&error);
        assert_eq!(conflict, expected == KeyError::Conflict);
    }
}

#[test]
fn due_refuses_grant() {
    let realm_id = RealmId([1; 32]);
    let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let info = BucketInfo {
        group_id: Ulid::from_bytes([8; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let parameters = AbeParameters {
        realm_id,
        node_id: node,
        key: BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1),
        fingerprint: [7; 32],
        parameters: vec![9; 3],
    };
    let scope = KeyScope::Subtree("foo/".into());
    let request = KeyRequest {
        request_id: Ulid::from_bytes([1; 16]),
        requesting_user: user,
        recipient_user: user,
        recipient_record: None,
        recipient_public: None,
        recipient_fingerprint: None,
        bucket: "bucket".into(),
        parameters: parameters.clone(),
        scope: scope.clone(),
        epochs: vec![1],
        credential_id: None,
        restrictions: None,
        revisions: Vec::new(),
        created_at_ms: 1,
    };
    let auth = AuthContext {
        user_id: user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let action = KeyAction::Request(scope);
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    let root = aruna_core::structs::storage::blob::bucket_permission_path(
        realm_id,
        info.group_id,
        node,
        "bucket",
    );
    let role = CollectedRole {
        role: Role {
            role_id: Ulid::from_bytes([2; 16]),
            name: "reader".into(),
            permissions: [(format!("{root}/**"), Permission::READ)].into(),
            assigned_users: [user].into(),
        },
        direct: true,
        public: false,
    };
    operation.info = Some(info);
    operation.state = State::Issue;
    operation.request = Some(request.clone());
    // The status read saw a locked key and left the raise due; an unlock then let Issue succeed.
    operation.snapshot = Some(Snapshot {
        parameters,
        epoch: 1,
        revisions: Vec::new(),
        rules: PermissionRules::from_roles(vec![role], None).unwrap(),
        holder: false,
        holders: Default::default(),
        policies: false,
        due: true,
        checks: Default::default(),
    });
    let issuer = KeyIssuer::Node(node);
    let grant = KeyGrant {
        context: GrantContext { request, issuer },
        enc: [0; 32],
        ciphertext: Vec::new(),
    };
    let event = Event::blob(BlobEvent::Abe(Box::new(AbeEvent::Grant(grant))));
    assert_eq!(
        operation.next(IoResult::Event(Box::new(event))),
        Err(KeyError::Storage)
    );
}

/// A token run at epoch 3 whose snapshot admits READ on `pattern`, and its foo/ request.
fn merge_fixture(pattern: &str) -> (KeyOperation, KeyRequest) {
    let realm_id = RealmId([1; 32]);
    let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group_id = Ulid::from_bytes([8; 16]);
    let key = BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1);
    let secret = aruna_core::compute::SecretBytes::new(vec![9; 32]);
    let parameters =
        aruna_core::structs::storage::abe::create_parameters(&secret, realm_id, node, key).unwrap();
    let access_key = Ulid::from_bytes([3; 16]).to_string();
    let (record, public, fingerprint) = token_recipient(&access_key, [1; 32]).unwrap();
    let request = KeyRequest {
        request_id: Ulid::from_bytes([1; 16]),
        requesting_user: user,
        recipient_user: user,
        recipient_record: Some(record),
        recipient_public: Some(public),
        recipient_fingerprint: Some(fingerprint),
        bucket: "bucket".into(),
        parameters: parameters.clone(),
        scope: KeyScope::Subtree("foo/".into()),
        epochs: vec![3],
        credential_id: Some(access_key.clone()),
        restrictions: None,
        revisions: Vec::new(),
        created_at_ms: 1,
    };
    let auth = AuthContext {
        user_id: user,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let action = KeyAction::Token {
        access_key,
        public_key: [1; 32],
        restrictions: None,
    };
    let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 1);
    let root = aruna_core::structs::storage::blob::bucket_permission_path(
        realm_id, group_id, node, "bucket",
    );
    let role = CollectedRole {
        role: Role {
            role_id: Ulid::from_bytes([2; 16]),
            name: "reader".into(),
            permissions: [(format!("{root}/{pattern}"), Permission::READ)].into(),
            assigned_users: [user].into(),
        },
        direct: true,
        public: false,
    };
    operation.info = Some(BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    });
    operation.snapshot = Some(Snapshot {
        parameters,
        epoch: 3,
        revisions: Vec::new(),
        rules: PermissionRules::from_roles(vec![role], None).unwrap(),
        holder: false,
        holders: Default::default(),
        policies: false,
        due: false,
        checks: Default::default(),
    });
    (operation, request)
}

/// The stored grant row of `request` under request id `id` with `epochs`.
fn held(request: &KeyRequest, id: u8, epochs: &[u64]) -> (Key, Value) {
    let mut request = request.clone();
    request.request_id = Ulid::from_bytes([id; 16]);
    request.epochs = epochs.to_vec();
    let grant = KeyGrant {
        context: GrantContext {
            issuer: KeyIssuer::Node(request.parameters.node_id),
            request,
        },
        enc: [0; 32],
        ciphertext: vec![0; 16],
    };
    let key = grant.context.request.key().into();
    (key, grant.to_bytes().unwrap().into())
}

fn issued(request: &KeyRequest, epochs: &[u64]) -> Event {
    let mut request = request.clone();
    request.request_id = Ulid::from_bytes([20; 16]);
    request.epochs = epochs.to_vec();
    let grant = KeyGrant {
        context: GrantContext {
            issuer: KeyIssuer::Node(request.parameters.node_id),
            request,
        },
        enc: [0; 32],
        ciphertext: vec![0; 16],
    };
    Event::blob(BlobEvent::Abe(Box::new(AbeEvent::Grant(grant))))
}

#[test]
fn merges_same_context() {
    let (mut operation, request) = merge_fixture("**");
    let mut other = request.clone();
    other.scope = KeyScope::Subtree("bar/".into());
    let mut narrowed = request.clone();
    narrowed.restrictions = Some(vec![PathRestriction {
        pattern: "foo/**".into(),
        permission: Permission::READ,
    }]);
    let mut revised = request.clone();
    revised.revisions = vec![[1; 32]];
    let values = vec![
        held(&request, 11, &[1]),
        held(&request, 12, &[2]),
        held(&other, 13, &[1]),
        held(&narrowed, 14, &[1, 2]),
        held(&revised, 15, &[1]),
    ];
    operation.request = Some(request.clone());
    // Both foo/ grants join the new epoch; other scopes, restrictions and revisions stay apart.
    let turn = operation.reuse_read(values.clone());
    let Ok(Next::Call(IoCall::Effect(effect))) = &turn else {
        panic!("one issuance: {turn:?}");
    };
    let Some(BlobEffect::Abe(effect)) = effect.as_blob() else {
        panic!("an issuance effect");
    };
    let AbeEffect::Issue(context) = effect.as_ref() else {
        panic!("an issue effect");
    };
    assert_eq!(context.request.epochs, vec![1, 2, 3]);

    // Publication deletes exactly the merged parts and their token rows in its transaction.
    let grant = IoResult::Event(Box::new(issued(&request, &[1, 2, 3])));
    assert!(matches!(
        operation.next(grant),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let turn = operation.next(IoResult::Page {
        rows: values.clone(),
        next: None,
    });
    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("one delete batch: {turn:?}");
    };
    let grants: Vec<&Key> = deletes
        .iter()
        .filter(|(space, _)| *space == ABE_GRANT_KEYSPACE)
        .map(|(_, key)| key)
        .collect();
    assert_eq!(grants, vec![&values[0].0, &values[1].0]);
    let rows = deletes.iter().filter(|(s, _)| *s == TOKEN_GRANT_KEYSPACE);
    assert_eq!(rows.count(), 2);
}

// Grants that the same transaction deletes leave room for the new one.
#[test]
fn counts_remaining_grants() {
    let (mut operation, mut request) = merge_fixture("**");
    operation.state = State::Issue;
    let grant = IoResult::Event(Box::new(issued(&request, &[1, 2, 3])));
    operation.next(grant).unwrap();
    let mut rows = Vec::new();
    for id in 1..=MAX_REQUESTS as u8 {
        request.scope = KeyScope::Exact(format!("file-{id}"));
        rows.push(held(&request, id + 30, &[3]));
    }
    let gone = (ABE_GRANT_KEYSPACE, rows[0].0.clone());
    operation.deletes.push(gone);
    let turn = operation.count_read(rows);
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Delete(_)))),
        "{turn:?}"
    );
}

// A rule for a folder on every node of the group gives the scope of the folder on this one.
#[test]
fn every_node_scoped() {
    let (mut operation, _) = merge_fixture("**");
    let node = operation.node.to_string();
    let pattern = format!("{}/foo/**", operation.root().unwrap()).replace(&node, "*");
    let role = CollectedRole {
        role: Role {
            role_id: Ulid::from_bytes([2; 16]),
            name: "reader".into(),
            permissions: [(pattern, Permission::READ)].into(),
            assigned_users: [operation.auth.user_id].into(),
        },
        direct: true,
        public: false,
    };
    let rules = PermissionRules::from_roles(vec![role], None).unwrap();
    operation.snapshot.as_mut().unwrap().rules = rules;
    let scope = KeyScope::Subtree("foo/".into());
    assert_eq!(operation.member_scopes(), Ok(vec![scope]));
}

// A raise cannot store another grant for a full recipient, but leaves an open request.
#[test]
fn full_recipient_waits() {
    let (operation, request) = merge_fixture("**");
    let mut other = request.clone();
    other.scope = KeyScope::Subtree("bar/".into());
    let mut values = vec![held(&request, 1, &[1])];
    values.extend((2..=65).map(|id| held(&other, id, &[1])));
    let grants = IoResult::Page {
        rows: values,
        next: None,
    };
    let grant = || IoResult::Event(Box::new(issued(&request, &[1, 2, 3])));
    let mut operation = operation.quiet();
    operation.state = State::Issue;
    operation.next(grant()).expect("the grants are counted");
    let Ok(Next::Call(IoCall::Write(writes))) = operation.next(grants) else {
        panic!("the request is written and no grant is deleted");
    };
    let mut requests = writes
        .iter()
        .filter(|(space, ..)| *space == ABE_REQUEST_KEYSPACE);
    let (.., stored) = requests.next().expect("an open request");
    assert_eq!(KeyRequest::from_bytes(stored).unwrap().epochs, [1, 2, 3]);
}

// A raise reopens one scope after the other, so the older request of another scope stays.
#[test]
fn other_scope_waits() {
    for quiet in [true, false] {
        let (mut operation, mut other) = merge_fixture("**");
        let scope = other.scope.clone();
        (other.credential_id, other.scope) = (None, KeyScope::Subtree("bar/".into()));
        other.epochs = vec![1];
        operation.action = KeyAction::Request(scope.clone());
        operation.quiet = quiet;
        let row = (other.key().into(), other.to_bytes().unwrap().into());
        operation.request_read(scope, vec![row]).unwrap();
        assert_eq!(operation.deletes.is_empty(), quiet);
    }
}

#[test]
fn refused_merge_keeps() {
    // READ moved off foo/ before publication: the merge is refused and no grant is deleted.
    let (mut operation, request) = merge_fixture("bar/**");
    operation.state = State::Issue;
    let grant = IoResult::Event(Box::new(issued(&request, &[1, 2, 3])));
    assert_eq!(operation.next(grant), Err(KeyError::Denied));
    assert!(operation.deletes.is_empty() && operation.writes.is_empty());
}

#[test]
fn fences_inactive_recipients() {
    // A deactivated user or a credential issued before the user cutoff gets no new grant.
    // Only a user of another realm may lack a local user row.
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, TokenRevocation,
    };
    use aruna_core::structs::identity::user::User;
    let realm_id = RealmId([1; 32]);
    let user = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), realm_id);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id: node,
        user_id: user,
        realm_id,
    };
    let group_id = Ulid::from_bytes([8; 16]);
    let key = BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1);
    let secret = aruna_core::compute::SecretBytes::new(vec![9; 32]);
    let parameters =
        aruna_core::structs::storage::abe::create_parameters(&secret, realm_id, node, key).unwrap();
    let values = |account: Option<&User>, config: &RealmConfigDocument| -> Vec<Option<Value>> {
        let rows: [Option<Vec<u8>>; 8] = [
            Some(
                RealmAuthorizationDocument::default_realm_doc(realm_id)
                    .to_bytes(&actor)
                    .unwrap(),
            ),
            Some(
                GroupAuthorizationDocument::default_group_doc(user, realm_id, group_id)
                    .to_bytes(&actor)
                    .unwrap(),
            ),
            Some(config.to_bytes(&actor).unwrap()),
            Some(parameters.to_bytes().unwrap()),
            Some(1u64.to_be_bytes().to_vec()),
            Some(
                BucketKeyRecord::new(key, Ulid::from_bytes([3; 16]), [0; 32], 1)
                    .to_bytes()
                    .unwrap(),
            ),
            None,
            account.map(|account| account.to_bytes(&actor).unwrap()),
        ];
        rows.into_iter().map(|v| v.map(Value::from)).collect()
    };
    let snapshot = |action: KeyAction,
                    caller: aruna_core::user::id::UserId,
                    account: Option<&User>,
                    config: &RealmConfigDocument| {
        let auth = AuthContext {
            user_id: caller,
            realm_id,
            path_restrictions: None,
            session: None,
        };
        let mut operation = KeyOperation::new("bucket".into(), auth, node, action, 3_000_000);
        operation.info = Some(BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Default::default(),
            distribution: None,
        });
        operation.snapshot_read(values(account, config))
    };
    let mut account = User {
        user_id: user,
        name: "reader".into(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let token = KeyAction::Token {
        access_key: Ulid::from_parts(1_000_000, 1).to_string(),
        public_key: [1; 32],
        restrictions: None,
    };
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    assert_eq!(
        snapshot(token.clone(), user, Some(&account), &config),
        Ok(())
    );

    config.revoked_tokens.push(TokenRevocation {
        token_hash: aruna_core::auth::user_cutoff_hash(&user),
        expires_at: aruna_core::auth::user_cutoff_expiry(2_000),
    });
    assert_eq!(
        snapshot(token, user, Some(&account), &config),
        Err(KeyError::Denied)
    );

    let request = KeyAction::Request(KeyScope::Subtree("foo/".into()));
    let config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    assert_eq!(
        snapshot(request.clone(), user, Some(&account), &config),
        Ok(())
    );
    account.attributes.insert(
        aruna_core::user::validation::DEACTIVATED_ATTRIBUTE.to_string(),
        "true".into(),
    );
    assert_eq!(
        snapshot(request.clone(), user, Some(&account), &config),
        Err(KeyError::Denied)
    );

    let foreign = aruna_core::user::id::UserId::new(Ulid::from_bytes([5; 16]), RealmId([9; 32]));
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    assert_eq!(snapshot(request.clone(), foreign, None, &config), Ok(()));
    let missing = snapshot(request.clone(), user, None, &config);
    assert_eq!(missing, Err(KeyError::Storage));
    config.revoked_tokens.push(TokenRevocation {
        token_hash: aruna_core::auth::user_cutoff_hash(&foreign),
        expires_at: aruna_core::auth::user_cutoff_expiry(2_000),
    });
    let token = KeyAction::Token {
        access_key: Ulid::from_parts(1_000_000, 1).to_string(),
        public_key: [1; 32],
        restrictions: None,
    };
    assert_eq!(
        snapshot(token, foreign, None, &config),
        Err(KeyError::Denied)
    );
}
