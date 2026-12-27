//! Tests local copy answers: copy class and origin, quarantine, serving realm and policy denial.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{LocalSummary, LocationSummaryError, LocationSummaryOperation, SummaryState, Turn};
use crate::tests::locations::{node_id, realm_id, request};
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::replication_protocol::{
    CopyCompliance, LocationCopyStorage, VersionReplicationMessage,
};
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::identity::auth::{Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
};
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef, BlobVersion, BucketInfo};
use aruna_core::structs::storage::blob::{CopyOrigin, VersionKey};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use std::collections::{HashMap, HashSet};
use std::time::SystemTime;
use ulid::Ulid;

fn location(backend: BackendRef, storage_class: Option<String>) -> BackendLocation {
    BackendLocation {
        backend,
        storage_class,
        root: "root".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "raw/run1.tar_0".to_string(),
        ulid: Ulid::from_bytes([2u8; 16]),
        format: StoredFormat::default(),
        created_by: UserId::nil(realm_id()),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: HashMap::new(),
    }
}

fn bucket_info() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([8u8; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::nil(realm_id()),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

/// Answers the bucket read and the READ check every local answer starts with.
fn authorized(version_id: Option<Ulid>) -> LocationSummaryOperation {
    let (_, mut child) = reading(true, version_id);
    child.next(policy_batch()).unwrap();
    child
}

/// A local run at its snapshot, with the child that reads it, on its first read.
fn reading(
    allowed: bool,
    version_id: Option<Ulid>,
) -> (LocationSummaryOperation, LocationSummaryOperation) {
    let mut parent =
        LocationSummaryOperation::new_local(node_id(5), request(version_id)).with_policy(allowed);
    parent.first().unwrap();
    let child = enter_snapshot(&mut parent, bucket_info().to_bytes().unwrap());
    (parent, child)
}

/// Answers the bucket read and starts the snapshot child.
fn enter_snapshot(
    parent: &mut LocationSummaryOperation,
    bucket: Vec<u8>,
) -> LocationSummaryOperation {
    let turn = parent.next(read_result(Some(bucket)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(parent.state, SummaryState::Snapshot);
    let mut child = parent.snapshot_child();
    assert_eq!(child.transaction(), TransactionMode::ReadSnapshot);
    child.first().unwrap();
    child
}

fn done(turn: Turn) -> LocalSummary {
    match turn {
        Ok(Next::Done(local)) => local,
        other => panic!("expected the answer, got {other:?}"),
    }
}

fn denied(turn: Turn) {
    assert!(
        matches!(turn, Err(LocationSummaryError::Denied)),
        "{turn:?}"
    );
}

fn snapshot_denied() -> IoResult {
    let outcome = Err::<LocalSummary, _>(LocationSummaryError::Denied);
    IoResult::Child(ChildOutcome::new(outcome))
}

fn event(event: BlobEvent) -> IoResult {
    IoResult::Event(Box::new(Event::blob(event)))
}

fn asked(turn: &Turn) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect call, got {other:?}"),
    }
}

fn policy_batch() -> IoResult {
    let realm = RealmConfigDocument::default_for_realm(realm_id(), Vec::new());
    let group = GroupAuthorizationDocument::default_group_doc(
        UserId::nil(realm_id()),
        realm_id(),
        bucket_info().group_id,
    );
    let realm_roles = RealmAuthorizationDocument::default_realm_doc(realm_id());
    // The test caller is the nil user, which holds only public roles.
    let group_id = bucket_info().group_id;
    let mut group_roles = GroupAuthorizationDocument::default_group_doc(
        UserId::nil(realm_id()),
        realm_id(),
        group_id,
    );
    let role_id = Ulid::from(20u128);
    group_roles.roles.insert(
        role_id,
        Role {
            role_id,
            name: "public".to_string(),
            permissions: HashMap::from([(
                format!("/{}/g/{group_id}/**", realm_id()),
                Permission::READ,
            )]),
            assigned_users: HashSet::from([UserId::nil(realm_id())]),
        },
    );
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id: node_id(5),
        user_id: UserId::nil(realm_id()),
        realm_id: realm_id(),
    };
    IoResult::Values(vec![
        Some(bucket_info().to_bytes().unwrap().into()),
        Some(postcard::to_allocvec(&realm).unwrap().into()),
        Some(group.to_bytes(&actor).unwrap().into()),
        Some(realm_roles.to_bytes(&actor).unwrap().into()),
        Some(group_roles.to_bytes(&actor).unwrap().into()),
    ])
}

/// The policy rows of a caller whose group role row is gone, so the check refuses it.
fn refused_batch() -> IoResult {
    with_row(4, None)
}

/// The policy rows with one of them replaced.
fn with_row(index: usize, value: Option<Value>) -> IoResult {
    let IoResult::Values(mut values) = policy_batch() else {
        unreachable!();
    };
    values[index] = value;
    IoResult::Values(values)
}

fn read_result(value: Option<Vec<u8>>) -> IoResult {
    IoResult::Values(vec![value.map(Into::into)])
}

fn materialized() -> BlobVersion {
    BlobVersion::materialized(
        [7u8; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        UserId::nil(realm_id()),
        None,
    )
}

#[test]
fn reports_copy_class() {
    let version_id = Ulid::from_bytes([3u8; 16]);
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(materialized().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(
            location(BackendRef::node_default(), Some("cold".to_string()))
                .to_bytes()
                .unwrap(),
        )))
        .unwrap();
    let local = done(operation.next(read_result(None)));
    assert_eq!(local.blake3, Some([7u8; 32]));
    let summary = local.summary;
    assert!(summary.held);
    assert_eq!(summary.version_id, Some(version_id));
    assert_eq!(
        summary.storage,
        Some(LocationCopyStorage::NodeManaged {
            storage_class: Some("cold".to_string()),
        })
    );
}

#[test]
fn names_origin_device() {
    // The device a version came from is answered under the same READ as its bytes.
    let version_id = Ulid::from_bytes([3u8; 16]);
    let mut version = materialized();
    version.metadata.insert(
        aruna_core::structs::synced_folder::ORIGIN_DEVICE_TAG.to_string(),
        "device-ada".to_string(),
    );
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(version.to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(
            location(BackendRef::node_default(), None)
                .to_bytes()
                .unwrap(),
        )))
        .unwrap();
    let summary = done(operation.next(read_result(None))).summary;
    assert_eq!(summary.origin_device.as_deref(), Some("device-ada"));
}

fn hashed_location() -> BackendLocation {
    let mut location = location(BackendRef::node_default(), None);
    location.hashes.insert(
        aruna_core::structs::checksum::HASH_BLAKE3.to_string(),
        [7u8; 32].to_vec(),
    );
    location
}

fn policy_ref() -> aruna_core::structs::placement::policy::PlacementPolicyRef {
    aruna_core::structs::placement::policy::PlacementPolicyRef {
        policy_id: Ulid::from_bytes([4u8; 16]),
        digest: [5u8; 32],
    }
}

fn copy_record(
    version_id: Ulid,
    state: aruna_core::structs::storage::blob::ManagedCopyState,
    origin: CopyOrigin,
    governed: bool,
) -> aruna_core::structs::storage::blob::ManagedCopyRecord {
    let refs = match governed {
        true => vec![policy_ref()],
        false => Vec::new(),
    };
    aruna_core::structs::storage::blob::ManagedCopyRecord::new(
        VersionKey::new("raw", "run1.tar", version_id),
        node_id(5),
        hashed_location(),
        refs,
        7,
        state,
    )
    .expect("record builds")
    .stored_under(match governed {
        true => 1,
        false => 0,
    })
    .from_origin(origin)
}

/// Copy row plus subject row, the pair a governed answer reads at once.
fn serve_batch(
    record: &aruna_core::structs::storage::blob::ManagedCopyRecord,
    blocked: bool,
) -> IoResult {
    let mut subject = aruna_core::structs::placement::node_subject::NodeSubjectRecord::seed(
        aruna_core::structs::placement::policy::PlacementSubject {
            node_id: node_id(5),
            generation: 1,
            location: "eu-west".to_string(),
            labels: Default::default(),
            executor_kind: None,
            local_to_controller: true,
        },
    )
    .expect("subject is valid");
    subject.serving_blocked = blocked;
    IoResult::Values(vec![
        Some(record.to_bytes().unwrap().into()),
        Some(subject.to_bytes().unwrap().into()),
    ])
}

#[test]
fn reports_copy_origin() {
    // An ungoverned copy is advertised as before and now names its cause.
    let version_id = Ulid::from_bytes([3u8; 16]);
    let relationship_id = Ulid::from_bytes([6u8; 16]);
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(materialized().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(hashed_location().to_bytes().unwrap())))
        .unwrap();
    let summary = done(
        operation.next(read_result(Some(
            copy_record(
                version_id,
                aruna_core::structs::storage::blob::ManagedCopyState::Registered,
                CopyOrigin::Sync { relationship_id },
                false,
            )
            .to_bytes()
            .unwrap(),
        ))),
    )
    .summary;
    assert!(summary.held);
    assert_eq!(summary.origin, CopyOrigin::Sync { relationship_id });
    assert_eq!(summary.compliance, CopyCompliance::Allowed);
}

fn governed_version() -> BlobVersion {
    materialized()
        .with_policies(vec![policy_ref()])
        .expect("refs stored")
}

#[test]
fn lists_quarantined_copy() {
    // A copy this node holds but refuses to serve is reported rather than
    // hidden, and it names no rule.
    let version_id = Ulid::from_bytes([3u8; 16]);
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(governed_version().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(hashed_location().to_bytes().unwrap())))
        .unwrap();
    let summary = done(operation.next(serve_batch(
        &copy_record(
            version_id,
            aruna_core::structs::storage::blob::ManagedCopyState::Quarantined(
                aruna_core::structs::storage::blob::ManagedCopyQuarantine::PolicyViolation,
            ),
            CopyOrigin::Replicate,
            true,
        ),
        false,
    )))
    .summary;
    assert!(summary.held);
    assert_eq!(summary.origin, CopyOrigin::Replicate);
    assert_eq!(summary.compliance, CopyCompliance::Quarantined);
}

#[test]
fn reports_blocked_copy() {
    // Revalidation blocks serving; the copy is still held and reported with
    // its origin rather than dropped from the answer.
    let version_id = Ulid::from_bytes([3u8; 16]);
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(governed_version().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(hashed_location().to_bytes().unwrap())))
        .unwrap();
    let summary = done(operation.next(serve_batch(
        &copy_record(
            version_id,
            aruna_core::structs::storage::blob::ManagedCopyState::Registered,
            CopyOrigin::Replicate,
            true,
        ),
        true,
    )))
    .summary;
    assert!(summary.held);
    assert_eq!(summary.origin, CopyOrigin::Replicate);
    assert_eq!(summary.compliance, CopyCompliance::Quarantined);
}

#[test]
fn allows_served_copy() {
    let version_id = Ulid::from_bytes([3u8; 16]);
    let mut operation = authorized(Some(version_id));
    operation
        .next(read_result(Some(governed_version().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(hashed_location().to_bytes().unwrap())))
        .unwrap();
    let summary = done(operation.next(serve_batch(
        &copy_record(
            version_id,
            aruna_core::structs::storage::blob::ManagedCopyState::Registered,
            CopyOrigin::Write,
            true,
        ),
        false,
    )))
    .summary;
    assert!(summary.held);
    assert_eq!(summary.origin, CopyOrigin::Write);
    assert_eq!(summary.compliance, CopyCompliance::Allowed);
}

#[test]
fn names_group_backend() {
    // Tenant-owned storage is the durability signal, so id and name ship.
    let backend_id = Ulid::from_bytes([9u8; 16]);
    let mut operation = authorized(Some(Ulid::from_bytes([3u8; 16])));
    operation
        .next(read_result(Some(materialized().to_bytes().unwrap())))
        .unwrap();
    operation
        .next(read_result(Some(
            location(BackendRef::Group(backend_id), None)
                .to_bytes()
                .unwrap(),
        )))
        .unwrap();
    operation.next(read_result(None)).unwrap();
    let summary = done(operation.next(read_result(None))).summary;
    assert_eq!(
        summary.storage,
        Some(LocationCopyStorage::GroupBackend {
            backend_id,
            name: None,
        })
    );
}

#[test]
fn unknown_version_empty() {
    // An unknown version is no copy anywhere, not a copy in an unknown state.
    let mut operation = authorized(Some(Ulid::from_bytes([3u8; 16])));
    let local = done(operation.next(read_result(None)));
    assert!(local.blake3.is_none());
    assert!(!local.summary.held);
    assert_eq!(local.summary.version_id, None);
}

#[test]
fn carries_bucket_record() {
    // The caller must fan out from the record the answer was authorized on.
    let mut operation = authorized(Some(Ulid::from_bytes([3u8; 16])));
    let local = done(operation.next(read_result(None)));

    assert_eq!(local.bucket, Some(bucket_info()));
}

#[test]
fn checks_serving_realm() {
    // A user of another realm is answered here; a session of another realm, or an
    // anonymous identity of another realm, is denied.
    let foreign = aruna_core::structs::identity::realm::RealmId::from_bytes([8u8; 32]);
    for (user_id, serving_realm, accepted) in [
        (UserId::local(Ulid::from(5u128), foreign), realm_id(), true),
        (UserId::local(Ulid::from(5u128), realm_id()), foreign, false),
        (UserId::nil(foreign), realm_id(), false),
    ] {
        let mut request = request(None);
        request.auth_context.user_id = user_id;
        request.auth_context.realm_id = serving_realm;
        let mut operation = LocationSummaryOperation::new_local(node_id(5), request);
        let turn = operation.first();
        if accepted {
            assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
        } else {
            denied(turn);
        }
    }
}

#[test]
fn replaced_bucket_denied() {
    // A bucket deleted and recreated under another group must not answer to
    // a caller authorized against the generation the read started on.
    let (_, mut child) = reading(true, Some(Ulid::from_bytes([3u8; 16])));
    let replaced = BucketInfo {
        group_id: Ulid::from_bytes([9u8; 16]),
        created_at: SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1),
        ..bucket_info()
    };
    denied(child.next(with_row(0, Some(replaced.to_bytes().unwrap().into()))));
}

#[test]
fn deleted_bucket_fails() {
    // A bucket that vanished mid-read has no answer to give.
    let (_, mut child) = reading(true, Some(Ulid::from_bytes([3u8; 16])));
    denied(child.next(with_row(0, None)));
}

#[test]
fn local_refuses_denied() {
    // Without a stream there is no one to answer, so the read just fails.
    let (mut parent, mut child) = reading(true, Some(Ulid::from_bytes([3u8; 16])));
    denied(child.next(refused_batch()));
    denied(parent.next(snapshot_denied()));
    assert!(parent.abort().is_empty());
}

#[test]
fn policy_refuses_denied() {
    let (_, mut child) = reading(false, Some(Ulid::from_bytes([3u8; 16])));
    denied(child.next(policy_batch()));
}

#[test]
fn policy_snapshot_denies() {
    let (_, mut child) = reading(true, Some(Ulid::from_bytes([3u8; 16])));
    let mut realm = RealmConfigDocument::default_for_realm(realm_id(), Vec::new());
    realm.request_policies.push(RequestPolicy {
        policy_id: Ulid::from(12u128),
        name: "deny-all".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "true".to_string(),
        enabled: true,
    });
    let realm = postcard::to_allocvec(&realm).unwrap();
    denied(child.next(with_row(1, Some(realm.into()))));
}

#[test]
fn answers_on_stream() {
    // The peer path must never reply before the permission check passed.
    let stream_id = Ulid::from_bytes([5u8; 16]);
    let peer = node_id(4);
    let mut operation = LocationSummaryOperation::new_incoming(
        peer,
        node_id(5),
        stream_id,
        request(Some(Ulid::from_bytes([3u8; 16]))),
    )
    .with_policy(true);
    let turn = operation.first();
    let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
        panic!("expected a realm read first, got {turn:?}")
    };
    assert_eq!(reads[0].0, aruna_core::keyspaces::REALM_CONFIG_KEYSPACE);

    // The answer goes out after the snapshot, and the run ends once the stream is closed.
    operation.next(read_result(Some(peer_realm(peer)))).unwrap();
    let mut child = enter_snapshot(&mut operation, bucket_info().to_bytes().unwrap());
    let mut batch = policy_batch();
    let IoResult::Values(values) = &mut batch else {
        unreachable!();
    };
    values[1] = Some(peer_realm(peer).into());
    child.next(batch).unwrap();
    let local = done(child.next(read_result(None)));
    let outcome = ChildOutcome::new(Ok::<_, LocationSummaryError>(local.clone()));
    let turn = operation.next(IoResult::Child(outcome));
    let Some(BlobEffect::SendMessage { payload, .. }) = asked(&turn).as_blob() else {
        panic!("expected the summary, got {turn:?}")
    };
    assert_eq!(
        VersionReplicationMessage::from_bytes(payload).unwrap(),
        VersionReplicationMessage::LocationSummaryResponse(local.summary.clone())
    );
    let turn = operation.next(event(BlobEvent::MessageSent { stream_id }));
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::CloseConnection { .. })
    ));
    let closed = operation.next(event(BlobEvent::ConnectionClosed { stream_id }));
    assert_eq!(done(closed), local);
    assert!(operation.abort().is_empty());
}

// Only the member that coordinates a name tells a peer its current version, and a deleted file has
// none. Another member could take an older version for the current one. It says so without a
// refusal, as the part may be moving.
#[test]
fn coordinator_tells_current() {
    use crate::distribution::guard::GuardError;
    use crate::distribution::test_record::{binding, record};
    use aruna_core::replication_protocol::LocationSummary;

    let (snapshot, _) = record(true);
    let mut bucket = bucket_info();
    bucket.distribution = Some(binding(&snapshot, 1, 5));
    let stream_id = Ulid::from_bytes([5u8; 16]);
    let asking = |version_id| {
        let (peer, local) = (node_id(4), node_id(5));
        let asked = request(version_id);
        let mut operation =
            LocationSummaryOperation::new_incoming(peer, local, stream_id, asked).with_policy(true);
        operation.first().unwrap();
        operation.next(read_result(Some(peer_realm(peer)))).unwrap();
        operation
            .next(read_result(Some(bucket.to_bytes().unwrap())))
            .unwrap();
        operation
    };
    let answer = |route: Result<Option<(Ulid, aruna_core::id::NodeId)>, GuardError>| {
        let mut operation = asking(None);
        assert_eq!(operation.state, SummaryState::ReadCoordinator);
        let turn = operation.next(IoResult::Child(ChildOutcome::new(route)));
        (operation, turn)
    };
    for refused in [
        Ok(Some((Ulid::nil(), node_id(6)))),
        Err(GuardError::RecordMissing(snapshot.set_id())),
    ] {
        let (_, turn) = answer(refused);
        let Some(BlobEffect::SendMessage { payload, .. }) = asked(&turn).as_blob() else {
            panic!("expected an answer, got {turn:?}")
        };
        let untold = VersionReplicationMessage::from_bytes(payload).unwrap();
        let absent = LocationSummary::absent();
        assert_eq!(
            untold,
            VersionReplicationMessage::LocationSummaryResponse(absent)
        );
    }
    // An exact version is the same on every member.
    let exact = asking(Some(Ulid::from_bytes([3u8; 16])));
    assert_eq!(exact.state, SummaryState::Snapshot);

    for deleted in [false, true] {
        let (mut operation, _) = answer(Ok(None));
        assert_eq!(operation.state, SummaryState::Snapshot);
        let mut local = done(authorized(None).next(read_result(None)));
        local.summary.version_id = Some(Ulid::from_bytes([3u8; 16]));
        local.delete_marker = deleted;
        let outcome = ChildOutcome::new(Ok::<_, LocationSummaryError>(local));
        let turn = operation.next(IoResult::Child(outcome));
        let Some(BlobEffect::SendMessage { payload, .. }) = asked(&turn).as_blob() else {
            panic!("expected the summary, got {turn:?}")
        };
        let told = VersionReplicationMessage::from_bytes(payload).unwrap();
        let VersionReplicationMessage::LocationSummaryResponse(told) = told else {
            panic!("expected the summary, got {told:?}")
        };
        assert_eq!(told.version_id.is_none(), deleted);
        assert!(told.group_id.is_some(), "it is not taken for a moving part");
    }
}

fn peer_realm(peer: aruna_core::id::NodeId) -> Vec<u8> {
    let mut realm = RealmConfigDocument::default_for_realm(realm_id(), Vec::new());
    realm.ensure_node(peer, RealmNodeKind::Server);
    postcard::to_allocvec(&realm).unwrap()
}

#[test]
fn peer_removed_read() {
    // A peer removed in the fenced realm snapshot must not disclose data.
    let peer = node_id(4);
    let stream_id = Ulid::from(13u128);
    let mut operation = LocationSummaryOperation::new_incoming(
        peer,
        node_id(5),
        stream_id,
        request(Some(Ulid::from_bytes([3u8; 16]))),
    )
    .with_policy(true);
    operation.first().unwrap();
    operation.next(read_result(Some(peer_realm(peer)))).unwrap();
    let mut child = enter_snapshot(&mut operation, bucket_info().to_bytes().unwrap());
    let current = RealmConfigDocument::default_for_realm(realm_id(), Vec::new());
    let current = postcard::to_allocvec(&current).unwrap();
    denied(child.next(with_row(1, Some(current.into()))));

    let turn = operation.next(snapshot_denied());
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::SendMessage { .. })
    ));
    operation
        .next(event(BlobEvent::MessageSent { stream_id }))
        .unwrap();
    denied(operation.next(event(BlobEvent::ConnectionClosed { stream_id })));
    assert!(operation.abort().is_empty());
}

#[test]
fn answers_denial() {
    // A refused peer must say so, so the caller does not read it as offline.
    let stream_id = Ulid::from_bytes([5u8; 16]);
    let peer = node_id(4);
    let realm = peer_realm(peer);
    let mut operation = LocationSummaryOperation::new_incoming(
        peer,
        node_id(5),
        stream_id,
        request(Some(Ulid::from_bytes([3u8; 16]))),
    )
    .with_policy(true);
    operation.first().unwrap();
    operation.next(read_result(Some(realm.clone()))).unwrap();
    operation
        .next(read_result(Some(bucket_info().to_bytes().unwrap())))
        .unwrap();
    // The caller's roles are read with the policy rows, in the same snapshot.
    let mut child = operation.snapshot_child();
    let turn = child.first();
    let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
        panic!("expected the policy read, got {turn:?}")
    };
    assert_eq!(reads.len(), 5);
    let IoResult::Values(mut values) = refused_batch() else {
        unreachable!();
    };
    values[1] = Some(realm.into());
    denied(child.next(IoResult::Values(values)));

    let turn = operation.next(snapshot_denied());
    let Some(BlobEffect::SendMessage { payload, .. }) = asked(&turn).as_blob() else {
        panic!("expected an explicit denial, got {turn:?}")
    };
    assert_eq!(
        VersionReplicationMessage::from_bytes(payload).unwrap(),
        VersionReplicationMessage::LocationSummaryDenied
    );
}

#[test]
fn close_rejects_stray() {
    // Only the matching close ends the answer; anything else is an error.
    let stream_id = Ulid::from_bytes([5u8; 16]);
    let mut operation =
        LocationSummaryOperation::new_incoming(node_id(4), node_id(5), stream_id, request(None));
    operation.state = SummaryState::Close;

    let turn = operation.next(event(BlobEvent::ConnectionClosed {
        stream_id: Ulid::from_bytes([6u8; 16]),
    }));

    assert!(matches!(turn, Err(LocationSummaryError::Unexpected { .. })));
    assert_eq!(operation.abort().len(), 1);
    assert!(operation.abort().is_empty());
}
