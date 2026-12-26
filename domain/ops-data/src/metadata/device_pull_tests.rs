//! Drives the pull and listing operations through their caller, receipt and write answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::user::id::UserId;

fn realm() -> RealmId {
    RealmId::from_bytes([4; 32])
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn auth() -> AuthContext {
    AuthContext::new(UserId::nil(realm()), realm())
}

fn request(deleted: bool) -> SyncPull {
    SyncPull {
        source: VersionedObjectArn::new(
            realm(),
            node(9),
            "folder-x".to_string(),
            "note.txt".to_string(),
            Ulid::from_bytes([2; 16]),
        )
        .unwrap(),
        blake3: None,
        size: 4,
        target_bucket: "lab".to_string(),
        target_key: "note.txt".to_string(),
        deleted,
        expected_head: None,
    }
}

fn bucket() -> BucketInfo {
    aruna_test_harness::s3::bucket_info(Ulid::from_parts(3, 3), UserId::nil(realm()))
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn token() -> AuthToken {
    AuthToken::internal(auth())
}

#[test]
fn foreign_source_refused() {
    let mut caller = PullCallerOperation::new((node(8), realm()), token(), request(false));
    assert!(matches!(caller.first(), Ok(Next::Call(IoCall::Child(_)))));
    let answered = caller.next(child(Ok::<_, ForwardAuthError>(auth())));
    assert!(matches!(
        answered,
        Err(PullError::Refused(SyncRefusal::Invalid(_)))
    ));
}

#[test]
fn refused_caller_unauthorized() {
    let mut caller = PullCallerOperation::new((node(9), realm()), token(), request(false));
    caller.first().unwrap();
    let denied = caller.next(child(Err::<AuthContext, _>(ForwardAuthError::Forbidden)));
    assert_eq!(denied, Err(PullError::Refused(SyncRefusal::Unauthorized)));
}

#[test]
fn receipt_names_version() {
    let mut receipt = ReceiptOperation::new(&request(false));
    assert!(matches!(receipt.first(), Ok(Next::Call(IoCall::Read(_)))));
    let version = Ulid::from_parts(7, 7);
    let value = IoResult::Values(vec![Some(Key::from(version.to_bytes().to_vec()))]);
    assert_eq!(receipt.next(value), Ok(Next::Done(Some(version))));
}

#[test]
fn replay_admits_nothing() {
    let mut admit = AdmitPullOperation::new(node(1), auth(), request(false));
    admit.first().unwrap();
    let version = Ulid::from_parts(7, 7);
    let replayed = admit.next(child(Ok::<_, PullError>(Some(version))));
    assert_eq!(
        replayed,
        Ok(Next::Done(Admission::Replayed(replay_ack(version))))
    );
}

#[test]
fn missing_bucket_refused() {
    let mut admit = AdmitPullOperation::new(node(1), auth(), request(false));
    admit.first().unwrap();
    admit
        .next(child(Ok::<Option<Ulid>, PullError>(None)))
        .unwrap();
    let missing = admit.next(child(Err::<BucketInfo, _>(GetBucketError::NotFound)));
    assert_eq!(missing, Err(PullError::Refused(SyncRefusal::NotFound)));
}

#[test]
fn bucket_checks_write() {
    let mut admit = AdmitPullOperation::new(node(1), auth(), request(false));
    admit.first().unwrap();
    admit
        .next(child(Ok::<Option<Ulid>, PullError>(None)))
        .unwrap();
    admit
        .next(child(Ok::<_, GetBucketError>(bucket())))
        .unwrap();
    assert!(matches!(
        admit.next(child(Ok::<(), BucketGuardError>(()))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let denied = admit.next(child(Err::<(), _>(AuthorizeError::PermissionDenied)));
    assert_eq!(denied, Err(PullError::Refused(SyncRefusal::Forbidden)));
}

fn commit(deleted: bool) -> CommitPullOperation {
    let node = (node(1), NodeRouting::default());
    CommitPullOperation::new(
        node,
        (auth(), bucket()),
        request(deleted),
        PullProgress::default(),
    )
}

// A bucket with placement rules takes the file of a synced folder only when the write knows where
// this node stands.
#[test]
fn commit_names_place() {
    use aruna_core::structs::placement::policy::PlacementSubject;
    let mut pull = commit(false);
    pull.stage = CommitStage::Quota(
        Box::new(PullBody::empty()),
        RoutingSnapshot::single(pull.bucket.group_id),
    );
    let config = RealmConfigDocument::default_for_realm(pull.auth.realm_id, Vec::new());
    let asked = pull.next(child(Ok::<_, GetConfigError>(config)));
    let gate = GateOperation::new(pull.auth.realm_id, 0);
    assert_eq!(asked, Ok(Next::Call(IoCall::child(gate))));
    let context = GateContext {
        realm_id: pull.auth.realm_id,
        subject: PlacementSubject {
            node_id: node(1),
            generation: 1,
            location: "here".to_string(),
            labels: Default::default(),
            executor_kind: None,
            local_to_controller: false,
        },
        now_ms: 0,
        admitting: true,
    };
    let put = pull.next(child(Ok::<_, GateContextError>(Some(context))));
    assert!(format!("{put:?}").contains("gate_context: Some(GateContext"));
}

#[test]
fn delete_queues_marker() {
    let mut pull = commit(true);
    pull.first().unwrap();
    assert!(matches!(
        pull.next(child(Ok::<Option<Ulid>, PullError>(None))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let marker = DeleteObjectResult {
        version_id: Ulid::from_parts(8, 8),
        delete_marker: true,
    };
    let Ok(Next::Then { output, calls }) = pull.next(child(Ok::<_, DeleteObjectError>(marker)))
    else {
        panic!("expected the marker and its live queue entry");
    };
    assert_eq!(output.version_id, Ulid::from_parts(8, 8));
    assert_eq!(calls.len(), 1);
}

#[test]
fn failed_write_replays() {
    let mut pull = commit(false);
    pull.first().unwrap();
    pull.next(child(Ok::<Option<Ulid>, PullError>(None)))
        .unwrap();
    let failed = pull.next(child(Err::<BaoReadOutput, _>(BaoReadError::Refused(
        BaoReadRefusal::HashMismatch,
    ))));
    assert!(matches!(failed, Ok(Next::Call(IoCall::Child(_)))));
    let committed = Ulid::from_parts(9, 9);
    let answered = pull.next(child(Ok::<_, PullError>(Some(committed))));
    assert_eq!(answered, Ok(Next::Done(replay_ack(committed))));
}

#[test]
fn failed_write_refuses() {
    let mut pull = commit(false);
    pull.first().unwrap();
    pull.next(child(Ok::<Option<Ulid>, PullError>(None)))
        .unwrap();
    pull.next(child(Err::<BaoReadOutput, _>(BaoReadError::Refused(
        BaoReadRefusal::HashMismatch,
    ))))
    .unwrap();
    let refused = pull.next(child(Ok::<Option<Ulid>, PullError>(None)));
    assert!(matches!(
        refused,
        Err(PullError::Refused(SyncRefusal::Invalid(_)))
    ));
}

#[test]
fn listing_needs_caller() {
    let listing = SetListing {
        bucket: "lab".to_string(),
        prefix: String::new(),
        cursor: None,
        limit: SyncPageLimit::default(),
    };
    let mut list = ListHeadsOperation::new(node(9), (node(1), realm()), token(), listing);
    list.first().unwrap();
    let denied = list.next(child(Err::<AuthContext, _>(ForwardAuthError::Unauthorized)));
    assert_eq!(denied, Err(PullError::Refused(SyncRefusal::Unauthorized)));
}
