//! Tests the terminal cleanup by its calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::compute::effect::BackendFacts;
use aruna_core::compute::identity::home_digest;
use aruna_core::compute::{AttemptRef, ExecutorKind, NOBODY, TombstoneEvidence};
use aruna_core::errors::StorageError;
use aruna_core::events::Event;

use super::*;

fn job() -> JobId {
    JobId::from_bytes([5; 16])
}

fn attempt() -> AttemptRef {
    AttemptRef::new(job().to_string().to_lowercase(), 1)
}

fn intent() -> AttemptIntent {
    AttemptIntent {
        attempt_no: 1,
        external_name: attempt().external_name(),
        executor_kind: "docker".to_string(),
        pinned_image: "alpine".to_string(),
        attempt_epoch: 3,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: home_digest("docker", None),
    }
}

/// The facts of the attempt's backend, now living at `home`.
fn facts(home: [u8; 32]) -> IoResult {
    answer(ComputeAnswer::Facts(BackendFacts {
        name: "docker".to_string(),
        kind: ExecutorKind::Docker,
        home_digest: home,
        config_digest: [0; 32],
        s3_mount: false,
        session: false,
        local_site: false,
        worker_location: None,
        run_as: NOBODY,
        nfs_share: None,
    }))
}

fn fence() -> FenceContext {
    FenceContext {
        attempt: attempt(),
        attempt_epoch: 3,
        controller_generation: 2,
    }
}

fn operation(intent: Option<AttemptIntent>) -> TerminalCleanupOperation {
    TerminalCleanupOperation::new(job(), Ulid::from_bytes([1; 16]), (intent, "key"), None)
}

fn answer(answer: ComputeAnswer) -> IoResult {
    IoResult::Event(Box::new(Event::Compute(Box::new(answer))))
}

fn authorized() -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, JobMutationError>(fence())))
}

fn compute_call(request: ComputeRequest) -> Next<()> {
    Next::Call(attempt_call("docker", &fence(), request))
}

fn tombstone_spec() -> ComputeRequest {
    ComputeRequest::Tombstone(TombstoneSpec { terminal_ref: None })
}

fn access() -> UserAccess {
    UserAccess {
        access_key: "key".to_string(),
        user_identity: Default::default(),
        group_id: Ulid::nil(),
        secret: aruna_core::credential_encryption::EncryptedS3Secret::empty(),
        expiry: std::time::SystemTime::UNIX_EPOCH,
        path_restrictions: None,
        issued_by: [0; 32],
        revoked_at: None,
        session: None,
    }
}

fn revoked() -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, RevokeUserError>(access())))
}

fn missing_key() -> IoResult {
    IoResult::Child(ChildOutcome::new(Err::<UserAccess, _>(
        RevokeUserError::NotFound,
    )))
}

fn is_child(next: &Result<Next<()>, JobError>) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

fn unbind_call() -> Next<()> {
    let unbind = RevokeMountsOperation::new("key".to_string());
    Next::Call(IoCall::child(unbind))
}

/// Answers the credential revoke with `reply`, then the revoke of the key's NFS bindings.
fn revoke_answered(
    cleanup: &mut TerminalCleanupOperation,
    reply: IoResult,
) -> Result<Next<()>, JobError> {
    assert_eq!(cleanup.next(reply), Ok(unbind_call()));
    cleanup.next(IoResult::Child(ChildOutcome::new(Ok::<usize, VfsError>(1))))
}

/// A cleanup that got its fence and waits for the answer to the backend fence.
fn fenced() -> TerminalCleanupOperation {
    let mut cleanup = operation(Some(intent()));
    assert!(is_child(&cleanup.first()));
    let backend = "docker".to_string();
    let read = super::compute_call(ComputeEffect::Facts { backend });
    assert_eq!(cleanup.next(authorized()), Ok(Next::Call(read)));
    assert_eq!(
        cleanup.next(facts(home_digest("docker", None))),
        Ok(compute_call(ComputeRequest::Fence))
    );
    cleanup
}

// A backend that moved to another home never removes an attempt it no longer holds.
#[test]
fn moved_home_retries() {
    let mut cleanup = operation(Some(intent()));
    cleanup.first().unwrap();
    cleanup.next(authorized()).unwrap();
    assert!(is_child(&cleanup.next(facts([9; 32]))));
    let message = "cleanup backend docker moved to another home since the attempt";
    assert_eq!(
        revoke_answered(&mut cleanup, missing_key()),
        Err(JobError::retryable(message))
    );
}

// The whole path: fence, cleanup, tombstone, its record, and the revoke.
#[test]
fn cleans_then_revokes() {
    let mut cleanup = fenced();
    assert_eq!(
        cleanup.next(answer(ComputeAnswer::Done(Ok(())))),
        Ok(compute_call(ComputeRequest::Cleanup))
    );
    assert_eq!(
        cleanup.next(answer(ComputeAnswer::Done(Ok(())))),
        Ok(compute_call(tombstone_spec()))
    );
    let tombstone = TombstoneEvidence {
        backend_ref: "gone".to_string(),
        attempt_epoch: 3,
    };
    let recorded = cleanup.next(answer(ComputeAnswer::Tombstone(Ok(tombstone))));
    assert!(is_child(&recorded));
    let control = AttemptControl {
        attempt_epoch: 3,
        execution_id: Ulid::nil(),
        controller_generation: 2,
        bound_token: None,
        tombstone_ref: None,
        output_commits: Vec::new(),
        output_record: None,
    };
    let stored = IoResult::Child(ChildOutcome::new(Ok::<_, JobMutationError>(control)));
    assert!(is_child(&cleanup.next(stored)));
    assert_eq!(revoke_answered(&mut cleanup, revoked()), Ok(Next::Done(())));
}

fn serving() -> (NodeId, RealmId) {
    (
        iroh::SecretKey::from_bytes(&[4; 32]).public(),
        RealmId([3; 32]),
    )
}

/// A cleanup on a node with a network, answered with the stop rows `stop`.
fn stop_built(intent: Option<AttemptIntent>, stop: JobWrites) -> TerminalCleanupOperation {
    let token = Ulid::from_bytes([1; 16]);
    let mut cleanup =
        TerminalCleanupOperation::new(job(), token, (intent.clone(), "key"), Some(serving()));
    let evidence = match intent {
        Some(_) => StopEvidence::Tombstoned,
        None => StopEvidence::NothingSubmitted,
    };
    let stop_read = StopRecordOperation::new(job(), evidence, serving());
    assert_eq!(cleanup.first(), Ok(Next::Call(IoCall::child(stop_read))));
    let built = cleanup.next(IoResult::Child(ChildOutcome::new(Ok::<_, JobError>(stop))));
    assert!(matches!(built, Ok(Next::Call(_))));
    cleanup
}

fn stop_rows() -> JobWrites {
    let key = aruna_core::types::Key::from(b"stop".to_vec());
    let row = |space: &'static str| (space, key.clone(), b"row".to_vec().into());
    vec![row("record"), row("outbox")]
}

fn drained() -> Result<Next<()>, JobError> {
    let kick = IoCall::Effect(Box::new(schedule_outbox_drain(Duration::ZERO)));
    Ok(Next::Then {
        output: (),
        calls: vec![kick],
    })
}

// The stop rows land in the tombstone's transaction, and a stored stop is offered at once.
#[test]
fn stop_with_tombstone() {
    let mut cleanup = stop_built(Some(intent()), stop_rows());
    cleanup.next(authorized()).unwrap();
    cleanup.next(facts(home_digest("docker", None))).unwrap();
    cleanup.next(answer(ComputeAnswer::Done(Ok(())))).unwrap();
    cleanup.next(answer(ComputeAnswer::Done(Ok(())))).unwrap();
    let tombstone = TombstoneEvidence {
        backend_ref: "gone".to_string(),
        attempt_epoch: 3,
    };
    let token = Ulid::from_bytes([1; 16]);
    let record = record_stop_tombstone(job(), token, (3, "gone".to_string()), stop_rows());
    let recorded = cleanup.next(answer(ComputeAnswer::Tombstone(Ok(tombstone))));
    assert_eq!(recorded, Ok(Next::Call(IoCall::child(record))));
    let lost = IoResult::Child(ChildOutcome::new(Err::<AttemptControl, _>(
        JobMutationError::TokenMismatch,
    )));
    assert!(is_child(&cleanup.next(lost)));
    // A refused tombstone stored no stop, so nothing is offered.
    assert!(revoke_answered(&mut cleanup, revoked()).is_err());
}

// A run that never submitted writes its stop alone before the revoke.
#[test]
fn unsubmitted_stop_written() {
    let mut cleanup = stop_built(None, stop_rows());
    assert_eq!(cleanup.step, CleanupStep::StopWrite);
    assert!(is_child(&cleanup.next(IoResult::Done)));
    assert_eq!(revoke_answered(&mut cleanup, revoked()), drained());
    let mut nothing = stop_built(None, Vec::new());
    assert_eq!(revoke_answered(&mut nothing, revoked()), Ok(Next::Done(())));
}

// Without an attempt only the credential is revoked; a key already gone is fine.
#[test]
fn attemptless_only_revokes() {
    let mut cleanup = operation(None);
    assert!(is_child(&cleanup.first()));
    assert_eq!(
        revoke_answered(&mut cleanup, missing_key()),
        Ok(Next::Done(()))
    );
}

// An object the backend no longer holds still gets its tombstone.
#[test]
fn missing_object_tombstones() {
    let mut cleanup = fenced();
    cleanup.next(answer(ComputeAnswer::Done(Ok(())))).unwrap();
    let gone = BackendError::NotFound("attempt".to_string());
    assert_eq!(
        cleanup.next(answer(ComputeAnswer::Done(Err(gone)))),
        Ok(compute_call(tombstone_spec()))
    );
}

// A failed backend step still revokes, and the job fails with that step's error.
#[test]
fn backend_failure_revokes() {
    let mut cleanup = fenced();
    cleanup.next(answer(ComputeAnswer::Done(Ok(())))).unwrap();
    let down = BackendError::Unavailable("down".to_string());
    assert!(is_child(
        &cleanup.next(answer(ComputeAnswer::Done(Err(down))))
    ));
    let error = revoke_answered(&mut cleanup, missing_key()).unwrap_err();
    assert_eq!(error.kind, JobErrorKind::Retryable);
    assert!(error.message.starts_with("backend cleanup failed"));
}

// A failure no retry can change stays permanent.
#[test]
fn permanent_cleanup_failure() {
    let mut cleanup = fenced();
    cleanup.next(answer(ComputeAnswer::Done(Ok(())))).unwrap();
    let invalid = BackendError::InvalidSpec("bad".to_string());
    cleanup
        .next(answer(ComputeAnswer::Done(Err(invalid))))
        .unwrap();
    let error = revoke_answered(&mut cleanup, revoked()).unwrap_err();
    assert_eq!(error.kind, JobErrorKind::Permanent);
}

// A node without compute, or without this backend, retries the cleanup later.
#[test]
fn missing_backend_retries() {
    for (reply, message) in [
        (ComputeAnswer::NoCompute, "cleanup needs a compute backend"),
        (
            ComputeAnswer::NoBackend,
            "cleanup backend docker is unavailable",
        ),
    ] {
        let mut cleanup = fenced();
        assert!(is_child(&cleanup.next(answer(reply))));
        assert_eq!(
            revoke_answered(&mut cleanup, missing_key()),
            Err(JobError::retryable(message))
        );
    }
}

// A parent that is gone is final; another store failure is not.
#[test]
fn fence_claim_failures() {
    let cases = [
        (JobMutationError::NotFound, JobErrorKind::Permanent),
        (
            JobMutationError::Storage(StorageError::Timeout.to_string()),
            JobErrorKind::Retryable,
        ),
    ];
    for (failure, kind) in cases {
        let mut cleanup = operation(Some(intent()));
        cleanup.first().unwrap();
        let claim = IoResult::Child(ChildOutcome::new(Err::<FenceContext, _>(failure)));
        assert!(is_child(&cleanup.next(claim)));
        let error = revoke_answered(&mut cleanup, missing_key()).unwrap_err();
        assert_eq!(error.kind, kind);
    }
}

// A fence naming another attempt never reaches the backend.
#[test]
fn identity_mismatch_stops() {
    let mut other = intent();
    other.external_name = "aruna-other-a1".to_string();
    let mut cleanup = operation(Some(other));
    cleanup.first().unwrap();
    assert!(is_child(&cleanup.next(authorized())));
    assert_eq!(
        revoke_answered(&mut cleanup, missing_key()),
        Err(JobError::permanent("cleanup attempt identity mismatch"))
    );
}

// Both failures are reported, and one retryable failure makes the job retry.
#[test]
fn revoke_failure_joins() {
    let mut cleanup = fenced();
    let down = BackendError::Unavailable("down".to_string());
    cleanup
        .next(answer(ComputeAnswer::Done(Err(down))))
        .unwrap();
    let failed = RevokeUserError::StorageError(StorageError::Timeout);
    let reply = IoResult::Child(ChildOutcome::new(Err::<UserAccess, _>(failed)));
    let error = revoke_answered(&mut cleanup, reply).unwrap_err();
    assert_eq!(error.kind, JobErrorKind::Retryable);
    assert!(
        error
            .message
            .starts_with("workspace credential revoke failed")
    );
    assert!(error.message.contains("; backend fence failed"));
}

// A failed revoke of the key's NFS bindings retries the cleanup; a run without a key has none.
#[test]
fn mounts_revoke_retries() {
    let mut cleanup = operation(None);
    cleanup.first().unwrap();
    assert_eq!(cleanup.next(revoked()), Ok(unbind_call()));
    let down = Err::<usize, _>(VfsError::Unavailable("down".to_string()));
    let error = cleanup
        .next(IoResult::Child(ChildOutcome::new(down)))
        .unwrap_err();
    assert_eq!(error.kind, JobErrorKind::Retryable);
    assert!(
        error
            .message
            .starts_with("NFS mount bindings revoke failed")
    );
    let mut keyless = TerminalCleanupOperation::new(job(), Ulid::nil(), (None, ""), None);
    keyless.first().unwrap();
    assert_eq!(keyless.next(missing_key()), Ok(Next::Done(())));
}
