//! Tests the account changes that evict devices: their calls, refusals and repeats.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use ulid::Ulid;

const REALM: [u8; 32] = [8; 32];

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn user(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), RealmId::from_bytes(REALM))
}

/// The realm administrator, user 1, acting on node `here`.
fn actor(here: NodeId) -> Actor {
    Actor {
        node_id: here,
        user_id: user(1),
        realm_id: RealmId::from_bytes(REALM),
    }
}

fn caller() -> AuthContext {
    AuthContext::new(user(1), RealmId::from_bytes(REALM))
}

fn status_config(here: NodeId, active: bool) -> AccountStatusConfig {
    AccountStatusConfig {
        actor: actor(here),
        auth_context: caller(),
        target: user(2),
        active,
        now: 1_000,
    }
}

fn revoke_config(here: NodeId) -> RevokeAllConfig {
    RevokeAllConfig {
        actor: actor(here),
        auth_context: caller(),
        target: user(2),
        now: 1_000,
    }
}

/// Node 1 of `kind`, devices 2 and 3 of user 2, device 4 of user 3 and server node 5.
fn realm(kind: RealmNodeKind) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(RealmId::from_bytes(REALM), Vec::new(), 3);
    config.ensure_node(node(1), kind);
    config.ensure_node(node(2), RealmNodeKind::User { owner: user(2) });
    config.ensure_node(node(3), RealmNodeKind::User { owner: user(2) });
    config.ensure_node(node(4), RealmNodeKind::User { owner: user(3) });
    config.ensure_node(node(5), RealmNodeKind::Server);
    config
}

fn answer<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn config_answer(kind: RealmNodeKind) -> IoResult {
    answer(Ok::<_, GetConfigError>(realm(kind)))
}

fn check_call(here: NodeId) -> IoCall {
    IoCall::child(DeviceCheckOperation::new(actor(here), caller(), user(2)))
}

fn evict_call() -> IoCall {
    IoCall::child(EvictOwnerOperation::new(actor(node(1)), user(2)))
}

/// The retirement of user 2's secrets on node `here`, which removes no device.
fn retire_call(here: NodeId) -> IoCall {
    IoCall::child(EvictOwnerOperation::new(actor(here), user(2)).secrets_only())
}

/// Runs the deactivation of user 2 up to its eviction call.
fn at_eviction(config: &AccountStatusConfig) -> StatusEvictOperation {
    let mut operation = StatusEvictOperation::new(config.clone());
    operation.first().unwrap();
    operation
        .next(answer(Ok::<_, EvictionError>(true)))
        .unwrap();
    let cut = operation.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(cut, Ok(Next::Call(evict_call())));
    operation
}

#[test]
fn owner_needs_grant() {
    // A device owner on a management node needs the onboarding grant, request policies included.
    let realm_id = RealmId::from_bytes(REALM);
    let mut check = DeviceCheckOperation::new(actor(node(1)), caller(), user(2));
    let read = IoCall::child(GetConfigOperation::new(realm_id));
    assert_eq!(check.first(), Ok(Next::Call(read)));
    let path = format!("/{realm_id}/admin/onboarding");
    let extras = PolicyRequestExtras::rest();
    let grant = AuthorizeOperation::new(realm_id, &caller(), &path, &Permission::WRITE, extras);
    let turn = check.next(config_answer(RealmNodeKind::Management));
    assert_eq!(turn, Ok(Next::Call(IoCall::child(grant))));
    let granted = answer(Ok::<_, AuthorizeError>(()));
    assert_eq!(check.next(granted), Ok(Next::Done(true)));
}

#[test]
fn missing_grant_refused() {
    // The refused grant ends the check, and both account changes stop before their first write.
    let denied = || EvictionError::Grant(AuthorizeError::PermissionDenied);
    let mut check = DeviceCheckOperation::new(actor(node(1)), caller(), user(2));
    check.first().unwrap();
    check
        .next(config_answer(RealmNodeKind::Management))
        .unwrap();
    let refused = answer(Err::<(), _>(AuthorizeError::PermissionDenied));
    assert_eq!(check.next(refused), Err(denied()));

    let mut status = StatusEvictOperation::new(status_config(node(1), false));
    assert_eq!(status.first(), Ok(Next::Call(check_call(node(1)))));
    let refused = answer(Err::<bool, _>(denied()));
    assert_eq!(status.next(refused), Err(denied()));
    let mut revoke = RevokeEvictOperation::new(revoke_config(node(1)));
    assert_eq!(revoke.first(), Ok(Next::Call(check_call(node(1)))));
    let refused = answer(Err::<bool, _>(denied()));
    assert_eq!(revoke.next(refused), Err(denied()));
}

#[test]
fn deviceless_needs_nothing() {
    // Another user's device and the infrastructure nodes never count, so user 6 passes on a
    // server node without a grant; user 2 owns devices there and needs a management node.
    let mut check = DeviceCheckOperation::new(actor(node(1)), caller(), user(6));
    check.first().unwrap();
    let turn = check.next(config_answer(RealmNodeKind::Server));
    assert_eq!(turn, Ok(Next::Done(false)));
    let mut owner = DeviceCheckOperation::new(actor(node(1)), caller(), user(2));
    owner.first().unwrap();
    let turn = owner.next(config_answer(RealmNodeKind::Server));
    assert_eq!(turn, Err(EvictionError::NotManagementNode));
}

#[test]
fn deactivation_evicts_devices() {
    // The grants, then the cutoff, the eviction and the status, each a run of its own.
    let config = status_config(node(1), false);
    let mut operation = StatusEvictOperation::new(config.clone());
    assert_eq!(operation.first(), Ok(Next::Call(check_call(node(1)))));
    let cutoff = AccountStatusOperation::new(config.clone()).cutoff_only();
    let turn = operation.next(answer(Ok::<_, EvictionError>(true)));
    assert_eq!(turn, Ok(Next::Call(IoCall::child(cutoff))));
    let turn = operation.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(turn, Ok(Next::Call(evict_call())));
    let mark = AccountStatusOperation::new(config).status_only();
    let evicted = answer(Ok::<_, EvictOwnerError>(vec![node(2), node(3)]));
    assert_eq!(operation.next(evicted), Ok(Next::Call(IoCall::child(mark))));
    let turn = operation.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(turn, Ok(Next::Done(())));
}

#[test]
fn failed_eviction_repeats() {
    // A refused removal ends the run after the cutoff and before the status, so the account
    // stays active and cut off; a repeat takes the same steps and completes it.
    let config = status_config(node(1), false);
    let mut operation = at_eviction(&config);
    let pending = EvictOwnerError::Remove(RemoveNodeError::DeletionPending);
    let refused = answer(Err::<Vec<NodeId>, _>(pending));
    let pending = EvictOwnerError::Remove(RemoveNodeError::DeletionPending);
    assert_eq!(operation.next(refused), Err(EvictionError::Evict(pending)));

    let mut repeat = at_eviction(&config);
    let mark = AccountStatusOperation::new(config).status_only();
    let evicted = answer(Ok::<_, EvictOwnerError>(vec![node(3)]));
    assert_eq!(repeat.next(evicted), Ok(Next::Call(IoCall::child(mark))));
    let turn = repeat.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(turn, Ok(Next::Done(())));
}

#[test]
fn reactivation_evicts_nothing() {
    // Reactivation reads no devices and changes only the status, also on a server node.
    let config = status_config(node(5), true);
    let mut operation = StatusEvictOperation::new(config.clone());
    let change = AccountStatusOperation::new(config);
    assert_eq!(operation.first(), Ok(Next::Call(IoCall::child(change))));
    let turn = operation.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(turn, Ok(Next::Done(())));
}

#[test]
fn service_account_anywhere() {
    // An account without devices, such as a service account, changes in one unchanged run on a
    // server node, without the eviction grant; then only its secrets there are retired.
    let config = status_config(node(5), false);
    let mut operation = StatusEvictOperation::new(config.clone());
    assert_eq!(operation.first(), Ok(Next::Call(check_call(node(5)))));
    let whole = AccountStatusOperation::new(config);
    let turn = operation.next(answer(Ok::<_, EvictionError>(false)));
    assert_eq!(turn, Ok(Next::Call(IoCall::child(whole))));
    let turn = operation.next(answer(Ok::<_, AccountStatusError>(())));
    assert_eq!(turn, Ok(Next::Call(retire_call(node(5)))));
    let retired = answer(Ok::<_, EvictOwnerError>(Vec::<NodeId>::new()));
    assert_eq!(operation.next(retired), Ok(Next::Done(())));
}

#[test]
fn revocation_evicts_devices() {
    // The grants, then the cutoff of every token, then the eviction.
    let config = revoke_config(node(1));
    let mut operation = RevokeEvictOperation::new(config.clone());
    assert_eq!(operation.first(), Ok(Next::Call(check_call(node(1)))));
    let revoke = IoCall::child(RevokeAllOperation::new(config));
    let turn = operation.next(answer(Ok::<_, EvictionError>(true)));
    assert_eq!(turn, Ok(Next::Call(revoke)));
    let turn = operation.next(answer(Ok::<_, RevokeAllError>(())));
    assert_eq!(turn, Ok(Next::Call(evict_call())));
    let evicted = answer(Ok::<_, EvictOwnerError>(vec![node(2), node(3)]));
    assert_eq!(operation.next(evicted), Ok(Next::Done(())));
}

#[test]
fn deviceless_revocation_retires() {
    // A user without devices loses the tokens on a server node, then only its secrets there are
    // retired; a failed retirement is reported after the cutoff.
    let config = revoke_config(node(5));
    let mut operation = RevokeEvictOperation::new(config.clone());
    assert_eq!(operation.first(), Ok(Next::Call(check_call(node(5)))));
    let revoke = IoCall::child(RevokeAllOperation::new(config.clone()));
    let turn = operation.next(answer(Ok::<_, EvictionError>(false)));
    assert_eq!(turn, Ok(Next::Call(revoke)));
    let turn = operation.next(answer(Ok::<_, RevokeAllError>(())));
    assert_eq!(turn, Ok(Next::Call(retire_call(node(5)))));
    let retired = answer(Ok::<_, EvictOwnerError>(Vec::<NodeId>::new()));
    assert_eq!(operation.next(retired), Ok(Next::Done(())));

    let mut failed = RevokeEvictOperation::new(config);
    failed.first().unwrap();
    failed.next(answer(Ok::<_, EvictionError>(false))).unwrap();
    failed.next(answer(Ok::<_, RevokeAllError>(()))).unwrap();
    let conflict = || EvictOwnerError::StorageError(StorageError::TransactionConflict);
    let turn = failed.next(answer(Err::<Vec<NodeId>, _>(conflict())));
    assert_eq!(turn, Err(EvictionError::Evict(conflict())));
}

#[test]
fn refused_cutoff_stops() {
    // A refused cutoff ends both changes before the eviction.
    let mut revoke = RevokeEvictOperation::new(revoke_config(node(1)));
    revoke.first().unwrap();
    revoke.next(answer(Ok::<_, EvictionError>(true))).unwrap();
    let refused = answer(Err::<(), _>(RevokeAllError::Refused));
    let turn = revoke.next(refused);
    assert_eq!(turn, Err(EvictionError::Revoke(RevokeAllError::Refused)));

    let mut status = StatusEvictOperation::new(status_config(node(1), false));
    status.first().unwrap();
    status.next(answer(Ok::<_, EvictionError>(true))).unwrap();
    let refused = answer(Err::<(), _>(AccountStatusError::Unauthorized));
    let turn = status.next(refused);
    assert_eq!(
        turn,
        Err(EvictionError::Status(AccountStatusError::Unauthorized))
    );
}

#[test]
fn unexpected_result_refused() {
    // A result that does not answer the call in flight ends the run.
    let mut status = StatusEvictOperation::new(status_config(node(1), false));
    status.first().unwrap();
    assert!(matches!(
        status.next(IoResult::Done),
        Err(EvictionError::Io(IoError::Unexpected { .. }))
    ));
    let mut revoke = RevokeEvictOperation::new(revoke_config(node(1)));
    revoke.first().unwrap();
    revoke.next(answer(Ok::<_, EvictionError>(false))).unwrap();
    let other = answer(Ok::<_, AccountStatusError>(()));
    assert!(matches!(
        revoke.next(other),
        Err(EvictionError::Io(IoError::Unexpected { .. }))
    ));
}

#[test]
fn refusals_log_quietly() {
    // A relayed call and the refusals a caller resolves are expected; an I/O fault is not.
    let pending = EvictionError::Evict(EvictOwnerError::Remove(RemoveNodeError::DeletionPending));
    let denied = EvictionError::Grant(AuthorizeError::PermissionDenied);
    for error in [EvictionError::NotManagementNode, denied, pending] {
        assert!(StatusEvictOperation::expected_error(&error));
        assert!(RevokeEvictOperation::expected_error(&error));
    }
    let fault = EvictionError::Io(IoError::Conflict);
    assert!(!StatusEvictOperation::expected_error(&fault));
    assert!(!RevokeEvictOperation::expected_error(&fault));
}
