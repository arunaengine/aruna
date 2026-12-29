//! Tests which credentials the cutoff sweep deletes, how it pages, and when a cutoff is gone.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::shares::store::{GetShareOperation, save_rows};
use aruna_core::auth::{user_cutoff_expiry, user_cutoff_hash};
use aruna_core::calls::ChildOutcome;
use aruna_core::credential_encryption::EncryptedS3Secret;
use aruna_core::effects::StorageEffect;
use aruna_core::structs::execution::job::local::workspace_credential_id;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::TokenRevocation;
use aruna_core::structs::storage::blob::never_expiry;
use aruna_core::structs::storage::share::{ShareLink, ShareMode, ShareTarget};
use aruna_core::testing::job_at;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_runner::driver::drive;
use ulid::Ulid;

const CUTOFF: u64 = 1_000_000;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn user(seed: u8) -> UserId {
    UserId::new(Ulid::from_bytes([seed; 16]), realm())
}

/// The key of a run of `owner` on this node that was started at unix second `started`.
fn run_key(owner: UserId, started: u64) -> UserAccess {
    UserAccess {
        access_key: workspace_credential_id(job_at(started * 1000, 5)),
        ..credential(owner, started, node(1), 5)
    }
}

/// A never-expiring credential of `owner` issued at unix second `issued` by `issuer`.
fn credential(owner: UserId, issued: u64, issuer: NodeId, serial: u128) -> UserAccess {
    UserAccess {
        access_key: Ulid::from_parts(issued * 1000, serial).to_string(),
        user_identity: owner,
        group_id: Ulid::from_bytes([9; 16]),
        secret: EncryptedS3Secret::empty(),
        expiry: never_expiry(),
        path_restrictions: None,
        issued_by: *issuer.as_bytes(),
        revoked_at: None,
        session: None,
    }
}

fn row(access: &UserAccess) -> (Key, Value) {
    let key = access.access_key.as_bytes().to_vec().into();
    (key, access.to_bytes().unwrap().into())
}

/// The realm configuration with a cutoff of `cut` at `CUTOFF`.
fn cutoffs(cut: UserId) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 3);
    config.revoked_tokens.push(TokenRevocation {
        token_hash: user_cutoff_hash(&cut),
        expires_at: user_cutoff_expiry(CUTOFF),
    });
    config
}

fn sweep(now: u64) -> CutoffSweepOperation {
    CutoffSweepOperation::new(CutoffSweepConfig {
        realm_id: realm(),
        node_id: node(1),
        now,
    })
}

#[test]
fn deletes_cut_off() {
    // Only this node's credential issued before the owner's live cutoff is deleted.
    let config = cutoffs(user(2));
    let actor = Actor {
        node_id: node(1),
        user_id: user(2),
        realm_id: realm(),
    };
    let doomed = credential(user(2), CUTOFF - 10, node(1), 1);
    let rows = vec![
        row(&doomed),
        row(&credential(user(2), CUTOFF + 10, node(1), 2)),
        row(&credential(user(2), CUTOFF - 10, node(3), 3)),
        row(&credential(user(4), CUTOFF - 10, node(1), 4)),
    ];
    let mut operation = sweep(CUTOFF + 60);
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    let value = Some(config.to_bytes(&actor).unwrap().into());
    let next = operation.next(IoResult::Values(vec![value]));
    let first_page = Next::Call(IoCall::Page {
        space: USER_ACCESS_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after: None,
        limit: PAGE,
    });
    assert_eq!(next, Ok(first_page));

    let last = rows[3].0.clone();
    let page = IoResult::Page {
        rows,
        next: Some(last.clone()),
    };
    let next = operation.next(page);
    assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
    assert!(
        operation.pending.is_empty(),
        "exactly one credential is cut off"
    );

    let revoked: Result<UserAccess, RevokeUserError> = Ok(doomed.clone());
    let next = operation.next(IoResult::Child(ChildOutcome::new(revoked)));
    let Ok(Next::Call(IoCall::Page { after, .. })) = next else {
        panic!("expected the next page, got {next:?}");
    };
    assert_eq!(after, Some(last));
    let empty = || IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    let next = operation.next(empty());
    assert!(matches!(next, Ok(Next::Call(IoCall::Page { .. }))));
    assert_eq!(operation.next(empty()), Ok(Next::Done(1)));
}

#[test]
fn judges_run_keys() {
    let mut operation = sweep(CUTOFF + 60);
    operation.cutoffs = Some(cutoffs(user(2)));
    assert!(!operation.cut_off(&run_key(user(2), CUTOFF)));
    assert!(operation.cut_off(&run_key(user(2), CUTOFF - 1)));
}

#[test]
fn pruned_cutoff_keeps() {
    // Once the cutoff left the revocation set the sweep cannot see it; it must run before.
    let mut operation = sweep(user_cutoff_expiry(CUTOFF) + 1);
    operation.cutoffs = Some(cutoffs(user(2)));
    assert!(!operation.cut_off(&credential(user(2), CUTOFF - 10, node(1), 1)));
    operation.config.now = user_cutoff_expiry(CUTOFF) - 1;
    assert!(operation.cut_off(&credential(user(2), CUTOFF - 10, node(1), 1)));
}

#[test]
fn missing_config_finishes() {
    let mut operation = sweep(CUTOFF);
    let read = IoResult::Values(vec![None]);
    assert_eq!(operation.next(read), Ok(Next::Done(0)));

    // A result that does not fit the state fails the sweep instead of being ignored.
    let mut operation = sweep(CUTOFF);
    let revoked: Result<UserAccess, RevokeUserError> = Err(RevokeUserError::NotFound);
    let wrong = IoResult::Child(ChildOutcome::new(revoked));
    assert!(matches!(
        operation.next(wrong),
        Err(CutoffSweepError::Io(IoError::Unexpected { .. }))
    ));
}

/// A never-expiring share link `owner` made at unix second `created_at`.
fn share_link(owner: UserId, created_at: u64, serial: u8) -> ShareLink {
    ShareLink {
        id: Ulid::from_bytes([serial; 16]),
        group_id: Ulid::from_bytes([9; 16]),
        target: ShareTarget::Bucket {
            bucket: "data".into(),
        },
        mode: ShareMode::Read,
        created_by: owner,
        created_at,
        label: String::new(),
        expires_at: None,
        password: None,
        secret: [5; 32],
        signing_key: [6; 32],
        revoked_at: None,
    }
}

// A cutoff leaves the revocation set one day, so the sweep must end the links themselves.
#[tokio::test]
async fn closes_cut_links() {
    let context = aruna_runner::testing::memory_context();
    let actor = Actor {
        node_id: node(1),
        user_id: user(2),
        realm_id: realm(),
    };
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let config = cutoffs(user(2)).to_bytes(&actor).unwrap();
    let mut writes = vec![(
        target.storage_keyspace(),
        target.storage_key(),
        config.into(),
    )];
    let links = [
        share_link(user(2), CUTOFF - 10, 1),
        share_link(user(2), CUTOFF, 2),
        share_link(user(4), CUTOFF - 10, 3),
    ];
    for link in &links {
        writes.extend(save_rows(link).unwrap());
    }
    // A link in an older form cannot be read and must not keep the others open.
    let older = (vec![0u8; 16].into(), b"older form".to_vec().into());
    writes.push((SHARE_LINK_KEYSPACE, older.0, older.1));
    let effect = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(effect).await;

    drive(sweep(CUTOFF + 60), &context).await.unwrap();

    let mut ended = Vec::new();
    for link in links {
        let read = drive(GetShareOperation::new(link.id), &context).await;
        ended.push(read.unwrap().unwrap().revoked_at);
    }
    assert_eq!(ended, [Some(CUTOFF + 60), None, None]);
}
