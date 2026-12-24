//! Exercises enrollment serialization and the durable onboarding deletion snapshot.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::SystemTime;

use aruna_core::calls::CallRun;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{GROUP_DELETE_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::structs::identity::group_delete::{
    GroupDeletePhase, GroupDeleteRecord, GroupDeletionError, GroupWriteError, MembershipFence,
};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::placement::record::{
    BandPool, FIRST_GRANTABLE_HANDLE, HANDLE_BANDS, band_start,
};
use ed25519_dalek::SigningKey;
use tempfile::tempdir;
use ulid::Ulid;

use super::coordinator::InstallOnboardingOperation;
use super::prepare::PrepareOperation;
use super::tests::{commit, prepare};
use crate::groups::fence::GroupWriteOperation;
use crate::onboarding::issue_ticket::{IssueSyncInput, IssueSyncOperation};
use crate::realm::ensure_config::{EnsureConfigError, EnsureConfigOperation, EnsureConfigParams};
use crate::tests::deletion::{Fixture, context, node, read, write};
use aruna_runner::driver::drive;

fn enrollment(fixture: &Fixture) -> EnsureConfigOperation {
    EnsureConfigOperation::new(EnsureConfigParams {
        actor: fixture.actor.clone(),
        target_node_id: node(2),
        target_node_kind: RealmNodeKind::Server,
        metadata_replication_factor: 1,
        realm_description: String::new(),
        create_if_missing: false,
        reject_kind_mismatch: true,
    })
}

async fn enroll_fixture() -> Fixture {
    let mut fixture = Fixture::new(&[1]).await;
    fixture.config.band_pools.push(BandPool {
        pool_id: Ulid::from_bytes([7; 16]),
        parent: None,
        issuer: fixture.actor.node_id,
        owner: fixture.actor.node_id,
        start: FIRST_GRANTABLE_HANDLE,
        end: band_start(HANDLE_BANDS),
    });
    write(
        &fixture.context,
        REALM_CONFIG_KEYSPACE,
        fixture.plan.realm_id.as_bytes().to_vec(),
        fixture.config.to_bytes(&fixture.actor).unwrap(),
    )
    .await;
    fixture
}

#[tokio::test]
async fn prepare_blocks_enrollment() {
    let fixture = enroll_fixture().await;
    prepare(&fixture, 1).await.unwrap();
    assert_eq!(
        drive(enrollment(&fixture), &fixture.context).await,
        Err(EnsureConfigError::DeletionPending)
    );
    drive(
        PrepareOperation::new(
            fixture.plan.clone(),
            GroupDeletePhase::Cancelled,
            fixture.actor.node_id,
            SystemTime::UNIX_EPOCH,
        ),
        &fixture.context,
    )
    .await
    .unwrap();
    let config = drive(enrollment(&fixture), &fixture.context).await.unwrap();
    assert!(config.has_node(node(2)));
}

#[tokio::test]
async fn enrollment_conflicts_prepare() {
    let fixture = enroll_fixture().await;
    let mut operation = CallRun::new(enrollment(&fixture));
    let mut effects = VecDeque::from_iter(operation.start());
    let mut prepared = false;
    while !operation.is_complete() {
        let Effect::Storage(effect) = effects.pop_front().expect("enrollment must progress") else {
            panic!("unexpected enrollment effect");
        };
        if matches!(effect, StorageEffect::CommitTransaction { .. }) {
            assert!(!prepared);
            prepare(&fixture, 1).await.unwrap();
            prepared = true;
        }
        let event = fixture
            .context
            .storage_handle
            .send_storage_effect(effect)
            .await;
        effects.extend(operation.step(event));
    }
    assert!(prepared);
    assert!(matches!(
        operation.finalize(),
        Err(EnsureConfigError::StorageError(
            StorageError::TransactionConflict
        ))
    ));
}

#[tokio::test]
async fn enrollment_invalidates_prepare() {
    let fixture = enroll_fixture().await;
    drive(enrollment(&fixture), &fixture.context).await.unwrap();
    assert!(matches!(
        prepare(&fixture, 1).await,
        Err(GroupDeletionError::Conflict(_))
    ));
    assert!(
        read(
            &fixture.context,
            GROUP_DELETE_KEYSPACE,
            fixture.plan.group_id.to_bytes().to_vec()
        )
        .await
        .is_none()
    );
}

#[tokio::test]
async fn commit_reopens_enrollment() {
    let fixture = enroll_fixture().await;
    let proof = prepare(&fixture, 1).await.unwrap();
    commit(&fixture, vec![proof]).await.unwrap();
    assert!(
        drive(enrollment(&fixture), &fixture.context)
            .await
            .unwrap()
            .has_node(node(2))
    );
    let fence = read(
        &fixture.context,
        GROUP_DELETE_KEYSPACE,
        MembershipFence::key(fixture.plan.realm_id).to_vec(),
    )
    .await;
    assert!(
        MembershipFence::from_value(fence.as_deref())
            .unwrap()
            .pending
            .is_empty()
    );
}

#[tokio::test]
async fn ticket_installs_tombstone() {
    let fixture = enroll_fixture().await;
    let proof = prepare(&fixture, 1).await.unwrap();
    commit(&fixture, vec![proof]).await.unwrap();
    drive(enrollment(&fixture), &fixture.context).await.unwrap();
    let ticket = drive(
        IssueSyncOperation::new(IssueSyncInput {
            realm_signing_key: SigningKey::from_bytes(&[9; 32]),
            realm_id: fixture.plan.realm_id,
            node_id: node(2),
            issuer_node_id: fixture.actor.node_id,
            now: 100,
            ttl_secs: 300,
        }),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(ticket.payload.group_deletions.len(), 1);
    let dir = tempdir().unwrap();
    let joined = context(dir.path());
    for _ in 0..2 {
        drive(
            InstallOnboardingOperation::new(&ticket, fixture.plan.realm_id, node(2), 100),
            &joined,
        )
        .await
        .unwrap();
    }
    joined.storage_handle.close().await;
    let joined = context(dir.path());
    assert!(
        read(
            &joined,
            GROUP_KEYSPACE,
            fixture.plan.group_id.to_bytes().to_vec()
        )
        .await
        .is_none()
    );
    assert_eq!(
        drive(
            GroupWriteOperation::new(fixture.plan.group_id, Vec::new()),
            &joined
        )
        .await,
        Err(GroupWriteError::Deleted)
    );
    let mut tampered = ticket.clone();
    tampered.payload.group_deletions.clear();
    assert!(matches!(
        drive(
            InstallOnboardingOperation::new(&tampered, fixture.plan.realm_id, node(2), 100),
            &joined
        )
        .await,
        Err(GroupDeletionError::Invalid(_))
    ));
    assert!(matches!(
        drive(
            InstallOnboardingOperation::new(&ticket, fixture.plan.realm_id, node(3), 100),
            &joined
        )
        .await,
        Err(GroupDeletionError::Invalid(_))
    ));
    assert!(matches!(
        drive(
            InstallOnboardingOperation::new(&ticket, fixture.plan.realm_id, node(2), 401),
            &joined
        )
        .await,
        Err(GroupDeletionError::Invalid(_))
    ));
}

// A deletion from before the history of the realm has no event, and a new node would refuse it. It
// gets that one with the signed state of the group.
#[tokio::test]
async fn old_deletion_stays() {
    let fixture = enroll_fixture().await;
    let proof = prepare(&fixture, 1).await.unwrap();
    commit(&fixture, vec![proof]).await.unwrap();
    let key = fixture.plan.group_id.to_bytes().to_vec();
    let row = read(&fixture.context, GROUP_DELETE_KEYSPACE, key.clone()).await;
    let mut record = GroupDeleteRecord::from_bytes(&row.unwrap()).unwrap();
    record.event = None;
    let row = record.to_bytes().unwrap();
    write(&fixture.context, GROUP_DELETE_KEYSPACE, key, row).await;
    let input = IssueSyncInput {
        realm_signing_key: SigningKey::from_bytes(&[9; 32]),
        realm_id: fixture.plan.realm_id,
        node_id: node(2),
        issuer_node_id: fixture.actor.node_id,
        now: 100,
        ttl_secs: 300,
    };
    let ticket = drive(IssueSyncOperation::new(input), &fixture.context);
    let ticket = ticket.await.unwrap();
    let dir = tempdir().unwrap();
    let install = InstallOnboardingOperation::new(&ticket, fixture.plan.realm_id, node(2), 100);
    drive(install, &context(dir.path())).await.unwrap();
}
