//! Tests realm quota updates: limit checks, authorization, newer writes and duplicates.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::document_repository::GetConfigOperation;
use aruna_core::calls::ChildOutcome;
use aruna_core::document::DocumentTarget;
use aruna_core::structs::identity::realm::{
    GroupQuotaOverride, RealmConfigDocument, RealmId, RealmNodeKind, UserCapOverride,
};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::memory_context;
use ulid::Ulid;

fn actor(seed: u8, realm_id: RealmId) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([seed; 16]), realm_id),
        realm_id,
    }
}

fn auth(actor: &Actor) -> AuthContext {
    AuthContext::new(actor.user_id, actor.realm_id)
}

fn quota_config(actor: &Actor, quota: QuotaConfig) -> SetQuotaConfig {
    SetQuotaConfig {
        actor: actor.clone(),
        auth_context: auth(actor),
        quota,
        replicas: ReplicaQuota::default(),
    }
}

/// The realm admin role only grants what the operation checks, so the
/// permission sub-operation decides on stored rules like production does.
async fn seed_realm_admin(ctx: &DriverContext, actor: &Actor) {
    crate::tests::realm::seed_realm_admin(ctx, actor).await;
}

fn management_config(realm_id: RealmId, actor: &Actor) -> RealmConfigDocument {
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(actor.node_id, RealmNodeKind::Management);
    document
}

async fn seed_config(ctx: &DriverContext, actor: &Actor, document: &RealmConfigDocument) {
    crate::tests::realm::seed_config(ctx, actor, document).await;
}

fn custom_quota() -> QuotaConfig {
    QuotaConfig {
        default_quota_bytes: Some(1_000_000),
        grace_factor_percent: 120,
        warn_threshold_percent: 90,
        group_overrides: vec![GroupQuotaOverride {
            group_id: Ulid::from_bytes([7; 16]),
            quota_bytes: Some(2_000_000),
            grace_factor_percent: Some(150),
        }],
        groups_per_user: Some(5),
        group_cap_overrides: vec![UserCapOverride {
            user_id: UserId::local(Ulid::from_bytes([8; 16]), RealmId::from_bytes([1; 32])),
            max_groups: Some(10),
        }],
        devices_per_user: Some(4),
        device_request_rate: Some(600),
        device_concurrent_pulls: Some(8),
    }
}

#[tokio::test]
async fn quota_round_trips() {
    let ctx = memory_context();
    let realm_id = RealmId::from_bytes([1; 32]);
    let actor = actor(1, realm_id);
    let document = management_config(realm_id, &actor);
    seed_config(&ctx, &actor, &document).await;
    seed_realm_admin(&ctx, &actor).await;

    let quota = custom_quota();
    let replicas = ReplicaQuota {
        count: true,
        groups: [(Ulid::from_bytes([7; 16]), false)].into(),
    };
    let config = SetQuotaConfig {
        replicas: replicas.clone(),
        ..quota_config(&actor, quota.clone())
    };
    let stored = drive(SetQuotaOperation::new(config), &ctx).await.unwrap();
    assert_eq!(stored.quota, quota);
    assert_eq!(stored.replica_quota, replicas);

    let reread = drive(GetConfigOperation::new(realm_id), &ctx)
        .await
        .unwrap();
    assert_eq!(reread.quota, quota);
    assert_eq!(reread.replica_quota, replicas);
    assert_eq!(reread.quota.devices_per_user, Some(4));
    assert_eq!(reread.quota.device_request_rate, Some(600));
    assert_eq!(reread.quota.device_concurrent_pulls, Some(8));
}

#[tokio::test]
async fn rejects_zero_limits() {
    // Zero would silence every enrolled device; unset is the uncapped value.
    let ctx = memory_context();
    let realm_id = RealmId::from_bytes([1; 32]);
    let actor = actor(1, realm_id);
    let document = management_config(realm_id, &actor);
    seed_config(&ctx, &actor, &document).await;
    seed_realm_admin(&ctx, &actor).await;

    for quota in [
        QuotaConfig {
            device_request_rate: Some(0),
            ..Default::default()
        },
        QuotaConfig {
            device_concurrent_pulls: Some(0),
            ..Default::default()
        },
    ] {
        let error = drive(SetQuotaOperation::new(quota_config(&actor, quota)), &ctx)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            SetQuotaError::InvalidQuota { reason }
                if reason.starts_with("device_")
        ));
    }
}

#[tokio::test]
async fn rejects_zero_cap() {
    // A zero `devices_per_user` would enroll nobody; unset means no cap.
    let ctx = memory_context();
    let realm_id = RealmId::from_bytes([1; 32]);
    let actor = actor(1, realm_id);
    let document = management_config(realm_id, &actor);
    seed_config(&ctx, &actor, &document).await;
    seed_realm_admin(&ctx, &actor).await;

    let quota = QuotaConfig {
        devices_per_user: Some(0),
        ..Default::default()
    };

    let error = drive(SetQuotaOperation::new(quota_config(&actor, quota)), &ctx)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SetQuotaError::InvalidQuota { reason }
            if reason.contains("max_devices_per_user")
    ));
}

#[tokio::test]
async fn missing_config_fails() {
    let ctx = memory_context();
    let realm_id = RealmId::from_bytes([2; 32]);
    let actor = actor(2, realm_id);
    seed_realm_admin(&ctx, &actor).await;

    let error = drive(
        SetQuotaOperation::new(quota_config(&actor, QuotaConfig::default())),
        &ctx,
    )
    .await
    .unwrap_err();
    assert_eq!(error, SetQuotaError::ConfigMissing);
}

#[tokio::test]
async fn refuses_server_node() {
    // A realm admin token still may not write the config on a server node.
    let ctx = memory_context();
    let realm_id = RealmId::from_bytes([5; 32]);
    let actor = actor(5, realm_id);
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.ensure_node(actor.node_id, RealmNodeKind::Server);
    seed_config(&ctx, &actor, &document).await;
    seed_realm_admin(&ctx, &actor).await;

    let error = drive(
        SetQuotaOperation::new(quota_config(&actor, custom_quota())),
        &ctx,
    )
    .await
    .unwrap_err();
    assert_eq!(error, SetQuotaError::NotManagementNode);
}

fn checked(
    allowed: Result<bool, AuthorizationError>,
) -> Result<Next<RealmConfigDocument>, SetQuotaError> {
    let actor = actor(1, RealmId::from_bytes([1; 32]));
    let mut operation = SetQuotaOperation::new(quota_config(&actor, custom_quota()));
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    operation.next(IoResult::Child(ChildOutcome::new(allowed)))
}

#[test]
fn denied_is_terminal() {
    assert_eq!(checked(Ok(false)), Err(SetQuotaError::Unauthorized));
}

#[test]
fn capacity_not_denied() {
    // Storage exhaustion inside the check is infrastructure, not a verdict.
    let capacity = AuthorizationError::StorageError(StorageError::CleanupCapacity);
    assert_eq!(
        checked(Err(capacity)),
        Err(SetQuotaError::StorageError(StorageError::CleanupCapacity))
    );
}

#[test]
fn allowed_runs_write() {
    // The change runs as a write child that reruns from its read after a lost commit.
    assert!(matches!(
        checked(Ok(true)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    crate::realm::commit_retry::retries_conflicts::<QuotaWrite>();
}

#[test]
fn write_keeps_newer() {
    // The write builds on the config and admin state it reads, so what another writer
    // committed before survives, and the config comes out only after the commit.
    let realm_id = RealmId::from_bytes([1; 32]);
    let owner = actor(1, realm_id);
    let other = actor(9, realm_id);
    let mut newer = management_config(realm_id, &owner);
    newer.description = "changed elsewhere".to_string();
    newer.ensure_node(other.node_id, RealmNodeKind::Server);
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut reducer = AdminDocumentState::new(target.clone());
    let prior = reducer
        .apply_operation(
            &other,
            AdminDocumentOperation::ConfigDescriptionSet {
                description: "changed elsewhere".to_string(),
            },
            ulid::Ulid::generate(),
        )
        .unwrap();
    let (_, _, reducer_value) = reducer_state_entry(&reducer).unwrap();
    let document_target = DocumentTarget::RealmConfig { realm_id };
    let document_key = (
        document_target.storage_keyspace(),
        document_target.storage_key(),
    );
    let reducer_key = (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target));

    let mut write = QuotaWrite::new(Arc::new(quota_config(&owner, custom_quota())));
    assert_eq!(
        write.first(),
        Ok(Next::Call(IoCall::Read(vec![
            document_key.clone(),
            reducer_key.clone()
        ])))
    );
    let read = IoResult::Values(vec![
        Some(newer.to_bytes(&owner).unwrap().into()),
        Some(reducer_value),
    ]);
    let Ok(Next::Call(IoCall::Write(writes))) = write.next(read) else {
        panic!("the write stores its rows in one batch");
    };
    let value_of = |(space, key): &(&'static str, Key)| {
        writes
            .iter()
            .find(|(write_space, write_key, _)| write_space == space && write_key == key)
            .map(|(_, _, value)| value.clone())
            .expect("the retry rewrites this row")
    };
    let written = RealmConfigDocument::from_bytes(&value_of(&document_key)).unwrap();
    assert_eq!(written.description, "changed elsewhere");
    assert_eq!(
        crate::realm::mutate_placement::node_kind(&written, other.node_id),
        Some(RealmNodeKind::Server)
    );
    assert_eq!(written.quota, custom_quota());
    let state = aruna_core::reducer::decode_reducer_state(&value_of(&reducer_key)).unwrap();
    assert!(state.applied_event_ids.contains(&prior.event_id));
    assert_eq!(state.applied_event_ids.len(), 3);

    let Ok(Next::Then { output, .. }) = write.next(IoResult::Done) else {
        panic!("expected the config with the drain wake");
    };
    assert_eq!(output.description, "changed elsewhere");
}

#[test]
fn foreign_token_denied() {
    let realm_id = RealmId::from_bytes([1; 32]);
    let actor = actor(1, realm_id);
    let mut config = quota_config(&actor, custom_quota());
    config.auth_context.realm_id = RealmId::from_bytes([2; 32]);
    let mut operation = SetQuotaOperation::new(config);
    assert_eq!(operation.first(), Err(SetQuotaError::Unauthorized));
}

#[test]
fn rejects_warn_threshold() {
    let too_low = QuotaConfig {
        warn_threshold_percent: 0,
        ..QuotaConfig::default()
    };
    assert!(matches!(
        validate_quota(&too_low),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
    let too_high = QuotaConfig {
        warn_threshold_percent: 101,
        ..QuotaConfig::default()
    };
    assert!(matches!(
        validate_quota(&too_high),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn rejects_low_grace() {
    let quota = QuotaConfig {
        grace_factor_percent: 99,
        ..QuotaConfig::default()
    };
    assert!(matches!(
        validate_quota(&quota),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn rejects_duplicate_group() {
    let mut quota = QuotaConfig::default();
    let group_id = Ulid::from_bytes([3; 16]);
    quota.group_overrides = vec![
        GroupQuotaOverride {
            group_id,
            quota_bytes: Some(1),
            grace_factor_percent: None,
        },
        GroupQuotaOverride {
            group_id,
            quota_bytes: Some(2),
            grace_factor_percent: None,
        },
    ];
    assert!(matches!(
        validate_quota(&quota),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn rejects_duplicate_user() {
    let mut quota = QuotaConfig::default();
    let user_id = UserId::local(Ulid::from_bytes([4; 16]), RealmId::from_bytes([1; 32]));
    quota.group_cap_overrides = vec![
        UserCapOverride {
            user_id,
            max_groups: Some(1),
        },
        UserCapOverride {
            user_id,
            max_groups: Some(2),
        },
    ];
    assert!(matches!(
        validate_quota(&quota),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn rejects_override_grace() {
    let quota = QuotaConfig {
        group_overrides: vec![GroupQuotaOverride {
            group_id: Ulid::from_bytes([5; 16]),
            quota_bytes: Some(1),
            grace_factor_percent: Some(99),
        }],
        ..QuotaConfig::default()
    };
    assert!(matches!(
        validate_quota(&quota),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn accepts_override_grace() {
    let quota = QuotaConfig {
        group_overrides: vec![GroupQuotaOverride {
            group_id: Ulid::from_bytes([5; 16]),
            quota_bytes: Some(1),
            grace_factor_percent: Some(100),
        }],
        ..QuotaConfig::default()
    };
    assert!(validate_quota(&quota).is_ok());
}

#[test]
fn rejects_unlimited_grace() {
    let quota = QuotaConfig {
        group_overrides: vec![GroupQuotaOverride {
            group_id: Ulid::from_bytes([6; 16]),
            quota_bytes: None,
            grace_factor_percent: Some(110),
        }],
        ..QuotaConfig::default()
    };
    assert!(matches!(
        validate_quota(&quota),
        Err(SetQuotaError::InvalidQuota { .. })
    ));
}

#[test]
fn accepts_default_quota() {
    assert!(validate_quota(&QuotaConfig::default()).is_ok());
}

#[test]
fn allows_zero_cap() {
    let realm_id = RealmId::from_bytes([7; 32]);
    let user_id = UserId::local(Ulid::from_bytes([8; 16]), realm_id);
    let quota = QuotaConfig {
        groups_per_user: Some(0),
        group_cap_overrides: vec![UserCapOverride {
            user_id,
            max_groups: Some(0),
        }],
        ..QuotaConfig::default()
    };
    assert!(validate_quota(&quota).is_ok());
    assert_eq!(quota.max_groups_for(&user_id), Some(0));
}

fn quota_conflict_state(
    realm_id: RealmId,
    quota_a: QuotaConfig,
    quota_b: QuotaConfig,
) -> AdminDocumentState {
    use aruna_core::admin_documents::{
        AdminDocumentClock, AdminDocumentEvent, AdminDocumentTarget,
    };

    fn node(seed: u8) -> aruna_core::id::NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = AdminDocumentState::new(target.clone());
    let quota_event =
        |seed: u8, origin: aruna_core::id::NodeId, quota: QuotaConfig| AdminDocumentEvent {
            event_id: Ulid::from_bytes([seed; 16]),
            target: target.clone(),
            origin_node_id: origin,
            origin_seq: 1,
            observed: AdminDocumentClock::default(),
            known_clocks: None,
            actor: actor(seed, realm_id),
            op: AdminDocumentOperation::ConfigQuotaSet { quota },
        };
    // Two concurrent events (neither observes the other) with divergent quota
    // values conflict on the quota path.
    state.apply(&quota_event(10, node(1), quota_a)).unwrap();
    state.apply(&quota_event(11, node(2), quota_b)).unwrap();
    state
}

#[test]
fn conflicted_quota_skipped() {
    let realm_id = RealmId::from_bytes([9; 32]);
    let quota_a = QuotaConfig {
        default_quota_bytes: Some(1_000),
        ..QuotaConfig::default()
    };
    let quota_b = QuotaConfig {
        default_quota_bytes: Some(2_000),
        ..QuotaConfig::default()
    };
    let state = quota_conflict_state(realm_id, quota_a, quota_b);
    assert!(state.conflicts.contains_key(CONFIG_QUOTA_PATH));
    assert!(state.materialized_realm_quota().is_none());

    let original = QuotaConfig {
        default_quota_bytes: Some(42),
        ..QuotaConfig::default()
    };
    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    document.quota = original.clone();
    apply_reducer_quota(&mut document, &state);
    assert_eq!(
        document.quota, original,
        "conflicted quota path must not clobber the stored quota"
    );
}

#[test]
fn materialized_quota_applied() {
    use aruna_core::admin_documents::{
        AdminDocumentClock, AdminDocumentEvent, AdminDocumentTarget,
    };

    let realm_id = RealmId::from_bytes([9; 32]);
    let quota = QuotaConfig {
        default_quota_bytes: Some(1_000),
        ..QuotaConfig::default()
    };
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = AdminDocumentState::new(target.clone());
    state
        .apply(&AdminDocumentEvent {
            event_id: Ulid::from_bytes([10; 16]),
            target,
            origin_node_id: iroh::SecretKey::from_bytes(&[1; 32]).public(),
            origin_seq: 1,
            observed: AdminDocumentClock::default(),
            known_clocks: None,
            actor: actor(1, realm_id),
            op: AdminDocumentOperation::ConfigQuotaSet {
                quota: quota.clone(),
            },
        })
        .unwrap();

    let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    apply_reducer_quota(&mut document, &state);
    assert_eq!(document.quota, quota);
}
