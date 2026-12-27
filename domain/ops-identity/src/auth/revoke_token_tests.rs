//! Tests token revocation: repeats, caps and reserves, orphan indexes and expiry pruning.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    AdminDocumentState, AdminDocumentTarget, DOCUMENT_STATE_KEYSPACE, REVOCATIONS_PER_ORIGIN,
    Revocation, RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenError, RevokeTokenOperation,
    reducer_state_key,
};
use crate::document_repository::GetConfigOperation;
use crate::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use crate::sync::outbox::record::admin_outbox_prefix;
use crate::users::account_status::{AccountStatusConfig, AccountStatusOperation};
use aruna_core::admin_checks::{
    AdminOperationFamily, validate_revocation_snapshot, validate_shape,
};
use aruna_core::admin_documents::AdminDocumentOperation;
use aruna_core::auth::MAX_TOKEN_LIFETIME;
use aruna_core::auth::bearer_token_hash;
use aruna_core::calls::{IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{OUTBOX_INDEX_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structured_id::clock_health::MAX_ID_SKEW;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::tempdir;
use ulid::Ulid;

async fn setup_realm() -> (tempfile::TempDir, DriverContext, Actor) {
    let dir = tempdir().unwrap();
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let realm_id = RealmId([31u8; 32]);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([6u8; 16]), realm_id),
        realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: actor.clone(),
            realm_description: "revocation realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .unwrap();
    (dir, context, actor)
}

fn revocation(actor: &Actor, token_hash: &str, expires_at: u64, now: u64) -> RevokeTokenConfig {
    RevokeTokenConfig {
        actor: actor.clone(),
        token_hash: token_hash.to_string(),
        expires_at,
        token_owner: actor.user_id,
        admission: RevokeTokenAdmission::SelfService,
        now,
    }
}

fn admin_request(
    actor: &Actor,
    token_hash: &str,
    token_owner: UserId,
    expires_at: u64,
    now: u64,
) -> RevokeTokenConfig {
    RevokeTokenConfig {
        actor: actor.clone(),
        token_hash: token_hash.to_string(),
        expires_at,
        token_owner,
        admission: RevokeTokenAdmission::Privileged,
        now,
    }
}

fn seed_state(actor: &Actor, count: usize) -> AdminDocumentState {
    seed_state_for(actor, actor.user_id, count)
}

fn seed_state_for(actor: &Actor, token_owner: UserId, count: usize) -> AdminDocumentState {
    let target = AdminDocumentTarget::RealmConfig {
        realm_id: actor.realm_id,
    };
    let mut state = AdminDocumentState::new(target);
    // A kept index makes seeding linear; a plain apply rebuilds it for every revocation.
    let mut revocations = state.revocation_index(state.revocation_floor);
    for index in 0..count {
        state
            .apply_revocation_operation(
                actor,
                AdminDocumentOperation::ConfigTokenRevoked {
                    token_hash: bearer_token_hash(&format!("seed-token-{index}")),
                    expires_at: 2_000,
                    token_owner,
                },
                &mut revocations,
                ulid::Ulid::generate(),
            )
            .unwrap();
    }
    state
}

async fn write_state(context: &DriverContext, state: &AdminDocumentState) {
    let (key_space, key, value) = reducer_state_entry(state).unwrap();
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected reducer state write event: {other:?}"),
    }
}

async fn write_index(context: &DriverContext, actor: &Actor, count: usize) {
    let prefix = admin_outbox_prefix(actor.node_id);
    let writes = (0..count)
        .map(|index| {
            let mut key = prefix.to_vec();
            key.extend_from_slice(&(index as u64).to_be_bytes());
            (OUTBOX_INDEX_KEYSPACE, key.into(), vec![1u8].into())
        })
        .collect();
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
        other => panic!("unexpected index write event: {other:?}"),
    }
}

async fn iter_values(
    context: &DriverContext,
    key_space: &'static str,
    prefix: Option<Key>,
) -> Vec<(Key, Value)> {
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix,
            start: None,
            limit: REVOCATIONS_PER_ORIGIN.saturating_add(1),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values,
        other => panic!("unexpected iteration event: {other:?}"),
    }
}

async fn token_records(context: &DriverContext, actor: &Actor) -> Vec<DocumentOutboxRecord> {
    iter_values(
        context,
        SYNC_OUTBOX_KEYSPACE,
        Some(admin_outbox_prefix(actor.node_id)),
    )
    .await
    .into_iter()
    .filter_map(|(_, value)| postcard::from_bytes(&value).ok())
    .filter(|record: &DocumentOutboxRecord| {
        matches!(
            &record.event,
            DocumentOutboxEvent::AdminOperation { event, .. }
                if matches!(
                    &event.op,
                    AdminDocumentOperation::ConfigTokenRevoked { .. }
                )
        )
    })
    .collect()
}

async fn index_values(context: &DriverContext, actor: &Actor) -> Vec<(Key, Value)> {
    iter_values(
        context,
        OUTBOX_INDEX_KEYSPACE,
        Some(admin_outbox_prefix(actor.node_id)),
    )
    .await
}

#[tokio::test]
async fn stores_revocation() {
    // The hash lands on the stored realm config and a later read returns it.
    let (_dir, context, actor) = setup_realm().await;
    let token_hash = bearer_token_hash("revoked-token");
    let document = drive(
        RevokeTokenOperation::new(revocation(&actor, &token_hash, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();
    assert!(document.token_revoked(&token_hash, 1_000));

    let read = drive(GetConfigOperation::new(actor.realm_id), &context)
        .await
        .unwrap();
    assert!(read.token_revoked(&token_hash, 1_000));
}

/// A caller's write transaction that folds a revocation in and then commits or fails.
#[derive(Debug, PartialEq)]
struct Folded {
    revocation: Revocation,
    commit: bool,
}

impl Operation for Folded {
    type Output = ();
    type Error = RevokeTokenError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, RevokeTokenError> {
        Ok(Next::Call(self.revocation.first()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, RevokeTokenError> {
        if let Some(call) = self.revocation.next(result)? {
            return Ok(Next::Call(call));
        }
        self.revocation.outcome()?.result()?;
        match self.commit {
            true => Ok(Next::Done(())),
            false => Err(RevokeTokenError::NotFinished),
        }
    }
}

#[tokio::test]
async fn revocation_follows_caller() {
    // Folded into the caller's transaction, the revocation commits or aborts with the caller.
    let (_dir, context, actor) = setup_realm().await;
    for commit in [false, true] {
        let token_hash = bearer_token_hash(&format!("joined-{commit}"));
        let config = revocation(&actor, &token_hash, 2_000, 1_000);
        let mut revocation = Revocation::new(config);
        revocation.set_event(Ulid::from_parts(1_000, 1).into());
        let folded = Folded { revocation, commit };
        assert_eq!(drive(folded, &context).await.is_ok(), commit);
        let read = drive(GetConfigOperation::new(actor.realm_id), &context)
            .await
            .unwrap();
        assert_eq!(read.token_revoked(&token_hash, 1_000), commit);
    }
}

#[tokio::test]
async fn repeat_revocation_accumulates() {
    // Revoking twice is idempotent, and a second token does not evict the first.
    let (_dir, context, actor) = setup_realm().await;
    let first = bearer_token_hash("first-token");
    let second = bearer_token_hash("second-token");
    drive(
        RevokeTokenOperation::new(revocation(&actor, &first, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();
    drive(
        RevokeTokenOperation::new(revocation(&actor, &first, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();

    assert_eq!(index_values(&context, &actor).await.len(), 1);
    assert_eq!(token_records(&context, &actor).await.len(), 1);
    let state = reducer_state(&context, actor.realm_id).await;
    assert_eq!(
        state
            .user_subject_ids
            .keys()
            .filter(|path| path.contains(&first))
            .count(),
        1
    );

    drive(
        RevokeTokenOperation::new(revocation(&actor, &second, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();

    let read = drive(GetConfigOperation::new(actor.realm_id), &context)
        .await
        .unwrap();
    assert_eq!(read.revoked_tokens.len(), 2);
    assert!(read.token_revoked(&first, 1_000));
    assert!(read.token_revoked(&second, 1_000));
}

#[tokio::test]
async fn repeat_noop_succeeds() {
    let (_dir, context, actor) = setup_realm().await;
    let token_hash = bearer_token_hash("repeat-noop");
    let config = revocation(&actor, &token_hash, 2_000, 1_000);
    drive(RevokeTokenOperation::new(config.clone()), &context)
        .await
        .unwrap();
    drive(RevokeTokenOperation::new(config), &context)
        .await
        .unwrap();
}

#[tokio::test]
async fn replacement_stays_bounded() {
    let (_dir, context, actor) = setup_realm().await;
    let token_hash = bearer_token_hash("replacement");
    for expiry in 2_000..2_070 {
        drive(
            RevokeTokenOperation::new(revocation(&actor, &token_hash, expiry, 1_000)),
            &context,
        )
        .await
        .unwrap();
    }

    assert_eq!(
        reducer_state(&context, actor.realm_id)
            .await
            .live_revocation_count(&actor.node_id, 1_000,),
        1
    );
    assert_eq!(
        reducer_state(&context, actor.realm_id)
            .await
            .live_owner_count(&actor.node_id, &actor.user_id, 1_000),
        1
    );
}

#[tokio::test]
async fn rejects_live_cap() {
    let (_dir, context, actor) = setup_realm().await;
    let state = seed_state(&actor, REVOCATIONS_PER_ORIGIN);
    write_state(&context, &state).await;

    let result = drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("capacity-token"),
            2_000,
            1_000,
        )),
        &context,
    )
    .await;

    assert!(matches!(result, Err(RevokeTokenError::CapacityReached)));
    let cleaned = reducer_state(&context, actor.realm_id).await;
    assert_eq!(cleaned.revocation_floor, 1_000);
    assert_eq!(
        cleaned.materialized_revoked_tokens(),
        state.materialized_revoked_tokens()
    );
    assert!(index_values(&context, &actor).await.is_empty());
}

#[tokio::test]
async fn rejects_self_reserve() {
    let (_dir, context, actor) = setup_realm().await;
    let state = seed_state(&actor, 896);
    write_state(&context, &state).await;

    let result = drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("self-reserve"),
            2_000,
            1_000,
        )),
        &context,
    )
    .await;

    assert!(matches!(result, Err(RevokeTokenError::CapacityReached)));
    let cleaned = reducer_state(&context, actor.realm_id).await;
    assert_eq!(cleaned.revocation_floor, 1_000);
    assert_eq!(
        cleaned.materialized_revoked_tokens(),
        state.materialized_revoked_tokens()
    );
}

#[tokio::test]
async fn enforces_owner_cap() {
    let (_dir, context, actor) = setup_realm().await;
    let state = seed_state_for(&actor, actor.user_id, 64);
    write_state(&context, &state).await;

    let result = drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("owner-cap"),
            2_000,
            1_000,
        )),
        &context,
    )
    .await;

    assert!(matches!(result, Err(RevokeTokenError::CapacityReached)));
    let cleaned = reducer_state(&context, actor.realm_id).await;
    assert_eq!(cleaned.revocation_floor, 1_000);
    assert_eq!(
        cleaned.materialized_revoked_tokens(),
        state.materialized_revoked_tokens()
    );

    let other = Actor {
        user_id: UserId::local(Ulid::from_bytes([8u8; 16]), actor.realm_id),
        ..actor
    };
    drive(
        RevokeTokenOperation::new(revocation(
            &other,
            &bearer_token_hash("other-owner"),
            2_000,
            1_000,
        )),
        &context,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn admin_uses_reserve() {
    let (_dir, context, actor) = setup_realm().await;
    let state = seed_state(&actor, 896);
    write_state(&context, &state).await;
    let admin = Actor {
        user_id: UserId::local(Ulid::from_bytes([8u8; 16]), actor.realm_id),
        ..actor
    };

    drive(
        RevokeTokenOperation::new(admin_request(
            &admin,
            &bearer_token_hash("admin-reserve"),
            actor.user_id,
            2_000,
            1_000,
        )),
        &context,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn rejects_transfer_cap() {
    let (_dir, context, actor) = setup_realm().await;
    let other = Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        user_id: actor.user_id,
        realm_id: actor.realm_id,
    };
    let transferred = bearer_token_hash("transfer-token");
    let mut state = seed_state(&actor, REVOCATIONS_PER_ORIGIN);
    state
        .apply_operation(
            &other,
            AdminDocumentOperation::ConfigTokenRevoked {
                token_hash: transferred.clone(),
                expires_at: 2_000,
                token_owner: actor.user_id,
            },
            ulid::Ulid::generate(),
        )
        .unwrap();
    write_state(&context, &state).await;

    let result = drive(
        RevokeTokenOperation::new(revocation(&actor, &transferred, 3_000, 1_000)),
        &context,
    )
    .await;

    assert!(matches!(result, Err(RevokeTokenError::CapacityReached)));
    let cleaned = reducer_state(&context, actor.realm_id).await;
    assert_eq!(cleaned.revocation_floor, 1_000);
    assert_eq!(
        cleaned.materialized_revoked_tokens(),
        state.materialized_revoked_tokens()
    );
    assert!(index_values(&context, &actor).await.is_empty());
}

#[tokio::test]
async fn cleans_orphan_index() {
    let (_dir, context, actor) = setup_realm().await;
    let state = seed_state(&actor, 1);
    write_state(&context, &state).await;
    write_index(&context, &actor, REVOCATIONS_PER_ORIGIN).await;

    let result = drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("index-capacity-token"),
            2_000,
            1_000,
        )),
        &context,
    )
    .await;

    assert!(result.is_ok());
    assert_ne!(reducer_state(&context, actor.realm_id).await, state);
    assert_eq!(index_values(&context, &actor).await.len(), 1);
}

#[tokio::test]
async fn prunes_expired_revocations() {
    // Once the revoked token can no longer validate its entry is dropped,
    // so the replicated set stays bounded and is not scanned forever. Its record still goes out.
    let (_dir, context, actor) = setup_realm().await;
    let stale = bearer_token_hash("stale-token");
    let fresh = bearer_token_hash("fresh-token");
    drive(
        RevokeTokenOperation::new(revocation(&actor, &stale, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();

    let document = drive(
        RevokeTokenOperation::new(revocation(&actor, &fresh, 4_000, 3_000)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(document.revoked_tokens.len(), 1);
    assert!(!document.token_revoked(&stale, 3_000));
    assert!(document.token_revoked(&fresh, 3_000));
    assert_eq!(index_values(&context, &actor).await.len(), 1);
    assert_eq!(token_records(&context, &actor).await.len(), 2);

    let read = drive(GetConfigOperation::new(actor.realm_id), &context)
        .await
        .unwrap();
    assert_eq!(read.revoked_tokens.len(), 1);
}

#[tokio::test]
async fn keeps_expiry_boundary() {
    let (_dir, context, actor) = setup_realm().await;
    let boundary = bearer_token_hash("boundary");
    drive(
        RevokeTokenOperation::new(revocation(&actor, &boundary, 2_000, 1_000)),
        &context,
    )
    .await
    .unwrap();

    drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("after-boundary"),
            4_000,
            2_000,
        )),
        &context,
    )
    .await
    .unwrap();

    assert_eq!(index_values(&context, &actor).await.len(), 2);
    assert_eq!(token_records(&context, &actor).await.len(), 2);
    let state = reducer_state(&context, actor.realm_id).await;
    assert!(state.materialized_revoked_tokens().contains_key(&boundary));
}

#[tokio::test]
async fn compacts_reducer_state() {
    // The reducer state behind the replicated set must shed expired entries
    // too, so repeated revocations cannot grow the stored state for good.
    let (_dir, context, actor) = setup_realm().await;
    let stale = bearer_token_hash("stale-token");
    let fresh = bearer_token_hash("fresh-token");
    for config in [
        revocation(&actor, &stale, 2_000, 1_000),
        revocation(&actor, &fresh, 4_000, 3_000),
    ] {
        drive(RevokeTokenOperation::new(config), &context)
            .await
            .unwrap();
    }

    let state = reducer_state(&context, actor.realm_id).await;
    assert_eq!(
        state.materialized_revoked_tokens(),
        std::collections::BTreeMap::from([(fresh, 4_000)])
    );
    assert!(
        !state
            .user_subject_ids
            .keys()
            .any(|path| path.contains(&stale))
    );
}

async fn reducer_state(context: &DriverContext, realm_id: RealmId) -> AdminDocumentState {
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    match context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: DOCUMENT_STATE_KEYSPACE,
            key: reducer_state_key(&target),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => aruna_core::reducer::decode_reducer_state(&bytes).expect("reducer state decodes"),
        other => panic!("unexpected reducer state read: {other:?}"),
    }
}

#[tokio::test]
async fn cutoff_marks_due() {
    // A new user cutoff marks encrypted buckets due in its transaction; a repeat does not.
    use aruna_core::keyspaces::{
        ABE_DUE_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE,
    };
    use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
    let (_dir, context, actor) = setup_realm().await;
    let settings = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        bucket_id: Some(Ulid::from_bytes([8u8; 16])),
        key_generation: 1,
        ..Default::default()
    };
    let index = [&Ulid::from_bytes([9u8; 16]).to_bytes()[..], b"bucket-a"].concat();
    let writes = vec![
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            b"bucket-a".to_vec().into(),
            settings.to_bytes().unwrap().into(),
        ),
        (GROUP_ENCRYPTED_KEYSPACE, index.into(), Vec::new().into()),
    ];
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
    let owner = UserId::local(Ulid::from_bytes([10u8; 16]), actor.realm_id);
    let cutoff = || {
        admin_request(
            &actor,
            &aruna_core::auth::user_cutoff_hash(&owner),
            owner,
            aruna_core::auth::user_cutoff_expiry(1_000),
            1_000,
        )
    };

    drive(RevokeTokenOperation::new(cutoff()), &context)
        .await
        .unwrap();
    assert_eq!(iter_values(&context, ABE_DUE_KEYSPACE, None).await.len(), 1);

    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: ABE_DUE_KEYSPACE,
            key: Ulid::from_bytes([8u8; 16]).to_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
    drive(RevokeTokenOperation::new(cutoff()), &context)
        .await
        .unwrap();
    assert!(
        iter_values(&context, ABE_DUE_KEYSPACE, None)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn rejects_malformed_hash() {
    let (_dir, context, actor) = setup_realm().await;
    let result = drive(
        RevokeTokenOperation::new(revocation(&actor, "not-a-hash", 2_000, 1_000)),
        &context,
    )
    .await;
    assert!(matches!(result, Err(RevokeTokenError::InvalidTokenHash)));
}

#[tokio::test]
async fn rejects_long_expiry() {
    let (_dir, context, actor) = setup_realm().await;
    let result = drive(
        RevokeTokenOperation::new(revocation(
            &actor,
            &bearer_token_hash("long-expiry"),
            1_000 + MAX_TOKEN_LIFETIME + aruna_core::auth::LASTING_GRANT_SECS + 301,
            1_000,
        )),
        &context,
    )
    .await;
    assert!(matches!(result, Err(RevokeTokenError::InvalidTokenExpiry)));
}

// The end of all logins of a blocked account reaches as far ahead as a revocation may. A node whose
// clock is behind takes it too, within the skew that the realm allows.
#[tokio::test]
async fn late_clock_accepts() {
    let (_dir, context, actor) = setup_realm().await;
    let claim = ClaimInitialInput {
        actor: actor.clone(),
    };
    let claim = ClaimInitialOperation::new(claim);
    drive(claim, &context).await.unwrap();
    let (realm_id, now) = (actor.realm_id, 1_000_000);
    let block = AccountStatusConfig {
        actor: actor.clone(),
        auth_context: AuthContext {
            user_id: actor.user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        target: UserId::local(Ulid::from_bytes([7u8; 16]), RealmId([32u8; 32])),
        active: false,
        now,
    };
    let block = AccountStatusOperation::new(block).cutoff_only();
    drive(block, &context).await.unwrap();
    let records = token_records(&context, &actor).await;
    let [record] = &records[..] else {
        panic!("one revocation is sent, got {records:?}");
    };
    let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
        panic!("a revocation is an admin operation");
    };
    let config = drive(GetConfigOperation::new(realm_id), &context);
    let config = config.await.unwrap();
    let skew = MAX_ID_SKEW / 1_000;
    for (behind, taken) in [(0, true), (5, true), (skew, true), (skew + 1, false)] {
        let now = now - behind;
        let shape = validate_shape(AdminOperationFamily::RealmConfig, event, now);
        assert_eq!(shape.is_ok(), taken, "{behind} seconds behind: {shape:?}");
        let stored = validate_revocation_snapshot(Some(&config), None, event, realm_id, now);
        assert_eq!(stored.is_ok(), taken, "{behind} seconds behind: {stored:?}");
    }
}
