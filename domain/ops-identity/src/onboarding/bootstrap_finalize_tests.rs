//! Tests join finalization: retries, sync tickets, topic errors, admin notices and refusals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BootstrapFinalizeError, BootstrapFinalizeInput, FinalizeBootstrapOperation,
    OnboardedNoticeOperation, SyncTopicsOperation, onboarding_node_kind, realm_actor,
};
use crate::document_repository::{GetConfigError, GetConfigOperation};
use crate::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
use crate::onboarding::reserve_secret::ReserveSecretError;
use crate::onboarding::secret_state::secret_state_key;
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use crate::realm::mutate_placement::{
    MutatePlacementConfig, MutatePlacementOperation, RealmPlacementMutation,
};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTH_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE, ONBOARDING_KEYSPACE};
use aruna_core::onboarding::{
    OnboardingMode, OnboardingPurpose, OnboardingSecretRecord, OnboardingSecretState,
    OnboardingStateRecord, OnboardingTicket,
};
use aruna_core::structs::execution::notification::{NotificationKind, NotificationOutboxRecord};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::{BindingScope, DocumentClass};
use aruna_core::structs::storage::node_info::KIND_LABEL_KEY;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use ed25519_dalek::SigningKey;
use irokle::Storage;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

const LOCAL_NODE_SECRET: [u8; 32] = [4u8; 32];
const SECRET_EXPIRES_AT: u64 = 1_000;

#[test]
fn kind_follows_mode() {
    // The admitter records the kind the secret was minted for; admitting a
    // management joiner as a server would 403 it on every config mutation.
    let owner = UserId::local(Ulid::generate(), RealmId::from_bytes([7u8; 32]));
    assert_eq!(
        onboarding_node_kind(OnboardingMode::Management),
        RealmNodeKind::Management
    );
    assert_eq!(
        onboarding_node_kind(OnboardingMode::Server),
        RealmNodeKind::Server
    );
    assert_eq!(
        onboarding_node_kind(OnboardingMode::User { owner }),
        RealmNodeKind::User { owner }
    );
}

struct FinalizeFixture {
    _tempdir: TempDir,
    storage_handle: storage::handle::StorageHandle,
    context: Arc<DriverContext>,
    realm_signing_key: SigningKey,
    realm_id: RealmId,
    local_node_id: NodeId,
    joiner_node_id: NodeId,
    enrollment_id: Ulid,
}

async fn setup_finalize_fixture() -> FinalizeFixture {
    let tempdir = tempdir().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = Arc::new(DriverContext {
        storage_handle: storage_handle.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let realm_signing_key = SigningKey::from_bytes(&[3u8; 32]);
    let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
    let local_node_id = iroh::SecretKey::from_bytes(&LOCAL_NODE_SECRET).public();
    let joiner_node_id = iroh::SecretKey::from_bytes(&[5u8; 32]).public();
    let user_id = UserId::local(Ulid::generate(), realm_id);

    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: Actor {
                node_id: local_node_id,
                user_id,
                realm_id,
            },
            realm_description: "Realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        context.as_ref(),
    )
    .await
    .unwrap();

    let enrollment_id = Ulid::generate();
    drive(
        CreateSecretOperation::new(CreateSecretInput {
            record: OnboardingSecretRecord {
                enrollment_id,
                secret_hash: "abc".to_string(),
                mode: OnboardingMode::Server,
                purpose: OnboardingPurpose::NodeEnrollment,
                expires_at: SECRET_EXPIRES_AT,
                claimed_node_id: None,
            },
        }),
        context.as_ref(),
    )
    .await
    .unwrap();

    FinalizeFixture {
        _tempdir: tempdir,
        storage_handle,
        context,
        realm_signing_key,
        realm_id,
        local_node_id,
        joiner_node_id,
        enrollment_id,
    }
}

fn finalize_input(fixture: &FinalizeFixture, node_id: NodeId, now: u64) -> BootstrapFinalizeInput {
    BootstrapFinalizeInput {
        enrollment_id: fixture.enrollment_id,
        secret_hash: "abc".to_string(),
        node_id,
        realm_id: fixture.realm_id,
        local_node_id: fixture.local_node_id,
        realm_signing_key: fixture.realm_signing_key.clone(),
        now,
        node_location: Some("eu-central".to_string()),
        node_weight: Some(250),
        node_labels: Default::default(),
    }
}

async fn read_secret_state(
    storage_handle: &storage::handle::StorageHandle,
    enrollment_id: Ulid,
) -> OnboardingSecretState {
    let state_value = match storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: ONBOARDING_KEYSPACE,
            key: secret_state_key(enrollment_id),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) => value,
        other => panic!("unexpected state read result: {other:?}"),
    };
    let state_record: OnboardingStateRecord = postcard::from_bytes(&state_value).unwrap();
    state_record.state
}

async fn assert_realm_node(context: &DriverContext, realm_id: RealmId, node_id: NodeId) {
    let document = drive(GetConfigOperation::new(realm_id), context)
        .await
        .unwrap();
    assert!(
        document
            .nodes
            .iter()
            .any(|node| node.node_id == node_id.to_string())
    );
}

async fn assert_placement_entry(
    context: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    location: &str,
    weight: u32,
) {
    let document = drive(GetConfigOperation::new(realm_id), context)
        .await
        .unwrap();
    let entry = document
        .placement_entry(node_id)
        .expect("joiner placement entry set during finalize");
    assert_eq!(entry.location, location);
    assert_eq!(entry.weight, weight);
}

async fn assert_realm_excludes(context: &DriverContext, realm_id: RealmId, node_id: NodeId) {
    let document = drive(GetConfigOperation::new(realm_id), context)
        .await
        .unwrap();
    assert!(!document.has_node(node_id));
    assert!(document.placement_entry(node_id).is_none());
}

async fn context_with_net(fixture: &FinalizeFixture) -> (Arc<DriverContext>, NetHandle) {
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(iroh::SecretKey::from_bytes(&LOCAL_NODE_SECRET)),
            realm_id: fixture.realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        fixture.storage_handle.clone(),
    )
    .await
    .unwrap();

    (
        Arc::new(DriverContext {
            storage_handle: fixture.storage_handle.clone(),
            net_handle: Some(net_handle.clone()),
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        net_handle,
    )
}

async fn write_realm_admins(fixture: &FinalizeFixture, admins: &[UserId]) {
    let mut doc = RealmAuthorizationDocument::default_realm_doc(fixture.realm_id);
    for role in doc.roles.values_mut() {
        if role.name == "realm_admin" {
            role.assigned_users = admins.iter().copied().collect();
        }
    }
    let actor = Actor {
        node_id: fixture.local_node_id,
        user_id: UserId::nil(fixture.realm_id),
        realm_id: fixture.realm_id,
    };
    let value = doc.to_bytes(&actor).unwrap();
    fixture
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: AUTH_KEYSPACE,
            key: (*fixture.realm_id.as_bytes()).into(),
            value: value.into(),
            txn_id: None,
        })
        .await;
}

async fn clear_placement_strategies(fixture: &FinalizeFixture) {
    let mut config = drive(
        GetConfigOperation::new(fixture.realm_id),
        fixture.context.as_ref(),
    )
    .await
    .unwrap();
    config.strategies.clear();
    let actor = Actor {
        node_id: fixture.local_node_id,
        user_id: UserId::nil(fixture.realm_id),
        realm_id: fixture.realm_id,
    };
    let target = DocumentTarget::RealmConfig {
        realm_id: fixture.realm_id,
    };
    let event = fixture
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn read_outbox_rows(
    storage_handle: &storage::handle::StorageHandle,
) -> Vec<NotificationOutboxRecord> {
    match storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: NOTIFICATION_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 1024,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values
            .into_iter()
            .map(|(_, value)| postcard::from_bytes(&value).unwrap())
            .collect(),
        other => panic!("unexpected storage event: {other:?}"),
    }
}

#[tokio::test]
async fn failure_marks_finalizing() {
    let fixture = setup_finalize_fixture().await;

    let result = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(result, Err(BootstrapFinalizeError::NetHandleUnavailable));
    assert_realm_node(
        fixture.context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
    )
    .await;
    // The joiner's location/weight from finalize_input landed in the
    // placement map next to its RealmConfigNodeEnsured membership.
    assert_placement_entry(
        fixture.context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
        "eu-central",
        250,
    )
    .await;

    assert_eq!(
        read_secret_state(&fixture.storage_handle, fixture.enrollment_id).await,
        OnboardingSecretState::Finalizing {
            node_id: fixture.joiner_node_id.to_string(),
        }
    );
}

#[tokio::test]
async fn finalizing_retry_completes() {
    let fixture = setup_finalize_fixture().await;

    let first = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(first, Err(BootstrapFinalizeError::NetHandleUnavailable));

    // What an administrator changed meanwhile stays, and the weight follows the retry.
    let mut retry_input = finalize_input(&fixture, fixture.joiner_node_id, SECRET_EXPIRES_AT + 1);
    retry_input.node_weight = Some(300);
    let edit = MutatePlacementOperation::new(MutatePlacementConfig {
        actor: realm_actor(&retry_input),
        mutation: RealmPlacementMutation::SetNodeAttributes {
            node_id: fixture.joiner_node_id,
            location: Some("west".to_string()),
            labels: None,
        },
    });
    drive(edit, fixture.context.as_ref()).await.unwrap();

    let (retry_context, net_handle) = context_with_net(&fixture).await;
    let retry = drive(FinalizeBootstrapOperation::new(retry_input), &retry_context)
        .await
        .unwrap();
    assert_placement_entry(
        retry_context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
        "west",
        300,
    )
    .await;
    assert_eq!(retry.mode, OnboardingMode::Server);
    assert!(!retry.onboarding_sync_ticket.is_empty());
    assert_eq!(
        read_secret_state(&fixture.storage_handle, fixture.enrollment_id).await,
        OnboardingSecretState::Consumed {
            node_id: fixture.joiner_node_id.to_string(),
        }
    );
    net_handle.shutdown().await;
}

#[tokio::test]
async fn ticket_admits_issuer() {
    let fixture = setup_finalize_fixture().await;
    let (context, net_handle) = context_with_net(&fixture).await;

    let result = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &context,
    )
    .await
    .unwrap();
    let target = DocumentTarget::NodeInfo {
        realm_id: fixture.realm_id,
        node_id: fixture.local_node_id,
    };
    let ticket = OnboardingTicket::decode(&result.onboarding_sync_ticket).unwrap();

    ticket.verify(fixture.joiner_node_id, &target, 10).unwrap();
    let state = net_handle
        .document_sync_node()
        .storage()
        .topic_state(&target.sync_topic_id(
            fixture.realm_id,
            &aruna_core::structs::placement::record::PlacementRef::NIL,
        ))
        .unwrap()
        .expect("issuer node-info topic admitted during finalize");
    assert!(state.members.contains(&irokle::PeerId::from_bytes(
        *fixture.joiner_node_id.as_bytes()
    )));

    net_handle.shutdown().await;
}

#[tokio::test]
async fn device_skips_topics() {
    // A User-kind joiner is not sync eligible, so finalize must neither
    // create a shared realm topic for it nor admit it to one.
    let fixture = setup_finalize_fixture().await;
    let (context, net_handle) = context_with_net(&fixture).await;
    let owner = UserId::local(Ulid::generate(), fixture.realm_id);
    let device_enrollment = Ulid::generate();
    drive(
        CreateSecretOperation::new(CreateSecretInput {
            record: OnboardingSecretRecord {
                enrollment_id: device_enrollment,
                secret_hash: "device".to_string(),
                mode: OnboardingMode::User { owner },
                purpose: OnboardingPurpose::NodeEnrollment,
                expires_at: SECRET_EXPIRES_AT,
                claimed_node_id: None,
            },
        }),
        context.as_ref(),
    )
    .await
    .unwrap();

    let mut device_input = finalize_input(&fixture, fixture.joiner_node_id, 10);
    device_input.enrollment_id = device_enrollment;
    device_input.secret_hash = "device".to_string();
    let device = drive(
        FinalizeBootstrapOperation::new(device_input),
        &context.clone(),
    )
    .await
    .unwrap();
    assert_eq!(device.mode, OnboardingMode::User { owner });

    let shared_topic = DocumentTarget::NodeInfo {
        realm_id: fixture.realm_id,
        node_id: fixture.local_node_id,
    }
    .sync_topic_id(
        fixture.realm_id,
        &aruna_core::structs::placement::record::PlacementRef::NIL,
    );
    let storage = net_handle.document_sync_node().storage().clone();
    assert!(storage.topic_state(&shared_topic).unwrap().is_none());

    let server_node_id = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let server = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, server_node_id, 10)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(server.mode, OnboardingMode::Server);
    let state = storage
        .topic_state(&shared_topic)
        .unwrap()
        .expect("a server joiner still gets the shared topics");
    assert!(
        state
            .members
            .contains(&irokle::PeerId::from_bytes(*server_node_id.as_bytes()))
    );
    assert!(!state.members.contains(&irokle::PeerId::from_bytes(
        *fixture.joiner_node_id.as_bytes()
    )));

    net_handle.shutdown().await;
}

#[tokio::test]
async fn topic_errors_propagate() {
    let fixture = setup_finalize_fixture().await;
    clear_placement_strategies(&fixture).await;
    let user_id = UserId::local(Ulid::from_bytes([44u8; 16]), fixture.realm_id);
    let ticket = OnboardingTicket::issue(
        &fixture.realm_signing_key,
        &fixture.realm_id,
        fixture.joiner_node_id,
        100,
        vec![DocumentTarget::User { user_id }],
    )
    .unwrap();

    assert!(matches!(
        drive(SyncTopicsOperation::new(fixture.realm_id, fixture.joiner_node_id, &ticket), &fixture.context)
        .await,
        Err(BootstrapFinalizeError::UserPlacementUnavailable(id)) if id == user_id
    ));

    let missing_realm_id = RealmId::from_bytes([9u8; 32]);
    let missing_ticket = OnboardingTicket::issue(
        &fixture.realm_signing_key,
        &missing_realm_id,
        fixture.joiner_node_id,
        100,
        Vec::new(),
    )
    .unwrap();
    assert!(matches!(
        drive(
            SyncTopicsOperation::new(missing_realm_id, fixture.joiner_node_id, &missing_ticket),
            &fixture.context
        )
        .await,
        Err(BootstrapFinalizeError::GetRealmConfig(
            GetConfigError::DocumentNotFound
        ))
    ));
}

#[tokio::test]
async fn nonholder_shard_excluded() {
    let fixture = setup_finalize_fixture().await;
    let mut config = drive(
        GetConfigOperation::new(fixture.realm_id),
        fixture.context.as_ref(),
    )
    .await
    .unwrap();
    config.ensure_node(fixture.joiner_node_id, RealmNodeKind::Server);
    let user_strategy_id = config
        .strategy_bindings
        .iter()
        .find(|binding| binding.scope == BindingScope::Class(DocumentClass::User))
        .unwrap()
        .strategy_id;
    config
        .strategies
        .iter_mut()
        .find(|strategy| strategy.strategy_id == user_strategy_id)
        .unwrap()
        .replica_count = Some(1);
    // Stand in for the expansion transition: a node registered after the
    // realm activated its map holds nothing until one names it.
    config.candidate_maps.clear();
    config.placement_activations.clear();
    config.snapshot_candidate_map();

    let actor = Actor {
        node_id: fixture.local_node_id,
        user_id: UserId::nil(fixture.realm_id),
        realm_id: fixture.realm_id,
    };
    let config_target = DocumentTarget::RealmConfig {
        realm_id: fixture.realm_id,
    };
    let event = fixture
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: config_target.storage_keyspace(),
            key: config_target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let mut held = None;
    let mut nonholder = None;
    for seed in 0u16..=u16::MAX {
        let mut bytes = [0u8; 16];
        bytes[..2].copy_from_slice(&seed.to_be_bytes());
        let target = DocumentTarget::User {
            user_id: UserId::local(Ulid::from_bytes(bytes), fixture.realm_id),
        };
        let placement =
            aruna_core::placement::target_placement_ref(&config, &target, Default::default());
        if aruna_core::placement::holds_placement(&config, &placement, fixture.joiner_node_id) {
            held.get_or_insert(target);
        } else {
            nonholder.get_or_insert(target);
        }
        if held.is_some() && nonholder.is_some() {
            break;
        }
    }
    let held = held.expect("joiner holds a capped user shard");
    let nonholder = nonholder.expect("joiner does not hold every capped user shard");
    let held_placement =
        aruna_core::placement::target_placement_ref(&config, &held, Default::default());
    let ticket = OnboardingTicket::issue(
        &fixture.realm_signing_key,
        &fixture.realm_id,
        fixture.joiner_node_id,
        100,
        vec![nonholder, held.clone()],
    )
    .unwrap();

    let topics = drive(
        SyncTopicsOperation::new(fixture.realm_id, fixture.joiner_node_id, &ticket),
        &fixture.context,
    )
    .await
    .unwrap();

    assert_eq!(
        topics.shard,
        vec![held.sync_topic_id(fixture.realm_id, &held_placement)]
    );
}

#[tokio::test]
async fn other_node_rejected() {
    let fixture = setup_finalize_fixture().await;

    let first = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(first, Err(BootstrapFinalizeError::NetHandleUnavailable));

    let other_node_id = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let rejected = drive(
        FinalizeBootstrapOperation::new(finalize_input(
            &fixture,
            other_node_id,
            SECRET_EXPIRES_AT + 1,
        )),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(
        rejected,
        Err(BootstrapFinalizeError::Reserve(
            ReserveSecretError::AlreadyClaimed
        ))
    );
}

#[tokio::test]
async fn onboarding_emits_admins() {
    let fixture = setup_finalize_fixture().await;
    let admin_one = UserId::new(Ulid::from_bytes([40u8; 16]), fixture.realm_id);
    let admin_two = UserId::new(Ulid::from_bytes([41u8; 16]), fixture.realm_id);
    write_realm_admins(&fixture, &[admin_one, admin_two]).await;

    let first = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(first, Err(BootstrapFinalizeError::NetHandleUnavailable));

    let (retry_context, net_handle) = context_with_net(&fixture).await;
    let retry = drive(
        FinalizeBootstrapOperation::new(finalize_input(
            &fixture,
            fixture.joiner_node_id,
            SECRET_EXPIRES_AT + 1,
        )),
        &retry_context,
    )
    .await
    .unwrap();
    assert_eq!(retry.mode, OnboardingMode::Server);

    let rows = read_outbox_rows(&fixture.storage_handle).await;
    assert_eq!(rows.len(), 2);
    let mut recipients: Vec<UserId> = rows.iter().map(|row| row.record.recipient).collect();
    recipients.sort();
    let mut expected = vec![admin_one, admin_two];
    expected.sort();
    assert_eq!(recipients, expected);
    for row in &rows {
        assert_eq!(
            row.record.kind,
            NotificationKind::NodeOnboarded {
                realm_id: fixture.realm_id,
                node_id: fixture.joiner_node_id,
            }
        );
    }
    net_handle.shutdown().await;
}

#[tokio::test]
async fn consumed_retry_once() {
    let fixture = setup_finalize_fixture().await;
    let admin_one = UserId::new(Ulid::from_bytes([42u8; 16]), fixture.realm_id);
    let admin_two = UserId::new(Ulid::from_bytes([43u8; 16]), fixture.realm_id);
    write_realm_admins(&fixture, &[admin_one, admin_two]).await;

    let (context, net_handle) = context_with_net(&fixture).await;
    drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &context.clone(),
    )
    .await
    .unwrap();
    drive(
        FinalizeBootstrapOperation::new(finalize_input(
            &fixture,
            fixture.joiner_node_id,
            SECRET_EXPIRES_AT + 1,
        )),
        &context,
    )
    .await
    .unwrap();

    let rows = read_outbox_rows(&fixture.storage_handle).await;
    assert_eq!(rows.len(), 2);
    let mut recipients: Vec<UserId> = rows.iter().map(|row| row.record.recipient).collect();
    recipients.sort();
    let mut expected = vec![admin_one, admin_two];
    expected.sort();
    assert_eq!(recipients, expected);

    net_handle.shutdown().await;
}

#[tokio::test]
async fn emit_warns_absent() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage_handle.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();

    drive(OnboardedNoticeOperation::new(realm_id, node_id), &context)
        .await
        .unwrap();

    assert!(read_outbox_rows(&storage_handle).await.is_empty());
}

#[tokio::test]
async fn onboarding_without_admin() {
    let fixture = setup_finalize_fixture().await;

    let first = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(first, Err(BootstrapFinalizeError::NetHandleUnavailable));

    let (retry_context, net_handle) = context_with_net(&fixture).await;
    let retry = drive(
        FinalizeBootstrapOperation::new(finalize_input(
            &fixture,
            fixture.joiner_node_id,
            SECRET_EXPIRES_AT + 1,
        )),
        &retry_context,
    )
    .await
    .unwrap();
    assert_eq!(retry.mode, OnboardingMode::Server);

    assert!(read_outbox_rows(&fixture.storage_handle).await.is_empty());
    net_handle.shutdown().await;
}

#[tokio::test]
async fn failed_finalize_silent() {
    let fixture = setup_finalize_fixture().await;

    let result = drive(
        FinalizeBootstrapOperation::new(finalize_input(&fixture, fixture.joiner_node_id, 10)),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(result, Err(BootstrapFinalizeError::NetHandleUnavailable));

    assert!(read_outbox_rows(&fixture.storage_handle).await.is_empty());
}

#[tokio::test]
async fn finalize_rejects_label() {
    let fixture = setup_finalize_fixture().await;
    let mut input = finalize_input(&fixture, fixture.joiner_node_id, 10);
    input
        .node_labels
        .insert(KIND_LABEL_KEY.to_string(), "Server".to_string());

    let result = drive(
        FinalizeBootstrapOperation::new(input),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(
        result,
        Err(BootstrapFinalizeError::ReservedNodeLabel(
            KIND_LABEL_KEY.to_string()
        ))
    );
    assert_eq!(
        read_secret_state(&fixture.storage_handle, fixture.enrollment_id).await,
        OnboardingSecretState::Available
    );
    assert_realm_excludes(
        fixture.context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
    )
    .await;
}

#[tokio::test]
async fn finalize_rejects_location() {
    let fixture = setup_finalize_fixture().await;
    let mut input = finalize_input(&fixture, fixture.joiner_node_id, 10);
    input.node_location = Some("x".repeat(65));

    let result = drive(
        FinalizeBootstrapOperation::new(input),
        &fixture.context.clone(),
    )
    .await;
    assert_eq!(result, Err(BootstrapFinalizeError::LongNodeLocation));
    assert_eq!(
        read_secret_state(&fixture.storage_handle, fixture.enrollment_id).await,
        OnboardingSecretState::Available
    );
    assert_realm_excludes(
        fixture.context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
    )
    .await;
}

// A label that no placement could hold is refused before the secret is bound to the node.
#[tokio::test]
async fn oversized_label_refused() {
    let fixture = setup_finalize_fixture().await;
    let mut input = finalize_input(&fixture, fixture.joiner_node_id, 10);
    input.node_labels.insert("zone".into(), "x".repeat(257));
    let finalize = FinalizeBootstrapOperation::new(input);
    let refused = drive(finalize, &fixture.context).await;
    assert!(
        matches!(refused, Err(BootstrapFinalizeError::InvalidNodeLabels(_))),
        "{refused:?}"
    );
    assert_eq!(
        read_secret_state(&fixture.storage_handle, fixture.enrollment_id).await,
        OnboardingSecretState::Available
    );
    assert_realm_excludes(
        fixture.context.as_ref(),
        fixture.realm_id,
        fixture.joiner_node_id,
    )
    .await;
}
