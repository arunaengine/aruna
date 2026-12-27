//! Tests that a device evicted by one management node cannot rejoin with a secret another minted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_core::errors::StorageError;
use aruna_core::onboarding::{
    BootstrapOnboardingRequest, OnboardingMode, OnboardingPurpose, OnboardingSecret,
    OnboardingSecretRecord, node_proof_message,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{METADATA_REPLICATION_FACTOR, RealmId, RealmNodeKind};
use aruna_core::user::id::UserId;
use aruna_ops_identity::device_node::evict_owner::EvictOwnerOperation;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
use aruna_ops_identity::onboarding::read_secret::ReadSecretOperation;
use aruna_ops_identity::onboarding::reserve_secret::{ReserveSecretInput, ReserveSecretOperation};
use aruna_ops_identity::realm::ensure_config::{
    EnsureConfigError, EnsureConfigOperation, EnsureConfigParams,
};
use aruna_runner::driver::{DriverContext, drive};
use ed25519_dalek::{Signer, SigningKey};
use reqwest::StatusCode;
use shared::{
    TestResult, WAIT_CAP, create_bearer_token, create_onboarding_secret, spawn_keyed_joiner,
    spawn_low_seed, wait_until,
};
use ulid::Ulid;

/// Node key of the second management node; its node id sorts above the low seed's.
const MANAGER_KEY: [u8; 32] = [22; 32];
/// Node key of the device that is evicted.
const DEVICE_KEY: [u8; 32] = [23; 32];

#[tokio::test(flavor = "multi_thread")]
async fn evicted_device_refused() -> TestResult<()> {
    let seed = spawn_low_seed().await?;
    let realm_id = seed.realm_id;
    let secret = create_onboarding_secret(&seed, OnboardingMode::Server).await?;
    let manager = spawn_keyed_joiner(&seed, secret, MANAGER_KEY).await?;
    let manager_id = manager.config.node_id;
    assert!(
        manager_id > seed.net.node_id(),
        "the seed keeps the database requests"
    );
    let agreed = || async {
        let seed_config = drive(GetConfigOperation::new(realm_id), seed.context.as_ref()).await;
        let manager_config =
            drive(GetConfigOperation::new(realm_id), manager.context.as_ref()).await;
        matches!((seed_config, manager_config), (Ok(left), Ok(right)) if left.digest().ok() == right.digest().ok())
    };
    wait_until("realm configuration agreement", WAIT_CAP, agreed).await?;
    let admin_token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let response = reqwest::Client::new()
        .post(format!(
            "{}/api/v1/system/realm/nodes/{manager_id}/promote",
            seed.base_url
        ))
        .bearer_auth(&admin_token)
        .send()
        .await?;
    let status = response.status();
    assert!(
        matches!(status, StatusCode::OK | StatusCode::ACCEPTED),
        "{status}"
    );
    let promoted = || async {
        let config = drive(GetConfigOperation::new(realm_id), manager.context.as_ref()).await;
        config.is_ok_and(|config| {
            (config.nodes.iter()).any(|node| {
                node.node_id == manager_id.to_string() && node.kind == RealmNodeKind::Management
            })
        })
    };
    wait_until(
        "the second manager listing its promotion",
        WAIT_CAP,
        promoted,
    )
    .await?;

    // The seed minted the device secret, and the device is a member while the secret still
    // finalizes, as after a finalize step that failed once the realm configuration listed it.
    let owner = seed.user_id;
    let device = SigningKey::from_bytes(&DEVICE_KEY);
    let device_id = iroh::SecretKey::from_bytes(&DEVICE_KEY).public();
    let device_name = device_id.to_string();
    let onboarding = OnboardingSecret {
        seed_url: seed.base_url.clone(),
        enrollment_id: Ulid::generate(),
        secret: [24; 32],
        mode: OnboardingMode::User { owner },
        realm_id,
        purpose: OnboardingPurpose::NodeEnrollment,
    };
    let now = aruna_core::time::unix_timestamp_secs();
    let record = OnboardingSecretRecord {
        enrollment_id: onboarding.enrollment_id,
        secret_hash: onboarding.secret_hash(),
        mode: onboarding.mode,
        purpose: onboarding.purpose,
        expires_at: now + 600,
        claimed_node_id: None,
    };
    let create = || {
        let record = record.clone();
        CreateSecretOperation::new(CreateSecretInput { record })
    };
    drive(create(), seed.context.as_ref()).await?;
    let reserve = || {
        ReserveSecretOperation::new(ReserveSecretInput {
            enrollment_id: onboarding.enrollment_id,
            secret_hash: onboarding.secret_hash(),
            node_id: device_name.clone(),
            now,
            reservation_expires_at: now + 600,
            finalizing: true,
            realm_id,
        })
    };
    drive(reserve(), seed.context.as_ref()).await?;
    let ensure = EnsureConfigParams {
        actor: Actor {
            node_id: seed.net.node_id(),
            user_id: UserId::nil(realm_id),
            realm_id,
        },
        target_node_id: device_id,
        target_node_kind: RealmNodeKind::User { owner },
        metadata_replication_factor: METADATA_REPLICATION_FACTOR,
        realm_description: String::new(),
        create_if_missing: false,
        reject_kind_mismatch: true,
    };
    // The nodes still write the realm configuration after the promotion, so this may lose a conflict.
    loop {
        let ensure = EnsureConfigOperation::new(ensure.clone());
        match drive(ensure, seed.context.as_ref()).await {
            Err(EnsureConfigError::StorageError(StorageError::TransactionConflict)) => {}
            ensured => {
                ensured?;
                break;
            }
        }
    }
    let manager_lists = || lists(manager.context.as_ref(), realm_id, &device_name);
    wait_until(
        "the second manager listing the device",
        WAIT_CAP,
        manager_lists,
    )
    .await?;

    // The second management node serves the eviction, as it serves a deactivation.
    let actor = Actor {
        node_id: manager_id,
        user_id: seed.user_id,
        realm_id,
    };
    let evicted = drive(
        EvictOwnerOperation::new(actor, owner),
        manager.context.as_ref(),
    )
    .await?;
    assert_eq!(evicted, vec![device_id]);
    let seed_dropped = || async { !lists(seed.context.as_ref(), realm_id, &device_name).await };
    wait_until("the seed dropping the device", WAIT_CAP, seed_dropped).await?;

    // Replaying the secret at the node that minted it must not enroll the device again, also
    // before its cleanup retired the secret: the reservation judges the removal it holds.
    let encoded = onboarding.encode()?;
    let node_proof = device
        .sign(&node_proof_message(&encoded, &device_name, None))
        .to_string();
    let request = BootstrapOnboardingRequest {
        onboarding_secret: encoded,
        node_id: device_name.clone(),
        node_proof,
        transport_public_key: None,
        issuer_public_key: None,
        issuer_proof: None,
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    let bootstrap = format!("{}/api/v1/access/onboarding/bootstrap", seed.base_url);
    let replay = || {
        reqwest::Client::new()
            .post(bootstrap.as_str())
            .json(&request)
            .send()
    };
    assert_eq!(replay().await?.status(), StatusCode::UNAUTHORIZED);
    assert!(!lists(seed.context.as_ref(), realm_id, &device_name).await);
    let read = || ReadSecretOperation::new(onboarding.enrollment_id);
    let retired = || async { matches!(drive(read(), seed.context.as_ref()).await, Ok(None)) };
    wait_until("the seed retiring the secret", WAIT_CAP, retired).await?;

    // The same secret left in place, as on a node that learned of the removal by a sync path
    // without the cleanup, is refused as well: the reservation finds it claimed by the device.
    drive(create(), seed.context.as_ref()).await?;
    drive(reserve(), seed.context.as_ref()).await?;
    assert_eq!(replay().await?.status(), StatusCode::UNAUTHORIZED);
    assert!(!lists(seed.context.as_ref(), realm_id, &device_name).await);

    tokio::join!(manager.shutdown(), seed.shutdown());
    Ok(())
}

/// Whether the realm configuration stored in `context` lists the node `name`.
async fn lists(context: &DriverContext, realm_id: RealmId, name: &str) -> bool {
    let config = drive(GetConfigOperation::new(realm_id), context).await;
    config.is_ok_and(|config| config.nodes.iter().any(|node| node.node_id == name))
}
