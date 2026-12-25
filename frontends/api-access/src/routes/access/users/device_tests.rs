//! Tests the device routes, the callers they refuse, and the removal of devices with their owner.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    DeviceEvictionScope, UserDeviceResponse, evict_device, evict_node, list_user_devices,
    revoke_user_device,
};
use crate::auth::UnrestrictedAuth;
use crate::auth::extract;
use crate::error::{JsonBody, ServerError};
use crate::routes::access::admin_tokens::revoke_user_tokens;
use crate::routes::access::users::status::{AccountStatusRequest, put_status};
use crate::routes::onboarding::enrollment_status;
use crate::server::state::ServerState;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keys::generate_signing_key;
use aruna_core::keyspaces::{DISTRIBUTION_PUBLISHER_KEYSPACE, USER_KEYSPACE};
use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretRecord};
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::group_delete::MembershipFence;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::distribution::publisher_key;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::onboarding::consume_secret::{ConsumeSecretInput, ConsumeSecretOperation};
use aruna_ops_identity::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
use aruna_ops_identity::onboarding::read_secret::ReadSecretOperation;
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_ops_identity::realm::ensure_config::{EnsureConfigOperation, EnsureConfigParams};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

struct Fixture {
    state: Arc<ServerState>,
    owner: UserId,
    other: UserId,
    admin: UserId,
    _dir: TempDir,
}

fn node(seed: u8) -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

/// One device and one outstanding enrollment per owner, plus a management
/// node, so every filter the routes apply has something to reject. The realm
/// and its members are produced by the operations enrollment uses.
async fn setup_devices() -> Fixture {
    let dir = tempdir().unwrap();
    let storage_handle = MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let realm_signing_key = generate_signing_key();
    let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
    let owner = UserId::local(Ulid::generate(), realm_id);
    let other = UserId::local(Ulid::generate(), realm_id);
    let admin = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id: node(1),
        user_id: UserId::nil(realm_id),
        realm_id,
    };

    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: actor.clone(),
            realm_description: "devices".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        driver_ctx.as_ref(),
    )
    .await
    .unwrap();
    for (device, device_owner) in [(node(2), owner), (node(3), other)] {
        drive(
            EnsureConfigOperation::new(EnsureConfigParams {
                actor: actor.clone(),
                target_node_id: device,
                target_node_kind: RealmNodeKind::User {
                    owner: device_owner,
                },
                metadata_replication_factor: 3,
                realm_description: String::new(),
                create_if_missing: false,
                reject_kind_mismatch: true,
            }),
            driver_ctx.as_ref(),
        )
        .await
        .unwrap();
    }

    for secret_owner in [owner, other] {
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    enrollment_id: Ulid::generate(),
                    secret_hash: Ulid::generate().to_string(),
                    mode: OnboardingMode::User {
                        owner: secret_owner,
                    },
                    purpose: OnboardingPurpose::NodeEnrollment,
                    expires_at: u64::MAX,
                    claimed_node_id: None,
                },
            }),
            driver_ctx.as_ref(),
        )
        .await
        .unwrap();
    }

    drive(
        ClaimInitialOperation::new(ClaimInitialInput {
            actor: Actor {
                node_id: node(1),
                user_id: admin,
                realm_id,
            },
        }),
        driver_ctx.as_ref(),
    )
    .await
    .unwrap();

    let state = Arc::new(
        ServerState::new(
            driver_ctx,
            realm_id,
            node(1),
            NodeCapabilities::management_node(realm_signing_key).unwrap(),
            false,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await,
    );
    Fixture {
        state,
        owner,
        other,
        admin,
        _dir: dir,
    }
}

fn auth(user_id: UserId) -> AuthContext {
    AuthContext::new(user_id, user_id.realm_id)
}

async fn devices(state: &Arc<ServerState>, owner: UserId) -> Vec<UserDeviceResponse> {
    let (_, Json(listed)) = list_user_devices(State(state.clone()), UnrestrictedAuth(auth(owner)))
        .await
        .unwrap();
    listed.devices
}

/// Writes one row as the operations would have left it.
async fn store(state: &ServerState, (key_space, key, value): (&'static str, Key, Value)) {
    let write = StorageEffect::Write {
        key_space,
        key,
        value,
        txn_id: None,
    };
    let stored = state
        .get_ctx()
        .storage_handle
        .send_effect(Effect::Storage(write))
        .await;
    assert!(matches!(
        stored,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

/// The account record a status change needs, as a registration leaves it.
async fn store_account(fixture: &Fixture, user_id: UserId) {
    let actor = Actor {
        node_id: node(1),
        user_id,
        realm_id: user_id.realm_id,
    };
    let user = User {
        user_id,
        name: "Owner".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let row = (
        USER_KEYSPACE,
        user_id.to_bytes().into(),
        user.to_bytes(&actor).unwrap().into(),
    );
    store(&fixture.state, row).await;
}

/// A group deletion in flight freezes the realm membership while `pending` holds.
async fn store_fence(fixture: &Fixture, pending: bool) {
    let mut fence = MembershipFence::default();
    if pending {
        fence.pending.insert(Ulid::generate());
    }
    let realm_id = fixture.state.get_realm_id();
    store(&fixture.state, fence.entry(realm_id).unwrap()).await;
}

/// An unused device secret of `owner`, as a mint leaves it.
async fn mint_secret(state: &Arc<ServerState>, owner: UserId) -> Ulid {
    let enrollment_id = Ulid::generate();
    let record = OnboardingSecretRecord {
        enrollment_id,
        secret_hash: "hash".to_string(),
        mode: OnboardingMode::User { owner },
        purpose: OnboardingPurpose::NodeEnrollment,
        expires_at: u64::MAX,
        claimed_node_id: None,
    };
    let create = CreateSecretOperation::new(CreateSecretInput { record });
    drive(create, &state.get_ctx()).await.unwrap();
    enrollment_id
}

/// A secret of the owner that `device` redeemed, as its enrollment leaves it.
async fn redeemed_secret(fixture: &Fixture, device: aruna_core::id::NodeId) -> Ulid {
    let enrollment_id = mint_secret(&fixture.state, fixture.owner).await;
    let context = fixture.state.get_ctx();
    let consume = ConsumeSecretOperation::new(ConsumeSecretInput {
        enrollment_id,
        secret_hash: "hash".to_string(),
        node_id: device.to_string(),
        now: 0,
    });
    drive(consume, &context).await.unwrap();
    enrollment_id
}

async fn secret_stored(state: &Arc<ServerState>, enrollment_id: Ulid) -> bool {
    let read = ReadSecretOperation::new(enrollment_id);
    drive(read, &state.get_ctx()).await.unwrap().is_some()
}

async fn enrolled(state: &Arc<ServerState>, owner: UserId) -> bool {
    let listed = devices(state, owner).await;
    listed.iter().any(|device| device.status == "enrolled")
}

async fn pending(state: &Arc<ServerState>, owner: UserId) -> bool {
    let listed = devices(state, owner).await;
    listed.iter().any(|device| device.status == "pending")
}

#[tokio::test]
async fn lists_owned_devices() {
    let fixture = setup_devices().await;
    let listed = devices(&fixture.state, fixture.owner).await;

    assert_eq!(listed.len(), 2);
    let enrolled = listed
        .iter()
        .find(|device| device.status == "enrolled")
        .expect("the enrolled device");
    assert_eq!(
        enrolled.node_id.as_deref(),
        Some(node(2).to_string()).as_deref()
    );
    assert!(enrolled.enrollment_id.is_none());
    let pending = listed
        .iter()
        .find(|device| device.status == "pending")
        .expect("the outstanding enrollment");
    assert_eq!(pending.enrollment_id.as_deref(), Some(pending.id.as_str()));
    assert!(pending.expires_at.is_some());

    let foreign = devices(&fixture.state, fixture.other).await;
    assert!(
        foreign
            .iter()
            .all(|device| device.id != node(2).to_string())
    );
}

#[tokio::test]
async fn revokes_pending_device() {
    let fixture = setup_devices().await;
    let pending = devices(&fixture.state, fixture.owner)
        .await
        .into_iter()
        .find(|device| device.status == "pending")
        .expect("the outstanding enrollment");

    let status = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(pending.id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    let listed = devices(&fixture.state, fixture.owner).await;
    assert!(listed.iter().all(|device| device.status == "enrolled"));

    let repeated = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(pending.id),
    )
    .await;
    assert!(matches!(repeated, Err(ServerError::NotFound)));

    // Another owner's outstanding enrollment stays untouched.
    assert!(
        devices(&fixture.state, fixture.other)
            .await
            .iter()
            .any(|device| device.status == "pending")
    );
}

#[tokio::test]
async fn rejects_stranger_device() {
    let fixture = setup_devices().await;

    let foreign = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(node(3).to_string()),
    )
    .await;
    assert!(matches!(foreign, Err(ServerError::NotFound)));

    // `list_user_devices` takes `UnrestrictedAuth`, so the refusal is the extractor's.
    let anonymous = extract::<UnrestrictedAuth>(&fixture.state, None).await;
    assert_eq!(anonymous.err(), Some(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn evicts_enrolled_device() {
    // Eviction drops the membership itself, so the device stops being a
    // realm peer instead of merely losing an unredeemed secret.
    let fixture = setup_devices().await;

    let status = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(node(2).to_string()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);

    let listed = devices(&fixture.state, fixture.owner).await;
    assert!(listed.iter().all(|device| device.id != node(2).to_string()));

    let repeated = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(node(2).to_string()),
    )
    .await;
    assert!(matches!(repeated, Err(ServerError::NotFound)));

    // Another owner's device keeps its membership.
    assert!(
        devices(&fixture.state, fixture.other)
            .await
            .iter()
            .any(|device| device.id == node(3).to_string())
    );
}

#[tokio::test]
async fn admin_evicts_device() {
    // A realm admin reaches a device it does not own, and the owner path is
    // left as it was for every other device.
    let fixture = setup_devices().await;

    let status = evict_device(
        State(fixture.state.clone()),
        Extension(Some(auth(fixture.admin))),
        Path(node(2).to_string()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(
        devices(&fixture.state, fixture.owner)
            .await
            .iter()
            .all(|device| device.id != node(2).to_string())
    );

    let status = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.other)),
        Path(node(3).to_string()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn eviction_retires_secret() {
    // The secret the device redeemed stays while its removal is refused and goes with it.
    let fixture = setup_devices().await;
    let enrollment_id = redeemed_secret(&fixture, node(2)).await;
    let evict = || {
        evict_device(
            State(fixture.state.clone()),
            Extension(Some(auth(fixture.admin))),
            Path(node(2).to_string()),
        )
    };
    store_fence(&fixture, true).await;
    assert!(matches!(evict().await, Err(ServerError::Conflict(_))));
    assert!(secret_stored(&fixture.state, enrollment_id).await);

    store_fence(&fixture, false).await;
    assert_eq!(evict().await.unwrap(), StatusCode::NO_CONTENT);
    assert!(!secret_stored(&fixture.state, enrollment_id).await);
}

#[tokio::test]
async fn evicts_every_claim() {
    // A device that redeemed two secrets loses both with its removal, on either route.
    let fixture = setup_devices().await;
    let owned = [
        redeemed_secret(&fixture, node(2)).await,
        redeemed_secret(&fixture, node(2)).await,
    ];
    let status = revoke_user_device(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.owner)),
        Path(node(2).to_string()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    let evicted = [
        redeemed_secret(&fixture, node(3)).await,
        redeemed_secret(&fixture, node(3)).await,
    ];
    let status = evict_device(
        State(fixture.state.clone()),
        Extension(Some(auth(fixture.admin))),
        Path(node(3).to_string()),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    for enrollment_id in owned.into_iter().chain(evicted) {
        assert!(!secret_stored(&fixture.state, enrollment_id).await);
    }
}

// The right went away after the check of the route. The removal asks again, so the device stays.
#[tokio::test]
async fn lost_right_refused() {
    let fixture = setup_devices().await;
    let scope = DeviceEvictionScope::RealmAdmin;
    for (user, is_refused) in [(fixture.other, true), (fixture.admin, false)] {
        let answer = evict_node(&fixture.state, &auth(user), node(2), scope).await;
        assert_eq!(
            matches!(answer, Err(ServerError::Forbidden)),
            is_refused,
            "{answer:?}"
        );
        assert_eq!(enrolled(&fixture.state, fixture.owner).await, is_refused);
    }
}

#[tokio::test]
async fn refuses_non_admin() {
    // Owning a device is not administering the realm: the admin route
    // refuses a plain member and an anonymous caller, and the device stays.
    let fixture = setup_devices().await;

    assert!(matches!(
        evict_device(
            State(fixture.state.clone()),
            Extension(Some(auth(fixture.owner))),
            Path(node(2).to_string()),
        )
        .await,
        Err(ServerError::Forbidden)
    ));
    assert!(matches!(
        evict_device(
            State(fixture.state.clone()),
            Extension(None),
            Path(node(2).to_string()),
        )
        .await,
        Err(ServerError::Unauthorized)
    ));
    assert!(
        devices(&fixture.state, fixture.owner)
            .await
            .iter()
            .any(|device| device.id == node(2).to_string())
    );
}

#[tokio::test]
async fn admin_spares_management() {
    // The route reaches enrolled devices only, so the realm's own management
    // node is not removable through it.
    let fixture = setup_devices().await;

    assert!(matches!(
        evict_device(
            State(fixture.state.clone()),
            Extension(Some(auth(fixture.admin))),
            Path(node(1).to_string()),
        )
        .await,
        Err(ServerError::NotFound)
    ));
}

// An unclaimed enrollment past its expiry second is dead, while within that second the secret
// can still be redeemed, so it is still pending.
#[test]
fn reports_expired_enrollment() {
    assert_eq!(enrollment_status(false, 100, 99), "pending");
    assert_eq!(enrollment_status(false, 100, 100), "pending");
    assert_eq!(enrollment_status(false, 100, 101), "expired");
    assert_eq!(enrollment_status(true, 100, 101), "claimed");
}

#[test]
fn capacity_answers_503() {
    // A full revocation set is retryable on the status route as on the token route.
    use aruna_ops_identity::auth::revoke_token::RevokeTokenError;
    use aruna_ops_identity::users::account_status::AccountStatusError;
    use aruna_ops_identity::users::revoke_all::RevokeAllError;
    use aruna_ops_work::eviction::EvictionError;
    use axum::response::IntoResponse;
    let full = RevokeTokenError::CapacityReached.to_string();
    let status = EvictionError::Status(AccountStatusError::Cutoff(full.clone()));
    let tokens = EvictionError::Revoke(RevokeAllError::Cutoff(full));
    for error in [status, tokens] {
        let response = ServerError::from(error).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}

#[test]
fn conflict_answers_409() {
    // A removal or a secret retirement that lost every rerun to concurrent writes is retryable,
    // as a lost realm config write is on the other routes.
    use aruna_core::errors::StorageError;
    use aruna_ops_identity::device_node::evict_owner::EvictOwnerError;
    use aruna_ops_identity::device_node::remove_node::RemoveNodeError;
    use aruna_ops_identity::onboarding::delete_secret::DeleteSecretError;
    use aruna_ops_work::eviction::EvictionError;
    use axum::response::IntoResponse;
    let lost = RemoveNodeError::StorageError(StorageError::TransactionConflict);
    let retired = DeleteSecretError::StorageError(StorageError::TransactionConflict);
    for evicted in [
        EvictOwnerError::Remove(lost),
        EvictOwnerError::Retire(retired),
    ] {
        let response = ServerError::from(EvictionError::Evict(evicted)).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
}

#[tokio::test]
async fn deactivation_removes_devices() {
    // Deactivation removes the owner's device and unused secret and keeps another owner's;
    // reactivation brings none back. A pending group deletion answers 409 with both kept, and a
    // repeat completes the change.
    let fixture = setup_devices().await;
    store_account(&fixture, fixture.owner).await;
    let status = |active: bool| {
        put_status(
            State(fixture.state.clone()),
            UnrestrictedAuth(auth(fixture.admin)),
            Path(fixture.owner.to_string()),
            JsonBody(AccountStatusRequest { active }),
        )
    };
    store_fence(&fixture, true).await;
    assert!(matches!(status(false).await, Err(ServerError::Conflict(_))));
    assert!(enrolled(&fixture.state, fixture.owner).await);
    assert!(pending(&fixture.state, fixture.owner).await);

    store_fence(&fixture, false).await;
    assert_eq!(status(false).await.unwrap(), StatusCode::NO_CONTENT);
    assert!(devices(&fixture.state, fixture.owner).await.is_empty());
    assert!(enrolled(&fixture.state, fixture.other).await);
    assert!(pending(&fixture.state, fixture.other).await);
    assert_eq!(status(true).await.unwrap(), StatusCode::NO_CONTENT);
    assert!(!enrolled(&fixture.state, fixture.owner).await);
}

#[tokio::test]
async fn revocation_removes_devices() {
    // Revoking every token removes the owner's device and unused secret; a device that
    // publishes distributed buckets stays with its owner's secret and answers 409.
    let fixture = setup_devices().await;
    let revoke = |user: UserId| {
        revoke_user_tokens(
            State(fixture.state.clone()),
            UnrestrictedAuth(auth(fixture.admin)),
            Path(user.to_string()),
            Default::default(),
        )
    };
    let publisher = publisher_key(&node(3), Ulid::generate());
    let row = (
        DISTRIBUTION_PUBLISHER_KEYSPACE,
        publisher.into(),
        vec![1u8].into(),
    );
    store(&fixture.state, row).await;
    assert!(matches!(
        revoke(fixture.other).await,
        Err(ServerError::Conflict(_))
    ));
    assert!(enrolled(&fixture.state, fixture.other).await);
    assert!(pending(&fixture.state, fixture.other).await);

    let response = revoke(fixture.owner).await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(devices(&fixture.state, fixture.owner).await.is_empty());
    assert!(pending(&fixture.state, fixture.other).await);
}

#[tokio::test]
async fn revocation_passes_cutoff() {
    // The cutoff of a deactivation or a sign-out can lie ahead, and what a user makes after it
    // carries its time, so revoking everything must move past both.
    use aruna_ops_identity::auth::bearer_token::UserCutoffOperation;
    use aruna_ops_identity::auth::revoke_token::{RevokeTokenOperation, session_cutoff};
    use aruna_ops_identity::users::revoke_all::{RevokeAllConfig, RevokeAllOperation};
    let fixture = setup_devices().await;
    store_account(&fixture, fixture.owner).await;
    let admin = || UnrestrictedAuth(auth(fixture.admin));
    let owner = fixture.owner.to_string();
    for active in [false, true] {
        let request = JsonBody(AccountStatusRequest { active });
        let status = put_status(
            State(fixture.state.clone()),
            admin(),
            Path(owner.clone()),
            request,
        );
        assert_eq!(status.await.unwrap(), StatusCode::NO_CONTENT);
    }
    let context = fixture.state.get_ctx();
    let cutoff = || UserCutoffOperation::new(fixture.state.get_realm_id(), &fixture.owner);
    let deactivated = drive(cutoff(), &context).await.unwrap().unwrap();
    let auth_context = auth(fixture.admin);
    let actor = crate::lookup::actor(&fixture.state, &auth_context);
    let now = aruna_clock::unix_timestamp_secs() + 10;
    let signed_out = session_cutoff(actor.clone(), fixture.owner, deactivated + 2, now);
    let signed_out = drive(RevokeTokenOperation::new(signed_out), &context).await;
    signed_out.unwrap();
    let ahead = drive(cutoff().sessions(), &context).await.unwrap();
    let config = RevokeAllConfig {
        actor,
        auth_context,
        target: fixture.owner,
        now,
    };
    let revoked = drive(RevokeAllOperation::new(config), &context).await;
    assert_eq!(revoked, Ok(()));
    let moved = drive(cutoff(), &context).await.unwrap();
    assert!(
        ahead > Some(deactivated) && moved > ahead,
        "{ahead:?} {moved:?}"
    );
}

#[tokio::test]
async fn deviceless_secret_retired() {
    // A user who holds only an unused enrollment secret loses it on the revocation of every
    // token and on deactivation, so it enrolls no device afterwards.
    let fixture = setup_devices().await;
    let realm_id = fixture.state.get_realm_id();
    let revoked = UserId::local(Ulid::generate(), realm_id);
    mint_secret(&fixture.state, revoked).await;
    let response = revoke_user_tokens(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.admin)),
        Path(revoked.to_string()),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(!pending(&fixture.state, revoked).await);

    let deactivated = UserId::local(Ulid::generate(), realm_id);
    store_account(&fixture, deactivated).await;
    mint_secret(&fixture.state, deactivated).await;
    let status = put_status(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth(fixture.admin)),
        Path(deactivated.to_string()),
        JsonBody(AccountStatusRequest { active: false }),
    );
    assert_eq!(status.await.unwrap(), StatusCode::NO_CONTENT);
    assert!(!pending(&fixture.state, deactivated).await);
    assert!(pending(&fixture.state, fixture.owner).await);
}

#[tokio::test]
async fn server_node_relays() {
    // On a node that is no management node, a device owner's call goes to a management node,
    // here none is reachable, and a user without devices is served in place.
    let fixture = setup_devices().await;
    let capabilities = NodeCapabilities::management_node(generate_signing_key()).unwrap();
    let state = ServerState::new(
        fixture.state.get_ctx(),
        fixture.state.get_realm_id(),
        node(9),
        capabilities,
        false,
        None,
        aruna_runner::jobs::runtime::JobsRuntime::new(),
    );
    let state = Arc::new(state.await);
    let revoke = |user: UserId| {
        revoke_user_tokens(
            State(state.clone()),
            UnrestrictedAuth(auth(fixture.admin)),
            Path(user.to_string()),
            Default::default(),
        )
    };
    let relayed = revoke(fixture.owner).await.unwrap();
    assert_eq!(relayed.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(enrolled(&fixture.state, fixture.owner).await);
    let deviceless = UserId::local(Ulid::generate(), fixture.state.get_realm_id());
    let served = revoke(deviceless).await.unwrap();
    assert_eq!(served.status(), StatusCode::NO_CONTENT);

    let status = put_status(
        State(state.clone()),
        UnrestrictedAuth(auth(fixture.admin)),
        Path(fixture.owner.to_string()),
        JsonBody(AccountStatusRequest { active: false }),
    );
    assert!(matches!(status.await, Err(ServerError::NoManagementNode)));
}

#[tokio::test]
async fn deviceless_call_relayed() {
    // A server node holds no enrollment secrets, so it relays even a user without devices to a
    // management node; here none is reachable and nothing is retired in place.
    let fixture = setup_devices().await;
    let realm_id = fixture.state.get_realm_id();
    let capabilities =
        NodeCapabilities::server_node(generate_signing_key(), realm_id, String::new()).unwrap();
    let state = ServerState::new(
        fixture.state.get_ctx(),
        realm_id,
        node(9),
        capabilities,
        false,
        None,
        aruna_runner::jobs::runtime::JobsRuntime::new(),
    );
    let state = Arc::new(state.await);
    let deviceless = UserId::local(Ulid::generate(), realm_id);
    let enrollment_id = mint_secret(&fixture.state, deviceless).await;
    let relayed = revoke_user_tokens(
        State(state),
        UnrestrictedAuth(auth(fixture.admin)),
        Path(deviceless.to_string()),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(relayed.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(secret_stored(&fixture.state, enrollment_id).await);
}
