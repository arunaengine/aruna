//! Tests node onboarding: a joiner bootstraps realm documents and later joiners complete it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_config::StartupMode;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::node::state::ReadInfoOperation;
use aruna_core::onboarding::{OnboardingMode, OnboardingPhase};
use aruna_core::placement::resolver::build_view;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::node_state::PersistedNodeIdentity;
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::users::oidc_user::{ResolveOidcInput, ResolveOidcOperation};
use aruna_runner::driver::drive;
use byteview::ByteView;
use shared::{
    TestResult, create_onboarding_secret, shutdown_pair, spawn_joiner_node, spawn_seed_node,
    wait_realm_nodes,
};

async fn read_user(context: &aruna_runner::driver::DriverContext, user_id: UserId) -> Option<User> {
    match context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: aruna_core::keyspaces::USER_KEYSPACE.to_string(),
            key: ByteView::from(user_id.to_bytes()),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => Some(User::from_bytes(&bytes).unwrap()),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => None,
        other => panic!("unexpected user read result: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn joiner_bootstraps_documents() -> TestResult<()> {
    let seed = spawn_seed_node().await?;
    let _user = drive(
        ResolveOidcOperation::new(ResolveOidcInput {
            actor: Actor {
                node_id: seed.net.node_id(),
                user_id: seed.user_id,
                realm_id: seed.realm_id,
            },
            user_id: seed.user_id,
            name: "Seed Admin".to_string(),
            subject_id: seed.user_id.to_string(),
            issuer: format!("issuer_of_{}", seed.user_id),
            email_hash: None,
            email: None,
            create_new: false,
        }),
        seed.context.as_ref(),
    )
    .await?;
    let onboarding_secret = create_onboarding_secret(&seed, OnboardingMode::Server).await?;
    let expected_user = read_user(seed.context.as_ref(), seed.user_id)
        .await
        .expect("seed user should exist");

    let joiner = spawn_joiner_node(&seed, onboarding_secret).await?;

    assert!(matches!(
        joiner.config.startup_mode,
        StartupMode::JoinRealm {
            phase: OnboardingPhase::Bootstrapped
        }
    ));
    assert_eq!(
        read_user(joiner.context.as_ref(), seed.user_id)
            .await
            .expect("joiner user should be bootstrapped"),
        expected_user
    );
    let issuer_info = drive(
        ReadInfoOperation::new(vec![seed.net.node_id()]),
        joiner.context.as_ref(),
    )
    .await?
    .remove(&seed.net.node_id())
    .expect("issuer node info should be fetched from the onboarding ticket");
    let seed_info = drive(
        ReadInfoOperation::new(vec![seed.net.node_id()]),
        seed.context.as_ref(),
    )
    .await?
    .remove(&seed.net.node_id())
    .expect("seed fixture should publish issuer node info");
    assert_eq!(issuer_info.node_id, seed_info.node_id);
    assert_eq!(issuer_info.labels, seed_info.labels);
    assert_eq!(issuer_info.urls, seed_info.urls);
    assert_eq!(issuer_info.node_id, seed.net.node_id());
    assert_eq!(issuer_info.urls.api, None);
    assert_eq!(issuer_info.urls.s3, None);
    assert_eq!(issuer_info.utilization.documents_held, Some(0));
    assert!(issuer_info.utilization.load_permille.is_some());
    let realm_config = drive(
        GetConfigOperation::new(joiner.config.realm_id),
        joiner.context.as_ref(),
    )
    .await?;
    let selector_labels = build_view(&realm_config)
        .nodes
        .into_iter()
        .find(|node| node.node_id == joiner.config.node_id)
        .expect("joiner should be in the placement view")
        .labels;
    let joiner_info = drive(
        ReadInfoOperation::new(vec![joiner.config.node_id]),
        joiner.context.as_ref(),
    )
    .await?
    .remove(&joiner.config.node_id)
    .expect("joiner startup should seed its node info after fetching realm config");
    assert_eq!(joiner_info.node_id, joiner.config.node_id);
    assert_eq!(joiner_info.labels, selector_labels);
    assert_eq!(joiner_info.labels.get("fixture").unwrap(), "joiner");
    assert_eq!(
        joiner_info.urls.api.as_deref(),
        Some("https://api.joiner.example.test")
    );
    assert_eq!(
        joiner_info.urls.s3.as_deref(),
        Some("https://s3.joiner.example.test")
    );
    assert_eq!(joiner_info.utilization.documents_held, Some(0));
    assert!(joiner_info.utilization.load_permille.is_some());

    wait_realm_nodes(
        &[seed.context.as_ref(), joiner.context.as_ref()],
        &joiner.config.realm_id,
        2,
    )
    .await?;

    shutdown_pair(joiner, seed).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn second_joiner_onboards() -> TestResult<()> {
    // While the first placement expands, the second joiner cannot fetch shard documents.
    // Its onboarding must still complete.
    let seed = spawn_seed_node().await?;
    let _user = drive(
        ResolveOidcOperation::new(ResolveOidcInput {
            actor: Actor {
                node_id: seed.net.node_id(),
                user_id: seed.user_id,
                realm_id: seed.realm_id,
            },
            user_id: seed.user_id,
            name: "Seed Admin".to_string(),
            subject_id: seed.user_id.to_string(),
            issuer: format!("issuer_of_{}", seed.user_id),
            email_hash: None,
            email: None,
            create_new: false,
        }),
        seed.context.as_ref(),
    )
    .await?;

    let first_secret = create_onboarding_secret(&seed, OnboardingMode::Server).await?;
    let first = spawn_joiner_node(&seed, first_secret).await?;
    let second_secret = create_onboarding_secret(&seed, OnboardingMode::Server).await?;
    let second = spawn_joiner_node(&seed, second_secret).await?;

    wait_realm_nodes(
        &[
            seed.context.as_ref(),
            first.context.as_ref(),
            second.context.as_ref(),
        ],
        &seed.realm_id,
        3,
    )
    .await?;

    tokio::join!(second.shutdown(), first.shutdown(), seed.shutdown());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn server_joiner_completes() -> TestResult<()> {
    let seed = spawn_seed_node().await?;
    let onboarding_secret = create_onboarding_secret(&seed, OnboardingMode::Server).await?;

    let joiner = spawn_joiner_node(&seed, onboarding_secret).await?;

    assert!(matches!(
        joiner.config.startup_mode,
        StartupMode::JoinRealm {
            phase: OnboardingPhase::Bootstrapped
        }
    ));
    assert!(matches!(
        joiner.config.node_state.identity,
        PersistedNodeIdentity::Server { .. }
    ));

    wait_realm_nodes(
        &[seed.context.as_ref(), joiner.context.as_ref()],
        &joiner.config.realm_id,
        2,
    )
    .await?;

    shutdown_pair(joiner, seed).await;
    Ok(())
}
