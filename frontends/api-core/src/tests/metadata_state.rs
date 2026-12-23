//! Builds the single-node metadata state the metadata, storage and share route tests start from.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::server::state::ServerState;
use crate::tests::metadata_fixtures::{test_realm_id, write_doc};
use crate::tests::routes::{seed_group_docs, seed_realm_auth, test_state, test_storage};
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::drive;
use aruna_runner::testing::test_context;
use aruna_scheduler::TaskHandle;
use std::sync::Arc;
use tempfile::TempDir;
use ulid::Ulid;

/// A metadata-capable node state with one group whose admin is `auth`.
pub struct TestState {
    _storage_dir: TempDir,
    _metadata_dir: TempDir,
    pub auth: AuthContext,
    pub group_id: Ulid,
    pub state: Arc<ServerState>,
}

pub async fn setup_state() -> TestState {
    let (storage_dir, storage_handle) = test_storage();
    let metadata_dir = tempfile::tempdir().unwrap();
    let node_id = iroh::SecretKey::from_bytes(&[11u8; 32]).public();
    let realm_id = test_realm_id(3);
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage_handle.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage_handle.install_metadata_indexes(metadata_dir.path());
    let task_handle = TaskHandle::new();
    let mut context = test_context(storage_handle);
    context.graph_handle = Some(graph_handle);
    context.task_handle = Some(task_handle);
    let driver_ctx = Arc::new(context);
    let group_id = Ulid::generate();
    seed_group_docs(
        &driver_ctx,
        realm_id,
        &actor,
        group_id,
        "metadata-group",
        user_id,
    )
    .await;
    seed_realm_auth(&driver_ctx, realm_id, &actor).await;

    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    write_doc(
        &driver_ctx,
        REALM_CONFIG_KEYSPACE,
        (*realm_id.as_bytes()).into(),
        config.to_bytes(&actor).unwrap().into(),
    )
    .await;

    let state = Arc::new(
        test_state(
            driver_ctx,
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await,
    );

    TestState {
        _storage_dir: storage_dir,
        _metadata_dir: metadata_dir,
        auth: AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        group_id,
        state,
    }
}

// Net-capable variant for tests that need node discovery or cursor signing.
pub async fn setup_network_state() -> TestState {
    let (storage_dir, storage_handle) = test_storage();
    let metadata_dir = tempfile::tempdir().unwrap();
    let realm_id = test_realm_id(3);
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(iroh::SecretKey::from_bytes(&[11u8; 32])),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .unwrap();
    let node_id = net.node_id();
    let user_id = aruna_core::user::id::UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id,
        None,
        storage_handle.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage_handle.install_metadata_indexes(metadata_dir.path());
    let task_handle = TaskHandle::new();
    let mut context = test_context(storage_handle);
    context.net_handle = Some(net.clone());
    context.graph_handle = Some(graph_handle);
    context.task_handle = Some(task_handle);
    let driver_ctx = Arc::new(context);
    // Single-node realm config so the holder proxy serves mutations locally.
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    write_doc(
        &driver_ctx,
        REALM_CONFIG_KEYSPACE,
        (*realm_id.as_bytes()).into(),
        config
            .to_bytes(&Actor {
                node_id,
                user_id: aruna_core::user::id::UserId::nil(realm_id),
                realm_id,
            })
            .unwrap()
            .into(),
    )
    .await;
    drive(
        AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id,
            node_id,
            schedule_refresh: false,
        }),
        driver_ctx.as_ref(),
    )
    .await
    .unwrap();
    let group_id = Ulid::generate();
    seed_group_docs(
        &driver_ctx,
        realm_id,
        &actor,
        group_id,
        "metadata-group",
        user_id,
    )
    .await;
    seed_realm_auth(&driver_ctx, realm_id, &actor).await;

    let state = Arc::new(
        test_state(
            driver_ctx,
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await,
    );

    TestState {
        _storage_dir: storage_dir,
        _metadata_dir: metadata_dir,
        auth: AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        group_id,
        state,
    }
}
