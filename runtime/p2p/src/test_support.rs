//! Builds test secret keys, node ids and local endpoints for the net unit tests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::document_sync::SyncOptions;
use aruna_core::alpn::Alpn;
use aruna_core::id::NodeId;
use aruna_core::persistence::FjallPersistPolicy;
use commonstorage::DatabaseKind;
use iroh::SecretKey;

pub(crate) fn make_secret(seed: u8) -> SecretKey {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0] = seed;
    SecretKey::from_bytes(&seed_bytes)
}

pub(crate) fn make_node(seed: u8) -> NodeId {
    make_secret(seed).public()
}

pub(crate) fn make_repeated_node(seed: u8) -> NodeId {
    SecretKey::from_bytes(&[seed; 32]).public()
}

pub(crate) async fn test_endpoint(seed: u8) -> iroh::Endpoint {
    iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[seed; 32]))
        .relay_mode(iroh::RelayMode::Disabled)
        .alpns(vec![Alpn::DocumentSync.as_bytes().to_vec()])
        .bind_addr(
            "127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .expect("valid bind address"),
        )
        .expect("endpoint bind address configures")
        .bind()
        .await
        .expect("endpoint binds")
}

/// Document sync options with the sync protocol, the default runtime and buffered persistence.
pub(crate) fn sync_options() -> SyncOptions {
    SyncOptions {
        alpns: vec![Alpn::DocumentSync.as_bytes().to_vec()],
        runtime: ::irokle::net::IrohRuntimeConfig::default(),
        database: DatabaseKind::default(),
        persist_policy: FjallPersistPolicy::Buffer,
    }
}

pub(crate) async fn unseeded_endpoint() -> iroh::Endpoint {
    iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind_addr(
            "127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .expect("valid bind addr"),
        )
        .expect("valid bind addr")
        .bind()
        .await
        .expect("endpoint binds")
}
