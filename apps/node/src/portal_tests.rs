//! Tests that portal artifact setup retries after an initial download failure.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::initialize;
use aruna_api::server::state::ServerState;
use aruna_clock::testing::poll_until;
use aruna_config::{PortalArtifactConfig, PortalConfig};
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::realm::RealmId;
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_storage::storage::memory::MemoryStorage;
use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use flate2::Compression;
use flate2::write::GzEncoder;
use sha2::{Digest, Sha256};
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

fn portal_archive() -> Vec<u8> {
    let body = b"<html>portal</html>";
    let mut header = [0u8; 512];
    header[..10].copy_from_slice(b"index.html");
    header[100..108].copy_from_slice(b"0000644\0");
    header[108..116].copy_from_slice(b"0000000\0");
    header[116..124].copy_from_slice(b"0000000\0");
    header[124..136].copy_from_slice(format!("{:011o}\0", body.len()).as_bytes());
    header[136..148].copy_from_slice(b"00000000000\0");
    header[148..156].copy_from_slice(b"        ");
    header[156] = b'0';
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    let sum: u32 = header.iter().map(|&byte| u32::from(byte)).sum();
    header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    let mut tar = vec![0u8; 2048];
    tar[..512].copy_from_slice(&header);
    tar[512..512 + body.len()].copy_from_slice(body);
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&tar).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn retries_failed_download() {
    let archive = portal_archive();
    let checksum = hex::encode(Sha256::digest(&archive));
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    let sha = checksum.clone();
    let router = Router::new()
        .route(
            "/portal.tar.gz.sha256",
            get(move || {
                let count = count.clone();
                let sha = sha.clone();
                async move {
                    if count.fetch_add(1, Ordering::SeqCst) == 0 {
                        (StatusCode::SERVICE_UNAVAILABLE, String::new())
                    } else {
                        (StatusCode::OK, format!("{sha}  portal.tar.gz\n"))
                    }
                }
            }),
        )
        .route(
            "/portal.tar.gz",
            get(move || {
                let bytes = archive.clone();
                async move { (StatusCode::OK, bytes) }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let dir = tempdir().unwrap();
    let target = dir.path().join("portal");
    let storage = MemoryStorage::open();
    let ctx = Arc::new(DriverContext::storage_only(storage));
    let realm = RealmId::from_bytes([1; 32]);
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let caps = NodeCapabilities::user_node(realm).unwrap();
    let stop = CancellationToken::new();
    let state = Arc::new(
        ServerState::new(ctx, realm, node, caps, false, None, JobsRuntime::new())
            .await
            .with_shutdown_token(stop.clone()),
    );
    let config = PortalConfig::Artifact {
        artifact: PortalArtifactConfig {
            artifact_url: Some(format!("http://{addr}/portal.tar.gz")),
            artifact_sha256: Some(checksum),
            portal_dir: target.clone(),
        },
        socket_addr: "127.0.0.1:0".parse().unwrap(),
        login: None,
        landing: true,
        legal: Vec::new(),
    };

    initialize(config, ExtraRoots::default(), state.clone()).await;

    let ready = poll_until(Duration::from_secs(15), async || {
        state.portal_status().await.installed.then_some(())
    })
    .await;
    stop.cancel();
    server.abort();
    assert!(
        ready.is_some(),
        "portal never installed: {:?}",
        state.portal_status().await
    );
    assert_eq!(state.portal_runtime_state().await.portal_dir, Some(target));
    assert!(hits.load(Ordering::SeqCst) >= 2);
}
