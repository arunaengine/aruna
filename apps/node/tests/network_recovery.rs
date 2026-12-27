//! Tests that a realm survives a peer outage and recovers its connections and metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna::inbound::{IncomingFixture, initialize_incoming_fixture};
use aruna_clock::testing::poll_until;
use aruna_core::alpn::Alpn;
use aruna_core::effects::{DhtEffect, Effect, NetEffect};
use aruna_core::events::{DhtEvent, Event, NetEvent};
use aruna_core::handle::Handle;
use aruna_core::keys::realm_presence_key;
use aruna_core::structs::identity::realm::RealmId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::DriverContext;
use aruna_scheduler::TaskHandle;
use reqwest::StatusCode;
use serde_json::{Value, json};
use shared::{
    TestResult, create_bearer_token, create_group_http, create_onboarding_secret, shutdown_pair,
    spawn_complete_joiner, spawn_complete_seed, wait_realm_nodes, wait_until,
};
use std::sync::Arc;
use std::time::Duration;

async fn realm_info(base_url: &str, token: &str) -> TestResult<Value> {
    let response = reqwest::Client::new()
        .get(format!("{base_url}/api/v1/system/realm"))
        .bearer_auth(token)
        .send()
        .await?;
    if response.status() != StatusCode::OK {
        return Err(
            std::io::Error::other(format!("realm info returned {}", response.status())).into(),
        );
    }
    Ok(response.json().await?)
}

async fn metadata_query(base_url: &str, token: &str) -> TestResult<Value> {
    let response = reqwest::Client::new()
        .post(format!("{base_url}/api/v1/metadata/sparql/query"))
        .bearer_auth(token)
        .json(&json!({
            "query": "SELECT DISTINCT ?s WHERE { ?s ?p ?o }",
            "mode": "distributed",
            "allow_partial": true
        }))
        .send()
        .await?;
    if response.status() != StatusCode::OK {
        return Err(std::io::Error::other(format!(
            "metadata query returned {}",
            response.status()
        ))
        .into());
    }
    Ok(response.json().await?)
}

/// A search that asks every node of the realm, as each one knows only its own buckets.
async fn bucket_query(base_url: &str, token: &str) -> TestResult<Value> {
    let response = reqwest::Client::new()
        .get(format!("{base_url}/api/v1/search/buckets"))
        .bearer_auth(token)
        .send()
        .await?;
    if response.status() != StatusCode::OK {
        return Err(
            std::io::Error::other(format!("bucket search returned {}", response.status())).into(),
        );
    }
    Ok(response.json().await?)
}

fn metadata_counts(
    seed: &shared::SeedNode,
    peer: iroh::PublicKey,
) -> aruna_p2p::connection_pool::PoolCounts {
    seed.net.pool_counts_for(peer, Alpn::Metadata)
}

/// The counts once the pool handled a request after `before`: the query's shared deadline
/// can report the node failed before the pool dials or hits the cooldown for it.
async fn pool_settled(
    seed: &shared::SeedNode,
    peer: iroh::PublicKey,
    before: &aruna_p2p::connection_pool::PoolCounts,
) -> TestResult<aruna_p2p::connection_pool::PoolCounts> {
    // Hang guard only; the pool answers within its connect timeout.
    handled(seed, peer, before, Duration::from_secs(60))
        .await?
        .ok_or_else(|| std::io::Error::other("the pool never handled the query").into())
}

async fn handled(
    seed: &shared::SeedNode,
    peer: iroh::PublicKey,
    before: &aruna_p2p::connection_pool::PoolCounts,
    wait: Duration,
) -> TestResult<Option<aruna_p2p::connection_pool::PoolCounts>> {
    let found = poll_until(wait, async || {
        let counts = metadata_counts(seed, peer);
        let moved = counts.dials > before.dials || counts.cooldown_hits > before.cooldown_hits;
        moved.then_some(counts)
    })
    .await;
    Ok(found)
}

/// Queries the stopped peer until the pool handles a query. A query can fail on the
/// peer's closed connection before the pool noticed the close, or end at its deadline
/// before its request reached the pool; neither dials nor hits the cooldown.
async fn outage_query(
    seed: &shared::SeedNode,
    peer: iroh::PublicKey,
    token: &str,
    before: &aruna_p2p::connection_pool::PoolCounts,
) -> TestResult<(Value, aruna_p2p::connection_pool::PoolCounts)> {
    for _ in 0..6 {
        let query = bucket_query(&seed.base_url, token).await?;
        if let Some(counts) = handled(seed, peer, before, Duration::from_secs(10)).await? {
            return Ok((query, counts));
        }
    }
    Err(std::io::Error::other("the pool never handled a query").into())
}

async fn rejoin_peer(
    joiner: &shared::JoinerNode,
    seed: &shared::SeedNode,
) -> TestResult<RejoinedPeer> {
    let directory = tempfile::tempdir()?;
    let context_storage = joiner.context.storage_handle.clone();
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse()?,
        secret_key: Some(joiner.config.net_secret_key.clone()),
        realm_id: joiner.config.realm_id,
        peer_nodes: vec![seed.net.node_id()],
        peer_endpoints: vec![seed.net.endpoint_addr()],
        temporary_bootstrap_active: false,
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        max_uni_streams: joiner.config.max_uni_streams,
        max_bidi_streams: joiner.config.max_bidi_streams,
        document_sync_runtime: Some(aruna::startup::resources::sync_runtime(
            joiner.config.document_sync_runtime,
        )),
        fjall_persist_policy: joiner.config.fjall_persist_policy,
        extra_roots: joiner.config.extra_roots.clone(),
    };
    let peer = NetHandle::new(config, context_storage.clone()).await?;
    // The stopped peer still holds its graphs, which one store at a time serves.
    if let Some(stopped) = &joiner.context.graph_handle {
        stopped.close().await?;
    }
    let graph = match aruna_rdf_graph::GraphHandle::open(
        directory.path().join("metadata"),
        peer.node_id(),
        Some(peer.document_sync_node()),
        context_storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    ) {
        Ok(metadata) => metadata,
        Err(error) => {
            peer.shutdown().await;
            return Err(error.into());
        }
    };
    context_storage.install_metadata_indexes(directory.path().join("metadata"));
    let context = Arc::new(DriverContext {
        storage_handle: context_storage,
        net_handle: Some(peer.clone()),
        blob_handle: None,
        graph_handle: Some(graph),
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let incoming = initialize_incoming_fixture(context.clone());
    peer.add_peer_addr(seed.net.endpoint_addr()).await;
    seed.net.add_peer_addr(peer.endpoint_addr()).await;
    Ok(RejoinedPeer {
        net: peer,
        _directory: directory,
        _context: context,
        _incoming: incoming,
    })
}

struct RejoinedPeer {
    net: NetHandle,
    _directory: tempfile::TempDir,
    _context: Arc<DriverContext>,
    /// Keeps the test inbound handler installed while the node lives.
    _incoming: Option<IncomingFixture>,
}

async fn announce_peer(peer: &NetHandle, realm_id: RealmId) -> TestResult<()> {
    let event = peer
        .send_effect(Effect::Net(NetEffect::Dht(Box::new(DhtEffect::Put {
            key: realm_presence_key(&realm_id),
            realm_id,
            value: peer.node_id().as_bytes().to_vec(),
            ttl: Duration::from_secs(60),
        }))))
        .await;
    if !matches!(
        event,
        Event::Net(NetEvent::Dht(DhtEvent::PutComplete { .. }))
    ) {
        return Err(
            std::io::Error::other(format!("presence announcement failed: {event:?}")).into(),
        );
    }
    Ok(())
}

async fn check_healthy(seed: &shared::SeedNode, token: &str) -> TestResult<()> {
    let info = realm_info(&seed.base_url, token).await?;
    assert_eq!(info["nodes"].as_array().map(Vec::len), Some(2));
    assert!(
        info["nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.iter().all(|node| node["configured"] == true))
    );
    let query = metadata_query(&seed.base_url, token).await?;
    assert_eq!(query["complete"], true);
    assert_eq!(query["nodes_failed"], 0);
    let buckets = bucket_query(&seed.base_url, token).await?;
    assert_eq!(buckets["nodes_queried"], 2);
    assert_eq!(buckets["nodes_failed"], 0);
    Ok(())
}

async fn check_outage(
    seed: &shared::SeedNode,
    joiner: &shared::JoinerNode,
    token: &str,
) -> TestResult<()> {
    let before = metadata_counts(seed, joiner.config.node_id);
    joiner.net.shutdown().await;
    let (partial, after) = outage_query(seed, joiner.config.node_id, token, &before).await?;
    assert_eq!(partial["nodes_queried"], 2);
    assert_eq!(partial["nodes_failed"], 1);
    assert!(partial["failed_nodes"].as_array().is_some_and(|nodes| {
        nodes
            .iter()
            .any(|node| node == &json!(joiner.config.node_id.to_string()))
    }));
    assert_eq!(after.dials - before.dials, 1);

    let (retry, retried) = outage_query(seed, joiner.config.node_id, token, &after).await?;
    assert_eq!(retry["nodes_queried"], 2);
    assert_eq!(retry["nodes_failed"], 1);
    // A request may cross the five-second cooldown; then one re-probe is valid.
    let retry_dials = retried.dials - after.dials;
    assert!(retry_dials <= 1);
    if retry_dials == 0 {
        assert!(retried.cooldown_hits > after.cooldown_hits);
    }
    // The living node holds every document, so a query over them needs no other.
    let whole = metadata_query(&seed.base_url, token).await?;
    assert_eq!(whole["complete"], true);
    assert_eq!(whole["nodes_failed"], 0);
    Ok(())
}

async fn check_recovery(
    seed: &shared::SeedNode,
    joiner: &shared::JoinerNode,
    token: &str,
) -> TestResult<()> {
    let peer = rejoin_peer(joiner, seed).await?;
    let before = metadata_counts(seed, joiner.config.node_id);
    let result = async {
        announce_peer(&peer.net, seed.realm_id).await?;
        wait_until("metadata fan-out recovery", shared::WAIT_CAP, || {
            let seed_url = seed.base_url.clone();
            let token = token.to_string();
            async move {
                bucket_query(&seed_url, &token)
                    .await
                    .is_ok_and(|result| result["nodes_queried"] == 2 && result["nodes_failed"] == 0)
            }
        })
        .await?;
        let info = realm_info(&seed.base_url, token).await?;
        assert!(
            info["nodes"]
                .as_array()
                .is_some_and(|nodes| nodes.iter().all(|node| node["configured"] == true))
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    peer.net.shutdown().await;
    let after = pool_settled(seed, joiner.config.node_id, &before).await?;
    assert_eq!(after.dials - before.dials, 1);
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn realm_outage_recovers() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let onboarding =
        create_onboarding_secret(&seed, aruna_core::onboarding::OnboardingMode::Server).await?;
    let joiner = spawn_complete_joiner(&seed, onboarding).await?;
    let result = async {
        let token = create_bearer_token(
            seed.context.as_ref(),
            seed.user_id,
            seed.realm_id,
            seed.capabilities.clone(),
        )
        .await?;
        wait_realm_nodes(
            &[seed.context.as_ref(), joiner.context.as_ref()],
            &seed.realm_id,
            2,
        )
        .await?;
        let group = create_group_http(&seed.base_url, &token, "network-recovery").await?;
        check_healthy(&seed, &token).await?;

        let created = reqwest::Client::new()
            .post(format!("{}/api/v1/metadata", seed.base_url))
            .bearer_auth(&token)
            .json(&json!({
                "group_id": group.group_id,
                "path": "datasets/network-recovery",
                "name": "Network recovery",
                "description": "Outage test",
                "date_published": "2026-08-11",
                "public": true
            }))
            .send()
            .await?;
        assert_eq!(created.status(), StatusCode::CREATED);
        check_outage(&seed, &joiner, &token).await?;
        check_recovery(&seed, &joiner, &token).await?;
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    shutdown_pair(joiner, seed).await;
    result
}
