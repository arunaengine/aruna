//! Tests that a restarted node reannounces its shards and that offline peers catch up.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use aruna_clock::testing::poll_until;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structured_id::StructuredId;
use aruna_core::types::GroupId;
use aruna_ops_data::metadata::get_document::GetDocumentOperation;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_ops_identity::shard::restore::plan::RESTORE_TOPIC_COUNT;
use aruna_runner::driver::{DriverContext, drive};
use tempfile::TempDir;
use ulid::Ulid;

use crate::convergence;
use crate::topology::mesh;
use crate::topology::store_realm_config;
use crate::topology::{
    BoxError, TestNode, WriterSettings, install_default_config, make_runtime, respawn_with_retry,
    run_writer, shutdown_nodes, spawn_load_node, spawn_node_with, stop_node, wait_node_convergence,
};
use convergence::{
    HANG_CAP, NO_PROGRESS_TIMEOUT, wait_for_convergence, wait_for_visibility, wait_storage_released,
};

const SEED_DOCUMENTS: usize = 256;

struct IncidentFixture {
    nodes: Vec<TestNode>,
    secrets: [iroh::SecretKey; 3],
    config: RealmConfigDocument,
    target: aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
}

struct OutageFixture {
    live: TestNode,
    dir_one: TempDir,
    dir_two: TempDir,
    secrets: [iroh::SecretKey; 3],
    config: RealmConfigDocument,
    target: aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
    group_id: GroupId,
    document_id: Ulid,
    seeded: Vec<Vec<u8>>,
}

// A restart re-announces one topic per held shard plus the fixed shared topics (never one per
// stored document), and a fresh write still converges to the restarted node afterwards.
#[test]
fn restart_reannounces_shards() -> Result<(), BoxError> {
    let runtime = make_runtime()?;
    let result = runtime.block_on(restart_traffic_body());
    runtime.shutdown_timeout(Duration::from_secs(10));
    result
}

async fn restart_traffic_body() -> Result<(), BoxError> {
    let realm_id = RealmId([126u8; 32]);
    let node2_dir = tempfile::tempdir()?;
    let secret = iroh::SecretKey::from_bytes(&[7u8; 32]);

    let aux = AuxRuntime::new()?;
    let (mut nodes, group_id, created) =
        prepare_restart_state(realm_id, &node2_dir, &secret, &aux).await?;
    let node2 = restart_node(realm_id, &mut nodes, &node2_dir, secret, aux).await?;
    assert_restore_bound(&node2, realm_id, &created).await;
    nodes.push(node2);
    finish_restart(nodes, realm_id, group_id).await
}

async fn prepare_restart_state(
    realm_id: RealmId,
    node2_dir: &TempDir,
    secret: &iroh::SecretKey,
    aux: &AuxRuntime,
) -> Result<(Vec<TestNode>, GroupId, Vec<(GroupId, Ulid)>), BoxError> {
    let nodes = spawn_restart_nodes(realm_id, node2_dir, secret, aux).await?;
    announce_restart_nodes(&nodes, realm_id, aux).await?;
    wait_node_convergence(&nodes, &realm_id).await?;
    install_default_config(&nodes, &realm_id).await?;
    let (group_id, created) = seed_restart_documents(realm_id, &nodes).await?;
    Ok((nodes, group_id, created))
}

async fn assert_restore_bound(node: &TestNode, realm_id: RealmId, created: &[(GroupId, Ulid)]) {
    // The startup restore touches O(held shards) topics, not O(documents).
    let restore = RestoreTopicsOperation::new(node.net.node_id(), realm_id);
    let summary = drive(restore, &node.context).await.expect("restore runs");
    println!(
        "restore summary: held_shards={} shard_topics={} shared_topics={} total={}",
        summary.held_shards,
        summary.shard_topics,
        summary.shared_topics,
        summary.total_topics()
    );
    assert!(summary.held_shards > 0, "node 2 must hold shards");
    assert_eq!(summary.shared_topics, RESTORE_TOPIC_COUNT);
    assert!(
        summary.total_topics() <= summary.held_shards + RESTORE_TOPIC_COUNT,
        "restore announced {} topics, more than held_shards {} + shared {}",
        summary.total_topics(),
        summary.held_shards,
        RESTORE_TOPIC_COUNT
    );
    assert!(
        summary.total_topics() < created.len(),
        "restore announced {} topics, not fewer than the {} seeded documents",
        summary.total_topics(),
        created.len()
    );
}

async fn finish_restart(
    nodes: Vec<TestNode>,
    realm_id: RealmId,
    group_id: GroupId,
) -> Result<(), BoxError> {
    // A fresh write after the restart converges to all nodes.
    let targets = vec![(nodes[0].net.node_id(), nodes[0].context.clone())];
    let fresh = run_writer(
        &WriterSettings {
            realm_id,
            group_id,
            label: "fresh".to_string(),
            period: None,
            payload: restart_payload,
        },
        0,
        1,
        targets,
    )
    .await?;
    let fresh: Vec<(GroupId, Ulid)> = fresh.into_iter().map(|(g, d, _)| (g, d)).collect();
    wait_auto_outbox(&nodes[0]).await?;
    let contexts: Vec<Arc<DriverContext>> = nodes.iter().map(|node| node.context.clone()).collect();
    wait_for_visibility(&contexts, &fresh).await?;
    println!("fresh write converged to all nodes after restart");

    shutdown_nodes(nodes).await;
    Ok(())
}

async fn spawn_restart_nodes(
    realm_id: RealmId,
    node2_dir: &TempDir,
    secret: &iroh::SecretKey,
    aux: &AuxRuntime,
) -> Result<Vec<TestNode>, BoxError> {
    let mut nodes = Vec::with_capacity(3);
    nodes.push(spawn_load_node(realm_id, true).await?);
    nodes.push(spawn_load_node(realm_id, true).await?);
    let dir2 = node2_dir.path().to_path_buf();
    let secret2 = secret.clone();
    let node2 = aux
        .handle()
        .spawn(async move { spawn_node_with(realm_id, Some(secret2), dir2, true).await })
        .await??;
    nodes.push(node2);
    mesh(nodes.iter().map(|node| &node.net)).await;
    Ok(nodes)
}

async fn announce_restart_nodes(
    nodes: &[TestNode],
    realm_id: RealmId,
    aux: &AuxRuntime,
) -> Result<(), BoxError> {
    for (index, node) in nodes.iter().enumerate() {
        let op = AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id,
            node_id: node.net.node_id(),
            schedule_refresh: true,
        });
        if index == 2 {
            let ctx = node.context.clone();
            aux.handle()
                .spawn(async move {
                    drive(op, ctx.as_ref())
                        .await
                        .map_err(|error| format!("announce failed: {error:?}"))
                })
                .await??;
        } else {
            drive(op, node.context.as_ref()).await?;
        }
    }
    Ok(())
}

async fn seed_restart_documents(
    realm_id: RealmId,
    nodes: &[TestNode],
) -> Result<(GroupId, Vec<(GroupId, Ulid)>), BoxError> {
    let group_id = Ulid::generate();
    let targets = vec![(nodes[0].net.node_id(), nodes[0].context.clone())];
    let created = run_writer(
        &WriterSettings {
            realm_id,
            group_id,
            label: "seed".to_string(),
            period: None,
            payload: restart_payload,
        },
        0,
        SEED_DOCUMENTS,
        targets,
    )
    .await?;
    let created: Vec<(GroupId, Ulid)> = created.into_iter().map(|(g, d, _)| (g, d)).collect();
    // Do not stop node 2 while the seed publication handler is still in flight.
    wait_auto_outbox(&nodes[0]).await?;
    let sample_stride = created.len().div_ceil(40);
    let sample: Vec<(GroupId, Ulid)> = created
        .iter()
        .step_by(sample_stride)
        .chain(created.last())
        .map(|(group_id, document_id)| (*group_id, *document_id))
        .collect();
    wait_sample_visible(&nodes[2].context, &sample).await?;
    println!(
        "seeded {} docs, node 2 holds replicated state",
        created.len()
    );
    Ok((group_id, created))
}

async fn restart_node(
    realm_id: RealmId,
    nodes: &mut Vec<TestNode>,
    node2_dir: &TempDir,
    secret: iroh::SecretKey,
    aux: AuxRuntime,
) -> Result<TestNode, BoxError> {
    let node2 = nodes.pop().ok_or("node 2 present")?;
    stop_node(&node2).await;
    let storage = node2.context.storage_handle.clone();
    drop(node2);
    aux.shutdown().await?;
    wait_storage_released(storage).await?;
    println!("node 2 shut down");

    let node2 = respawn_with_retry(realm_id, secret, node2_dir.path(), true).await?;
    for other in nodes {
        node2.net.add_peer_addr(other.net.endpoint_addr()).await;
        other.net.add_peer_addr(node2.net.endpoint_addr()).await;
    }
    drive(
        AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id,
            node_id: node2.net.node_id(),
            schedule_refresh: true,
        }),
        node2.context.as_ref(),
    )
    .await?;
    Ok(node2)
}

// Owns the auxiliary node-2 runtime and always tears it down off the async
// context. Dropping a runtime inside an async task panics, so every drop goes
// through `spawn_blocking` and an early `?` yields the real error.
struct AuxRuntime(Option<tokio::runtime::Runtime>);

impl AuxRuntime {
    fn new() -> Result<Self, BoxError> {
        Ok(Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?,
        )))
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.0
            .as_ref()
            .expect("aux runtime present")
            .handle()
            .clone()
    }

    async fn shutdown(mut self) -> Result<(), BoxError> {
        if let Some(runtime) = self.0.take() {
            let shutdown = tokio::task::spawn_blocking(move || drop(runtime));
            tokio::time::timeout(HANG_CAP, shutdown)
                .await
                .map_err(|_| "aux runtime shutdown timed out")?
                .map_err(|error| format!("aux runtime shutdown failed: {error}"))?;
        }
        Ok(())
    }
}

impl Drop for AuxRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)));
        }
    }
}

/// Waits for every sampled document to become readable on the node. Replicas
/// cover all nodes here, so each arrival is progress that resets the window.
async fn wait_sample_visible(
    context: &Arc<DriverContext>,
    pairs: &[(GroupId, Ulid)],
) -> Result<(), BoxError> {
    wait_for_convergence("sampled documents not fully visible", || async {
        let mut pending = 0;
        for &(group_id, document_id) in pairs {
            if drive(
                GetDocumentOperation::new(group_id, document_id),
                context.as_ref(),
            )
            .await
            .is_err()
            {
                pending += 1;
            }
        }
        Ok::<usize, BoxError>(pending)
    })
    .await
}

async fn write_config(
    nodes: &[TestNode],
    realm_id: &RealmId,
    config: &RealmConfigDocument,
) -> Result<(), BoxError> {
    for node in nodes {
        store_realm_config(&node.net, &node.context, *realm_id, config).await?;
    }
    Ok(())
}

/// Held shard topics the incident node restored.
const INCIDENT_SHARDS: u32 = 128;
/// Only this short prefix needs revision-chain ordering during peer recovery.
const INCIDENT_METADATA_RECORDS: usize = 32;
/// The production drain examines two full topic pages per invocation.
const INCIDENT_LIMIT: usize = 2 * aruna_ops_identity::sync::outbox::record::OUTBOX_DRAIN_SIZE;
/// Two full invocation windows keep the scale assertion away from the boundary.
const INCIDENT_SCALE_RECORDS: usize = 2 * INCIDENT_LIMIT;
/// One bounded pass plus a short chain keeps peer-return coverage controllable.
const INCIDENT_RECORDS: usize = INCIDENT_LIMIT + INCIDENT_METADATA_RECORDS;
/// The default recovery case keeps the revision chain and delete tail small.
const SEMANTIC_RECORDS: usize = 2 * INCIDENT_METADATA_RECORDS;

// With both co-holders unavailable, the scale fixture parks after one exact
// invocation cap without asking the convergence test to replay the scale data.
#[test]
#[ignore = "large incident bound proof; run with --ignored --exact restart_regime::restart_traffic::offline_scale_bound"]
fn offline_scale_bound() -> Result<(), BoxError> {
    let runtime = make_runtime()?;
    let result = runtime.block_on(offline_bound_body());
    runtime.shutdown_timeout(Duration::from_secs(10));
    result
}

async fn offline_bound_body() -> Result<(), BoxError> {
    use aruna::tasks::incoming::OutboxDrainer;
    use aruna_ops_identity::shard::recovery::{RecoveryError, RecoveryOutcome};

    assert_eq!(INCIDENT_LIMIT, 8_192);
    assert_eq!(INCIDENT_SCALE_RECORDS, 2 * INCIDENT_LIMIT);
    let realm_id = RealmId([91u8; 32]);
    let outage = prepare_outage(realm_id, INCIDENT_SCALE_RECORDS).await?;
    let (status, cancelled, driver) = spawn_recovery(&outage.live, realm_id);
    wait_degraded(&status).await?;
    let degraded = status.snapshot();
    assert!(degraded.topics_remaining > 0);
    assert!(degraded.last_progress_timestamp > 0);
    assert_eq!(degraded.last_error, Some(RecoveryError::PeerUnavailable));
    assert!(status.pass_total(RecoveryOutcome::Partial) > 0);

    let mut drainer = OutboxDrainer::new(drain_context(&outage.live));
    assert_drain_bound(&outage, &mut drainer, Some(INCIDENT_LIMIT)).await?;
    stop_driver(cancelled, driver).await?;
    shutdown_nodes(vec![outage.live]).await;
    Ok(())
}

// The three-node incident path parks a bounded pass, restores both peers, and
// then proves full drain, revision order, and convergence on the same queue.
#[test]
#[ignore = "large incident convergence proof; run with --ignored --exact restart_regime::restart_traffic::offline_scale_converges"]
fn offline_scale_converges() -> Result<(), BoxError> {
    let runtime = make_runtime()?;
    let result = runtime.block_on(recovery_converges(INCIDENT_RECORDS, true));
    runtime.shutdown_timeout(Duration::from_secs(10));
    result
}

#[test]
fn offline_recovery_converges() -> Result<(), BoxError> {
    let runtime = make_runtime()?;
    let result = runtime.block_on(recovery_converges(SEMANTIC_RECORDS, false));
    runtime.shutdown_timeout(Duration::from_secs(10));
    result
}

async fn recovery_converges(record_count: usize, assert_bound: bool) -> Result<(), BoxError> {
    use aruna::tasks::incoming::OutboxDrainer;
    use aruna_ops_identity::shard::recovery::{RecoveryError, RecoveryOutcome};

    let realm_id = RealmId([92u8; 32]);
    let outage = prepare_outage(realm_id, record_count).await?;
    let (status, cancelled, driver) = spawn_recovery(&outage.live, realm_id);
    wait_degraded(&status).await?;
    let degraded = status.snapshot();
    assert_eq!(degraded.last_error, Some(RecoveryError::PeerUnavailable));
    assert!(status.pass_total(RecoveryOutcome::Partial) > 0);
    let mut drainer = OutboxDrainer::new(drain_context(&outage.live));
    let bound = assert_bound.then_some(INCIDENT_LIMIT);
    assert_drain_bound(&outage, &mut drainer, bound).await?;
    finish_outage(outage, &mut drainer, &status, cancelled, driver).await
}

fn spawn_recovery(
    node: &TestNode,
    realm_id: RealmId,
) -> (
    aruna_ops_identity::shard::recovery::RecoveryStatus,
    tokio_util::sync::CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    use aruna_ops_identity::shard::recovery::{RecoveryStatus, RecoveryStop};
    use aruna_ops_work::node::recovery_run::{RecoveryConfig, RecoveryOperation};
    use tokio_util::sync::CancellationToken;

    let status = RecoveryStatus::new();
    let cancelled = CancellationToken::new();
    let config = RecoveryConfig {
        realm_id,
        node_id: node.net.node_id(),
        publish_full_usage: false,
    };
    let flag = cancelled.clone();
    let stop = RecoveryStop::new(move || flag.is_cancelled());
    let serving = node.context.node_and_realm().map(|(_, realm_id)| realm_id);
    let recovery = RecoveryOperation::new(config, serving, status.clone(), stop);
    let context = node.context.clone();
    let driver = tokio::spawn(async move {
        drive(recovery, &context).await.expect("recovery runs");
    });
    (status, cancelled, driver)
}

async fn prepare_outage(realm_id: RealmId, record_count: usize) -> Result<OutageFixture, BoxError> {
    use aruna_core::document::DocumentTarget;

    let IncidentFixture {
        nodes,
        secrets,
        config,
        target,
        placement,
    } = incident_fixture(realm_id).await?;
    let (group_id, document_id) = match &target {
        DocumentTarget::MetadataRegistry {
            group_id,
            document_id,
        } => (*group_id, *document_id),
        _ => return Err("incident target must be a metadata registry".into()),
    };
    let local = nodes[0].net.node_id();
    let holders: Vec<_> = nodes.iter().map(|node| node.net.node_id()).collect();
    let (live, dir_one, dir_two) = stop_peers(nodes).await?;
    let _ = live
        .context
        .task_handle
        .as_ref()
        .ok_or("the node has a task handle")?
        .shutdown(NO_PROGRESS_TIMEOUT)
        .await;
    let seeded = seed_outbox(
        &live,
        realm_id,
        local,
        &target,
        placement,
        &holders,
        record_count,
    )
    .await?;
    assert_eq!(seeded.len(), record_count);

    Ok(OutageFixture {
        live,
        dir_one,
        dir_two,
        secrets,
        config,
        target,
        placement,
        group_id,
        document_id,
        seeded,
    })
}

async fn assert_drain_bound(
    outage: &OutageFixture,
    drainer: &mut aruna::tasks::incoming::OutboxDrainer,
    expected_examined: Option<usize>,
) -> Result<(), BoxError> {
    let high_water = outbox_keys(&outage.live).await?;
    assert_eq!(high_water, outage.seeded);
    drainer.run_once().await;
    if let Some(expected_examined) = expected_examined {
        let (examined, cursor_parked) = drainer.rotation_progress();
        assert_eq!(examined, expected_examined);
        assert!(cursor_parked, "the first invocation must park its cursor");
    }
    assert_eq!(
        outbox_keys(&outage.live).await?,
        high_water,
        "a blocked rotation must not delete or reorder accepted work"
    );
    Ok(())
}

async fn finish_outage(
    outage: OutageFixture,
    drainer: &mut aruna::tasks::incoming::OutboxDrainer,
    status: &aruna_ops_identity::shard::recovery::RecoveryStatus,
    cancelled: tokio_util::sync::CancellationToken,
    driver: tokio::task::JoinHandle<()>,
) -> Result<(), BoxError> {
    use aruna_ops_identity::shard::recovery::{RecoveryOutcome, RecoveryState};

    let realm_id = outage.config.realm_id;
    let nodes = restore_peers(
        realm_id,
        &outage.secrets,
        outage.dir_one,
        outage.dir_two,
        outage.live,
        &outage.config,
    )
    .await?;
    let topic = outage.target.sync_topic_id(realm_id, &outage.placement);
    assert!(
        nodes[1].net.sync_topic_exists(topic).unwrap_or(false),
        "restored peer must retain the genesis"
    );
    // Each restored peer runs its own restore, as every configured node does.
    for peer in &nodes[1..] {
        aruna_runner::driver::drive(
            aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(
                peer.net.node_id(),
                realm_id,
            ),
            &peer.context,
        )
        .await
        .expect("shard topics restore");
        aruna_runner::driver::drive(
            aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(
                realm_id,
                peer.net.node_id(),
                true,
            ),
            &peer.context,
        )
        .await
        .unwrap_or_else(|_| {
            aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure()
        });
    }

    let expected_event = Ulid::from_parts(3, INCIDENT_METADATA_RECORDS as u128);
    wait_outbox(drainer, &nodes).await?;
    wait_registry(&nodes, outage.group_id, outage.document_id, expected_event).await?;
    wait_recovery(status).await?;
    assert_eq!(status.snapshot().topics_remaining, 0);
    assert_eq!(status.snapshot().state, RecoveryState::Converged);
    assert!(status.pass_total(RecoveryOutcome::Success) > 0);
    stop_driver(cancelled, driver).await?;

    shutdown_nodes(nodes).await;
    Ok(())
}

async fn stop_driver(
    cancelled: tokio_util::sync::CancellationToken,
    driver: tokio::task::JoinHandle<()>,
) -> Result<(), BoxError> {
    cancelled.cancel();
    tokio::time::timeout(NO_PROGRESS_TIMEOUT, driver)
        .await
        .map_err(|_| "recovery driver did not stop on cancellation")??;
    Ok(())
}

async fn incident_fixture(realm_id: RealmId) -> Result<IncidentFixture, BoxError> {
    let secrets = incident_secrets();
    let nodes = spawn_incident_nodes(realm_id, &secrets).await?;
    let strategy = incident_strategy();
    let config = incident_config(realm_id, &nodes, &strategy);
    write_config(&nodes, &realm_id, &config).await?;
    let (target, placement) = incident_target(&strategy)?;
    ensure_incident_topics(realm_id, &nodes, &strategy, &target, placement).await?;

    Ok(IncidentFixture {
        nodes,
        secrets,
        config,
        target,
        placement,
    })
}

fn incident_secrets() -> [iroh::SecretKey; 3] {
    [
        iroh::SecretKey::from_bytes(&[0xA1; 32]),
        iroh::SecretKey::from_bytes(&[0xB1; 32]),
        iroh::SecretKey::from_bytes(&[0xB2; 32]),
    ]
}

async fn spawn_incident_nodes(
    realm_id: RealmId,
    secrets: &[iroh::SecretKey; 3],
) -> Result<Vec<TestNode>, BoxError> {
    let mut nodes = Vec::with_capacity(3);
    for secret in secrets {
        let dir = tempfile::tempdir()?;
        let mut node = spawn_node_with(
            realm_id,
            Some(secret.clone()),
            dir.path().to_path_buf(),
            true,
        )
        .await?;
        node.temp_dir = Some(dir);
        nodes.push(node);
    }
    mesh(nodes[1..].iter().map(|node| &node.net)).await;
    assert_eq!(
        nodes.len(),
        3,
        "incident fixture must have three live nodes"
    );
    Ok(nodes)
}

fn incident_strategy() -> aruna_core::structs::placement::record::PlacementStrategy {
    aruna_core::structs::placement::record::PlacementStrategy {
        strategy_id: Ulid::from_bytes([6u8; 16]),
        name: "incident".to_string(),
        replica_count: None,
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: INCIDENT_SHARDS,
    }
}

fn incident_config(
    realm_id: RealmId,
    nodes: &[TestNode],
    strategy: &aruna_core::structs::placement::record::PlacementStrategy,
) -> RealmConfigDocument {
    use aruna_core::structs::placement::record::{
        DocumentClass, METADATA_HANDLE, PlacementBinding, PlacementScope,
    };
    use aruna_core::structured_id::PlacementHandle;

    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.default_strategy_id = Some(strategy.strategy_id);
    config.strategies = vec![strategy.clone()];
    config.placement_bindings = vec![PlacementBinding {
        handle: PlacementHandle::new(METADATA_HANDLE).expect("metadata handle is valid"),
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id: strategy.strategy_id,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    }];
    for node in nodes {
        config.ensure_node(node.net.node_id(), RealmNodeKind::Management);
    }
    config
}

fn incident_target(
    strategy: &aruna_core::structs::placement::record::PlacementStrategy,
) -> Result<
    (
        aruna_core::document::DocumentTarget,
        aruna_core::structs::placement::record::PlacementRef,
    ),
    BoxError,
> {
    use aruna_core::document::DocumentTarget;
    use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle};

    let placement = aruna_core::structs::placement::record::PlacementRef {
        strategy_id: strategy.strategy_id,
        shard: 5,
    };
    let document_id: Ulid = MetaResourceId::from_parts(
        2,
        PlacementHandle::new(aruna_core::structs::placement::record::METADATA_HANDLE)?,
        BucketId::new(5)?,
        2,
    )?
    .into();
    Ok((
        DocumentTarget::MetadataRegistry {
            group_id: Ulid::from_parts(1, 1),
            document_id,
        },
        placement,
    ))
}

async fn ensure_incident_topics(
    realm_id: RealmId,
    nodes: &[TestNode],
    strategy: &aruna_core::structs::placement::record::PlacementStrategy,
    target: &aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
) -> Result<(), BoxError> {
    let local = nodes[0].net.node_id();
    let peer_two = nodes[2].net.node_id();
    let topics: Vec<_> = (0..INCIDENT_SHARDS)
        .map(|shard| {
            aruna_core::document::shard_topic_id(
                realm_id,
                &aruna_core::structs::placement::record::PlacementRef {
                    strategy_id: strategy.strategy_id,
                    shard,
                },
            )
        })
        .collect();
    nodes[1]
        .net
        .ensure_sync_topics(&topics, vec![local, peer_two])
        .await?;
    let topic = target.sync_topic_id(realm_id, &placement);
    assert!(
        nodes[1].net.sync_topic_exists(topic).unwrap_or(false),
        "one peer must hold the recovery fixture genesis"
    );
    assert!(
        !nodes[0].net.sync_topic_exists(topic).unwrap_or(true),
        "the live node must start without the shard genesis"
    );
    Ok(())
}

async fn stop_peers(mut nodes: Vec<TestNode>) -> Result<(TestNode, TempDir, TempDir), BoxError> {
    let live = nodes.remove(0);
    let mut offline_one = nodes.remove(0);
    let mut offline_two = nodes.remove(0);
    let dir_one = offline_one
        .temp_dir
        .take()
        .ok_or("offline peer directory missing")?;
    let dir_two = offline_two
        .temp_dir
        .take()
        .ok_or("offline peer directory missing")?;
    stop_node(&offline_one).await;
    stop_node(&offline_two).await;
    let storage_one = offline_one.context.storage_handle.clone();
    let storage_two = offline_two.context.storage_handle.clone();
    drop(offline_one);
    drop(offline_two);
    wait_storage_released(storage_one).await?;
    wait_storage_released(storage_two).await?;
    Ok((live, dir_one, dir_two))
}

async fn seed_outbox(
    node: &TestNode,
    realm_id: RealmId,
    local: aruna_core::id::NodeId,
    target: &aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
    holders: &[aruna_core::id::NodeId],
    record_count: usize,
) -> Result<Vec<Vec<u8>>, BoxError> {
    for chunk_start in (0..record_count).step_by(1_024) {
        let mut writes = Vec::with_capacity(1_024);
        for index in chunk_start..(chunk_start + 1_024).min(record_count) {
            let record = incident_record(realm_id, local, target, placement, holders, index)?;
            writes.push(aruna_ops_identity::sync::outbox::record::outbox_write_entry(&record)?);
        }
        match node
            .context
            .storage_handle
            .send_effect(Effect::Storage(StorageEffect::BatchWrite {
                writes,
                txn_id: None,
            }))
            .await
        {
            Event::Storage(StorageEvent::BatchWriteResult { .. }) => {}
            other => return Err(format!("unexpected outbox batch write: {other:?}").into()),
        }
    }
    let final_index = INCIDENT_METADATA_RECORDS
        .checked_sub(1)
        .ok_or("incident metadata chain must contain one record")?;
    write_registry(
        node,
        incident_registry(realm_id, target, placement, holders, final_index)?,
    )
    .await?;
    outbox_keys(node).await
}

fn incident_record(
    realm_id: RealmId,
    local: aruna_core::id::NodeId,
    target: &aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
    holders: &[aruna_core::id::NodeId],
    index: usize,
) -> Result<aruna_core::document::DocumentOutboxRecord, BoxError> {
    use aruna_core::document::{
        DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision,
    };
    if index >= INCIDENT_METADATA_RECORDS {
        return incident_delete(local, placement, holders, index);
    }
    let event_id = Ulid::from_parts(3, (index + 1) as u128);
    let base = (index > 0).then(|| DocumentSyncRevision {
        generation: index as u64,
        event_id: Ulid::from_parts(3, index as u128),
        actor: local,
        updated_at_ms: index as u64,
    });
    let change = DocumentChange {
        base,
        current: DocumentSyncRevision {
            generation: (index + 1) as u64,
            event_id,
            actor: local,
            updated_at_ms: (index + 1) as u64,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    };
    let registry = incident_registry(realm_id, target, placement, holders, index)?;
    Ok(
        aruna_ops_identity::sync::outbox::record::new_identified_record(
            Ulid::from_parts(1, index as u128),
            local,
            target.clone(),
            holders.to_vec(),
            DocumentOutboxEvent::Upsert {
                bytes: postcard::to_allocvec(&registry)?,
                change,
            },
            aruna_core::structs::placement::record::PlacementRef::NIL,
            false,
        ),
    )
}

fn incident_delete(
    local: aruna_core::id::NodeId,
    placement: aruna_core::structs::placement::record::PlacementRef,
    holders: &[aruna_core::id::NodeId],
    index: usize,
) -> Result<aruna_core::document::DocumentOutboxRecord, BoxError> {
    use aruna_core::document::{
        DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision,
        DocumentTarget,
    };
    let event_id = Ulid::from_parts(3, (index + 1) as u128);
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id,
            actor: local,
            updated_at_ms: (index + 1) as u64,
        },
        kind: DocumentChangeKind::Delete,
        placement,
    };
    let target = DocumentTarget::MetadataGraphLifecycle {
        graph_iri: format!("https://aruna.example/incident/graph/{index}"),
    };
    Ok(
        aruna_ops_identity::sync::outbox::record::new_identified_record(
            Ulid::from_parts(1, index as u128),
            local,
            target,
            holders.to_vec(),
            DocumentOutboxEvent::Delete { change },
            aruna_core::structs::placement::record::PlacementRef::NIL,
            false,
        ),
    )
}

fn incident_registry(
    realm_id: RealmId,
    target: &aruna_core::document::DocumentTarget,
    placement: aruna_core::structs::placement::record::PlacementRef,
    holders: &[aruna_core::id::NodeId],
    index: usize,
) -> Result<aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord, BoxError> {
    use aruna_core::document::DocumentTarget;
    use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;

    let (group_id, document_id) = match target {
        DocumentTarget::MetadataRegistry {
            group_id,
            document_id,
        } => (*group_id, *document_id),
        _ => return Err("incident target must be a metadata registry".into()),
    };
    let event_id = Ulid::from_parts(3, (index + 1) as u128);
    Ok(MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: "datasets/incident".to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            "datasets/incident",
            document_id,
        ),
        placement,
        holder_node_ids: holders.to_vec(),
        created_at_ms: 1,
        updated_at_ms: (index + 1) as u64,
        establishing_event_id: Ulid::from_parts(3, 1),
        last_event_id: event_id,
    })
}

async fn write_registry(
    node: &TestNode,
    registry: aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord,
) -> Result<(), BoxError> {
    let event = node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Write {
            key_space: aruna_core::keyspaces::METADATA_INDEX_KEYSPACE.to_string(),
            key: aruna_core::storage_entries::metadata_registry_key(
                registry.group_id,
                registry.document_id,
            ),
            value: postcard::to_allocvec(&registry)?.into(),
            txn_id: None,
        }))
        .await;
    match event {
        Event::Storage(StorageEvent::WriteResult { .. }) => Ok(()),
        other => Err(format!("unexpected registry write event: {other:?}").into()),
    }
}

async fn wait_degraded(
    status: &aruna_ops_identity::shard::recovery::RecoveryStatus,
) -> Result<(), BoxError> {
    use aruna_ops_identity::shard::recovery::{RecoveryOutcome, RecoveryState};

    wait_for_convergence("recovery did not report degraded", || async {
        let snapshot = status.snapshot();
        Ok::<usize, BoxError>(usize::from(
            snapshot.state != RecoveryState::Degraded
                || status.pass_total(RecoveryOutcome::Partial) == 0,
        ))
    })
    .await
}

fn drain_context(node: &TestNode) -> Arc<DriverContext> {
    Arc::new(DriverContext {
        storage_handle: node.context.storage_handle.clone(),
        net_handle: node.context.net_handle.clone(),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    })
}

async fn restore_peers(
    realm_id: RealmId,
    secrets: &[iroh::SecretKey; 3],
    dir_one: TempDir,
    dir_two: TempDir,
    live: TestNode,
    config: &RealmConfigDocument,
) -> Result<Vec<TestNode>, BoxError> {
    let path_one = dir_one.path().to_path_buf();
    let mut peer_one = respawn_with_retry(realm_id, secrets[1].clone(), &path_one, true).await?;
    peer_one.temp_dir = Some(dir_one);
    let path_two = dir_two.path().to_path_buf();
    let mut peer_two = respawn_with_retry(realm_id, secrets[2].clone(), &path_two, true).await?;
    peer_two.temp_dir = Some(dir_two);
    let nodes = vec![live, peer_one, peer_two];
    mesh(nodes.iter().map(|node| &node.net)).await;
    write_config(&nodes, &realm_id, config).await?;
    Ok(nodes)
}

async fn wait_outbox(
    drainer: &mut aruna::tasks::incoming::OutboxDrainer,
    nodes: &[TestNode],
) -> Result<(), BoxError> {
    wait_drained(
        &nodes[0],
        Some(drainer),
        "outbox did not drain without progress",
    )
    .await
}

async fn wait_auto_outbox(node: &TestNode) -> Result<(), BoxError> {
    wait_drained(node, None, "automatic outbox drain made no progress").await
}

/// Waits until the outbox of `node` is empty, running `drainer` before each look when given.
/// Fails only when a whole window passes without the outbox ends changing.
async fn wait_drained(
    node: &TestNode,
    drainer: Option<&mut aruna::tasks::incoming::OutboxDrainer>,
    stalled: &str,
) -> Result<(), BoxError> {
    let wait_cap = HANG_CAP.saturating_mul(3);
    // One drainer runs one invocation at a time.
    let drainer = drainer.map(tokio::sync::Mutex::new);
    let drainer = drainer.as_ref();
    let first = outbox_snapshot(node).await?;
    let previous = &std::sync::Mutex::new(first);
    loop {
        if *previous.lock().unwrap() == (None, None) {
            return Ok(());
        }
        let seen = poll_until(wait_cap, move || async move {
            if let Some(drainer) = drainer {
                let mut drainer = drainer.lock().await;
                let run = tokio::time::timeout(wait_cap, drainer.run_once()).await;
                if run.is_err() {
                    return Some(Err("outbox drain invocation stalled".to_string()));
                }
            }
            let current = match outbox_snapshot(node).await {
                Ok(current) => current,
                Err(error) => return Some(Err(error.to_string())),
            };
            let mut previous = previous.lock().unwrap();
            if current == *previous {
                return None;
            }
            *previous = current;
            Some(Ok(()))
        })
        .await;
        match seen {
            Some(Ok(())) => {}
            Some(Err(error)) => return Err(error.into()),
            None => {
                let last = previous.lock().unwrap().clone();
                return Err(format!("{stalled} (first: {:?}, last: {:?})", last.0, last.1).into());
            }
        }
    }
}

/// Reads only raw queue endpoints so the watchdog does not decode the full outbox.
async fn outbox_snapshot(node: &TestNode) -> Result<(Option<Vec<u8>>, Option<Vec<u8>>), BoxError> {
    let key_space = aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE.to_string();
    let first = match node
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: key_space.clone(),
            prefix: None,
            start: None,
            limit: 1,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => {
            values.into_iter().next().map(|(key, _)| key.to_vec())
        }
        Event::Storage(StorageEvent::Error { error }) => return Err(error.to_string().into()),
        other => return Err(format!("unexpected outbox head event: {other:?}").into()),
    };
    let last = match node
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Last {
            key_space,
            prefix: None,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => {
            values.into_iter().next().map(|(key, _)| key.to_vec())
        }
        Event::Storage(StorageEvent::Error { error }) => return Err(error.to_string().into()),
        other => return Err(format!("unexpected outbox tail event: {other:?}").into()),
    };
    Ok((first, last))
}

async fn wait_registry(
    nodes: &[TestNode],
    group_id: GroupId,
    document_id: Ulid,
    expected_event: Ulid,
) -> Result<(), BoxError> {
    wait_for_convergence("registry did not converge", || async {
        let mut pending = 0;
        for node in nodes {
            match read_registry(node, group_id, document_id).await? {
                Some(record) if record.last_event_id == expected_event => {}
                _ => pending += 1,
            }
        }
        Ok::<usize, BoxError>(pending)
    })
    .await
}

async fn wait_recovery(
    status: &aruna_ops_identity::shard::recovery::RecoveryStatus,
) -> Result<(), BoxError> {
    use aruna_ops_identity::shard::recovery::RecoveryState;

    wait_for_convergence("recovery did not converge", || async {
        Ok::<usize, BoxError>(usize::from(
            status.snapshot().state != RecoveryState::Converged,
        ))
    })
    .await
}

async fn read_registry(
    node: &TestNode,
    group_id: Ulid,
    document_id: Ulid,
) -> Result<Option<aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord>, BoxError>
{
    match node
        .context
        .storage_handle
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: aruna_core::keyspaces::METADATA_INDEX_KEYSPACE.to_string(),
            key: aruna_core::storage_entries::metadata_registry_key(group_id, document_id),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value
            .map(|bytes| postcard::from_bytes(&bytes))
            .transpose()
            .map_err(Into::into),
        other => Err(format!("unexpected registry read event: {other:?}").into()),
    }
}

async fn outbox_keys(node: &TestNode) -> Result<Vec<Vec<u8>>, BoxError> {
    let mut keys = Vec::new();
    let mut start: Option<Vec<u8>> = None;
    loop {
        let batch = aruna_test_harness::documents::read_outbox_records(
            &node.context.storage_handle,
            &[],
            start.take(),
            1_024,
        )
        .await?;
        keys.extend(batch.records.iter().map(|(key, _)| key.clone()));
        if !batch.has_more {
            return Ok(keys);
        }
        start = batch.next_start_after;
    }
}

/// The restart scenario writes scaffold documents only.
fn restart_payload(_label: &str, _writer: usize, index: usize, _id: Ulid) -> CreateDocumentPayload {
    CreateDocumentPayload::Scaffold {
        name: format!("Restart Dataset {index}"),
        description: "Restart traffic document".to_string(),
        date_published: "2026-07-07".to_string(),
        license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
    }
}
