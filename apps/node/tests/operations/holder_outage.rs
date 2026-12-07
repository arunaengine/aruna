//! Tests two full turnovers with grace after one old holder becomes unreachable (#264).
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::topology;

use aruna_core::document::shard_topic_id;
use aruna_core::id::NodeId;
use aruna_core::placement::retained_departing_holder;
use aruna_core::placement::transition::preview_transition;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::TransitionLimits;
use aruna_core::structured_id::StructuredId;
use aruna_ops_data::metadata::create_document::mint_local_document;
use aruna_ops_identity::realm::mutate_placement::RealmPlacementMutation;
use irokle::net::IrohRuntimeConfig;
use irokle::storage::Storage;
use std::time::Duration;
use ulid::Ulid;

use crate::topology::{document_present, read_realm_config, stop_node};
use topology::{TestNode, TestResult, Topology, wait_until};

const MANAGEMENT_NODES: usize = 6;
const USER_NODES: usize = 0;
const REPLICATION_FACTOR: u32 = 2;
const SHARD_COUNT: u32 = 2;
/// Nonzero, so a departing holder leaves only after its grace and its drain report. The
/// stopped holder never sees a cutover to drain: the held-back target proves only after it stops.
const GRACE_MS: u64 = 2_000;
/// A dial to the stopped holder fails after this, not the 30 second default of
/// `DOCUMENT_SYNC_CONNECT_TIMEOUT_SECS`, so each sync round that tries it stays short.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

#[tokio::test]
async fn outage_turnover_bounded() -> TestResult<()> {
    let sync = IrohRuntimeConfig {
        connect_timeout: CONNECT_TIMEOUT,
        ..IrohRuntimeConfig::default()
    };
    let mut realm = Topology::spawn_with_sync(
        MANAGEMENT_NODES,
        USER_NODES,
        REPLICATION_FACTOR,
        SHARD_COUNT,
        Some(sync),
    )
    .await?;
    let group_id = realm.seed_group().await?;

    let path = "datasets/outage";
    let origin = realm.leading_node(group_id, path);
    let document_id = mint_local_document(
        &realm.config,
        &realm.actor(origin),
        group_id,
        path,
        &mut crate::fresh_ids(),
        aruna_core::time::unix_timestamp_millis(),
    )?
    .as_ulid();
    let placement = realm
        .create_document(origin, group_id, document_id, path, "outage fixture")
        .await?;
    let first = realm.assert_holder(origin.node_id(), &placement);
    for holder in &first {
        let node = realm.find(*holder);
        wait_until("document reaches holder", *holder, || {
            document_present(node, group_id, document_id)
        })
        .await?;
    }
    let topic = shard_topic_id(realm.realm_id, &placement);
    let genesis = topic_genesis(realm.find(first[0]), topic).expect("the holders share a genesis");

    // Hold one new target's placement reconciler until both old holders fence and one stops
    // for good, so cutover cannot finish while both old holders are still reachable.
    let bucket = placement.shard;
    let anchor = realm.node(0).node_id();
    let (epoch, second) = prepare_turnover(&mut realm, &placement, &first).await?;
    let held = *second
        .iter()
        .find(|holder| **holder != anchor)
        .expect("two targets include one besides node zero");
    realm.hold_tasks(held).await;
    let first_id = begin_turnover(&mut realm, &placement, epoch).await?;
    let fenced = first.clone();
    realm
        .await_reconciled_except("every old holder fences", held, move |config| {
            config
                .transition(&first_id)
                .is_some_and(|record| record.barrier_established(bucket, &fenced))
        })
        .await?;
    let active = (realm.config.transition(&first_id)).expect("the first transition is active");
    assert!(
        active.completion(bucket).is_none(),
        "held-back target must keep the bucket from cutting over early"
    );
    let dead = *first
        .iter()
        .find(|holder| **holder != anchor)
        .expect("two holders include one besides node zero");
    let live = *first
        .iter()
        .find(|holder| **holder != dead)
        .expect("two holders include a live one");
    let index = (realm.nodes.iter())
        .position(|node| node.node_id() == dead)
        .expect("the dead holder is a fixture node");
    let dead_node = realm.nodes.remove(index);
    stop_node(&dead_node).await;
    for node in &realm.nodes {
        let config = read_realm_config(node, realm.realm_id).await?;
        let still_open = config
            .transition(&first_id)
            .expect("the first transition stays live");
        assert!(
            still_open.completion(bucket).is_none(),
            "node {} must still await the held-back target proof when one old holder stops",
            node.node_id()
        );
    }
    realm.resume_tasks(held).await;

    // The live old holder serves the fenced history, so the bucket cuts over without force.
    realm.await_transition(first_id).await?;
    assert_eq!(realm.holders(&placement), second);
    let record = (realm.config.transition(&first_id)).expect("the dead holder keeps the record");
    assert!(
        !record.drain_reported(bucket, dead),
        "the holder stopped inside its grace"
    );
    for member in realm.members(&placement) {
        assert!(
            first.contains(&member) || second.contains(&member),
            "member {member} is outside the first transition's sets"
        );
    }

    // Past its grace the live holder reports drained and leaves. The dead one never
    // reports, so it stays a retained publisher and keeps the record alive.
    realm
        .await_reconciled("the live old holder drains", move |config| {
            config
                .transition(&first_id)
                .is_some_and(|record| record.drain_reported(bucket, live))
        })
        .await?;
    assert!(retained_departing_holder(&realm.config, &placement, dead));
    assert_eq!(sorted(realm.members(&placement)), joined(&second, dead));
    assert_topic_members(&realm, &second, topic, &joined(&second, dead)).await?;

    // The second turnover moves on to the last two nodes. Its departing holders
    // drain and leave; only the dead holder from the first one stays retained.
    let (second_epoch, third) = prepare_turnover(&mut realm, &placement, &second).await?;
    let second_id = begin_turnover(&mut realm, &placement, second_epoch).await?;
    realm.await_transition(second_id).await?;
    assert_eq!(realm.holders(&placement), third);
    for member in realm.members(&placement) {
        assert!(
            member == dead || second.contains(&member) || third.contains(&member),
            "member {member} is outside the named sets"
        );
    }
    let departing = second.clone();
    realm
        .await_reconciled("the second old holders drain", move |config| {
            config.transition(&second_id).is_none_or(|record| {
                (departing.iter()).all(|holder| record.drain_reported(bucket, *holder))
            })
        })
        .await?;
    assert_eq!(sorted(realm.members(&placement)), joined(&third, dead));
    assert_topic_members(&realm, &third, topic, &joined(&third, dead)).await?;
    assert!(realm.config.transition(&first_id).is_some());

    // One topic and one history: the last holders serve the document on the first genesis.
    assert_eq!(shard_topic_id(realm.realm_id, &placement), topic);
    for holder in &third {
        let node = realm.find(*holder);
        wait_until("document survives both turnovers", *holder, || {
            document_present(node, group_id, document_id)
        })
        .await?;
        assert_eq!(topic_genesis(node, topic), Some(genesis));
    }

    realm.shutdown().await;
    drop(dead_node);
    Ok(())
}

/// Marks `fill` full, publishes the map and previews the disjoint target set.
async fn prepare_turnover(
    realm: &mut Topology,
    placement: &PlacementRef,
    fill: &[NodeId],
) -> TestResult<(u64, Vec<NodeId>)> {
    for node_id in fill {
        let mut entry = (realm.config.placement_entry(*node_id).cloned())
            .expect("every management node is mapped");
        entry.full = true;
        realm
            .mutate(0, RealmPlacementMutation::UpsertNode(entry))
            .await?;
    }
    let epoch = realm.publish_map(0).await?;
    let preview = preview_transition(
        &realm.config,
        placement.strategy_id,
        &[placement.shard],
        epoch,
    )?
    .pop()
    .expect("the preview covers the requested bucket");
    assert!(preview.disjoint, "the fixture must swap every holder");
    assert_eq!(preview.new_holders.len(), REPLICATION_FACTOR as usize);
    Ok((epoch, preview.new_holders))
}

/// Starts a transition of `placement` onto `epoch` with a nonzero grace.
async fn begin_turnover(
    realm: &mut Topology,
    placement: &PlacementRef,
    epoch: u64,
) -> TestResult<Ulid> {
    realm
        .start_transition(
            0,
            placement.strategy_id,
            vec![placement.shard],
            epoch,
            TransitionLimits {
                max_incomplete_buckets: 1,
                grace_ms: GRACE_MS,
            },
        )
        .await
}

fn topic_genesis(node: &TestNode, topic: irokle::TopicId) -> Option<irokle::OpId> {
    (node.net.document_sync_node().storage().topic_state(&topic))
        .expect("topic state reads")
        .map(|state| state.genesis)
}

fn actual_members(node: &TestNode, topic: irokle::TopicId) -> Option<Vec<[u8; 32]>> {
    let state = (node.net.document_sync_node().storage().topic_state(&topic))
        .expect("topic state reads")?;
    let mut members: Vec<[u8; 32]> = state.members.iter().map(|peer| *peer.as_bytes()).collect();
    members.sort_unstable();
    Some(members)
}

async fn assert_topic_members(
    realm: &Topology,
    holders: &[NodeId],
    topic: irokle::TopicId,
    expected: &[NodeId],
) -> TestResult<()> {
    let mut want: Vec<[u8; 32]> = expected.iter().map(|node| *node.as_bytes()).collect();
    want.sort_unstable();
    for holder in holders {
        let node = realm.find(*holder);
        wait_until("shard topic removes drained peers", *holder, || async {
            if actual_members(node, topic).as_ref() == Some(&want) {
                return true;
            }
            realm.reconcile_once().await;
            actual_members(node, topic).as_ref() == Some(&want)
        })
        .await?;
    }
    Ok(())
}

fn sorted(mut nodes: Vec<NodeId>) -> Vec<NodeId> {
    nodes.sort_by_key(|node_id| *node_id.as_bytes());
    nodes
}

fn joined(holders: &[NodeId], retained: NodeId) -> Vec<NodeId> {
    let mut nodes = holders.to_vec();
    nodes.push(retained);
    sorted(nodes)
}
