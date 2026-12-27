//! Tests that a restored node serves only after it compared its data with the other nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::IoError;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::SHARD_VERIFICATION_KEYSPACE;
use aruna_core::node::state::hold_row;
use aruna_ops_work::node::start_hold::{StartGap, StartHoldOperation};
use aruna_runner::driver::drive;
use aruna_runner::testing::{scan_prefix, write_entries};

use crate::topology::{TestNode, TestResult, Topology, wait_until};

const NODES: usize = 4;
const COPIES: u32 = 3;

/// Leaves the marks of a restore on `node`: its start is held, and no shard counts as compared.
async fn mark_restored(node: &TestNode) {
    let storage = &node.context.storage_handle;
    let compared = scan_prefix(storage, SHARD_VERIFICATION_KEYSPACE, &[]).await;
    let compared = compared.into_iter();
    let deletes = compared.map(|(key, _)| (SHARD_VERIFICATION_KEYSPACE, key));
    let forget = StorageEffect::BatchDelete {
        deletes: deletes.collect(),
        txn_id: None,
    };
    let forgotten = storage.send_storage_effect(forget).await;
    assert!(!matches!(
        forgotten,
        Event::Storage(StorageEvent::Error { .. })
    ));
    let (space, key) = hold_row();
    write_entries(storage, vec![(space, key, vec![1].into())]).await;
}

async fn is_held(node: &TestNode) -> bool {
    let (space, key) = hold_row();
    let rows = scan_prefix(&node.context.storage_handle, space, &key).await;
    !rows.is_empty()
}

/// One try of the start of `node`: what it lacks, or nothing if it may serve.
async fn try_start(realm: &Topology, node: &TestNode) -> Result<Option<StartGap>, IoError> {
    let start = StartHoldOperation::new(node.node_id(), realm.realm_id, 0);
    drive(start, node.context.as_ref()).await
}

// It compares every shard with another holder and then serves, also after its next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_node_opens() -> TestResult<()> {
    let realm = Topology::spawn_sharded(NODES, 0, COPIES, 64).await?;
    realm.seed_group().await?;
    let node = realm.node(1);
    assert_eq!(try_start(&realm, node).await, Ok(None));

    mark_restored(node).await;
    wait_until("the restored node may serve", node.node_id(), || async {
        try_start(&realm, node).await == Ok(None)
    })
    .await?;
    assert!(!is_held(node).await);
    let compared = scan_prefix(
        &node.context.storage_handle,
        SHARD_VERIFICATION_KEYSPACE,
        &[],
    );
    let node_id = node.node_id();
    let holders = realm.holder_map();
    let held = holders.values().filter(|nodes| nodes.contains(&node_id));
    assert_eq!(compared.await.len(), held.count());
    assert_eq!(try_start(&realm, node).await, Ok(None));
    realm.shutdown().await;
    Ok(())
}
