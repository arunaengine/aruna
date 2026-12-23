//! Tests that covers name every shard once, stay small and fall back to other holders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::placement::pure_tests::cut_over;
use crate::placement::shard_subject_bytes;
use crate::structs::identity::realm::{RealmId, RealmNodeKind};
use crate::structs::placement::record::{PlacementBinding, PlacementOverride};
use crate::structured_id::PlacementHandle;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm(nodes: u8) -> RealmConfigDocument {
    let mut config =
        RealmConfigDocument::default_for_realm(RealmId::from_bytes([3; 32]), Vec::new());
    config.seed_default_placement();
    for seed in 1..=nodes {
        config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    config
}

fn asked(cover: &ShardCover) -> Vec<NodeId> {
    cover.nodes.iter().map(|(node_id, _)| *node_id).collect()
}

#[test]
fn covers_shards_once() {
    for nodes in [1, 3, 6, 12, 40] {
        let config = realm(nodes);
        let shards = metadata_shards(&config, None);
        assert_eq!(shards.len(), 64);
        let holders = ShardHolders::new(&config, &shards);
        let cover = holders.cover(&shards, node(1), &[], b"request");
        assert!(cover.missing.is_empty());
        let mut seen = ShardSet::default();
        for (node_id, taken) in &cover.nodes {
            for placement in taken.iter() {
                assert!(holds_placement(&config, &placement, *node_id));
                assert!(!seen.contains(&placement), "{placement:?} is asked twice");
                seen.insert(placement);
            }
        }
        assert_eq!(seen, shards);
        assert!(asked(&cover).contains(&node(1)));
        // With three copies three nodes hold everything, and more nodes are never all needed.
        match nodes {
            1 | 3 => assert_eq!(cover.nodes.len(), 1),
            _ => assert!(cover.nodes.len() < usize::from(nodes)),
        }
    }
}

#[test]
fn fails_over_holders() {
    let config = realm(6);
    let shards = metadata_shards(&config, None);
    let mut holders = ShardHolders::new(&config, &shards);
    let first = holders.cover(&shards, node(1), &[], b"request");
    let (failed, open) = first.nodes[1].clone();
    assert!(holders.spare(&first));
    holders.exclude(failed, &open);
    let second = holders.cover(&open, node(1), &[], b"request");
    assert!(second.missing.is_empty());
    assert!(!asked(&second).contains(&failed));

    // Without a holder left the shards are missing, never silently dropped.
    for seed in 1..=6 {
        holders.exclude(node(seed), &open);
    }
    let last = holders.cover(&open, node(1), &[], b"request");
    assert!(last.nodes.is_empty() && !holders.spare(&last));
    assert_eq!(last.missing, open);
}

#[test]
fn doubtful_nodes_last() {
    let config = realm(6);
    let shards = metadata_shards(&config, None);
    let holders = ShardHolders::new(&config, &shards);
    let doubtful = [node(2), node(3)];
    let cover = holders.cover(&shards, node(1), &doubtful, b"request");
    assert!(cover.missing.is_empty());
    for (node_id, taken) in &cover.nodes {
        if doubtful.contains(node_id) {
            assert!(taken.iter().all(|placement| {
                (4..=6).all(|seed| !holds_placement(&config, &placement, node(seed)))
            }));
        }
    }
}

#[test]
fn group_binding_scopes() {
    let mut config = realm(3);
    let (own, other) = (GroupId::from_bytes([1; 16]), GroupId::from_bytes([2; 16]));
    let mut strategy = config.strategies[0].clone();
    strategy.strategy_id = Ulid::from_bytes([9; 16]);
    strategy.shard_count = 4;
    config.strategies.push(strategy.clone());
    config.placement_bindings.push(PlacementBinding {
        handle: PlacementHandle::new(77).expect("handle"),
        scope: PlacementScope::Group(own),
        document_class: DocumentClass::Metadata,
        strategy_id: strategy.strategy_id,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    assert_eq!(metadata_shards(&config, None).len(), 68);
    assert_eq!(metadata_shards(&config, Some(own)).len(), 68);
    assert_eq!(metadata_shards(&config, Some(other)).len(), 64);
}

// After a cutover the new holder and the one it replaced both answer, a target before it not.
#[test]
fn departing_holder_serves() {
    let (mut config, placement) = cut_over(&[1, 2], &[2, 3]);
    config.placement_overrides.push(PlacementOverride {
        subject: shard_subject_bytes(&placement),
        strategy_id: None,
        pinned: Vec::new(),
        excluded: vec![node(1), node(4)],
    });
    let shards: ShardSet = [placement].into_iter().collect();
    let nodes = ShardHolders::new(&config, &shards).nodes();
    for seed in [1, 2, 3] {
        assert!(serves_shard(&config, &placement, node(seed)), "node {seed}");
        assert!(nodes.contains(&node(seed)), "node {seed}");
    }
    assert!(!serves_shard(&config, &placement, node(4)));
    let (served, refused) = shards.clone().split_served(&config, node(4));
    assert!(served.is_empty());
    assert_eq!(refused, shards);
}
