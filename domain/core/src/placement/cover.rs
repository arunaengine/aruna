//! Names the shards a metadata request needs and picks few nodes that together hold them all.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::selector::peer_rank;
use super::{holds_placement, retained_departing_holder, strategy_holders};
use crate::id::NodeId;
use crate::structs::identity::realm::RealmConfigDocument;
use crate::structs::placement::record::{DocumentClass, PlacementRef, PlacementScope};
use crate::structured_id::MetaResourceId;
use crate::types::GroupId;

/// A set of shards, grouped by strategy.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSet(BTreeMap<Ulid, BTreeSet<u32>>);

impl ShardSet {
    pub fn contains(&self, placement: &PlacementRef) -> bool {
        (self.0.get(&placement.strategy_id)).is_some_and(|shards| shards.contains(&placement.shard))
    }

    pub fn insert(&mut self, placement: PlacementRef) {
        let shards = self.0.entry(placement.strategy_id).or_default();
        shards.insert(placement.shard);
    }

    /// Takes `shards` out of the set, except those of `kept`.
    pub fn remove(&mut self, shards: &ShardSet, kept: &ShardSet) {
        for placement in shards.iter().filter(|shard| !kept.contains(shard)) {
            if let Some(open) = self.0.get_mut(&placement.strategy_id) {
                open.remove(&placement.shard);
            }
        }
    }

    pub fn merge(&mut self, other: ShardSet) {
        other.iter().for_each(|shard| self.insert(shard));
    }

    pub fn is_empty(&self) -> bool {
        self.0.values().all(BTreeSet::is_empty)
    }

    pub fn len(&self) -> usize {
        self.0.values().map(BTreeSet::len).sum()
    }

    pub fn iter(&self) -> impl Iterator<Item = PlacementRef> + '_ {
        self.0.iter().flat_map(|(strategy_id, shards)| {
            shards.iter().map(|shard| PlacementRef {
                strategy_id: *strategy_id,
                shard: *shard,
            })
        })
    }

    /// Splits off the shards `node_id` does not serve by `config`.
    pub fn split_served(self, config: &RealmConfigDocument, node_id: NodeId) -> (Self, Self) {
        let (served, refused): (Vec<_>, Vec<_>) =
            (self.iter()).partition(|placement| serves_shard(config, placement, node_id));
        (served.into_iter().collect(), refused.into_iter().collect())
    }
}

impl FromIterator<PlacementRef> for ShardSet {
    fn from_iter<I: IntoIterator<Item = PlacementRef>>(placements: I) -> Self {
        let mut set = Self::default();
        placements.into_iter().for_each(|shard| set.insert(shard));
        set
    }
}

/// Whether `node_id` answers reads for `placement`: a holder, or one a cutover replaced that
/// still receives its changes. A target of an unfinished move may lack documents.
pub fn serves_shard(
    config: &RealmConfigDocument,
    placement: &PlacementRef,
    node_id: NodeId,
) -> bool {
    holds_placement(config, placement, node_id)
        || retained_departing_holder(config, placement, node_id)
}

/// The shard the id of a metadata document names, or `None` for an id this config cannot place.
pub fn document_shard(config: &RealmConfigDocument, document_id: Ulid) -> Option<PlacementRef> {
    let id = MetaResourceId::from_bytes(document_id.to_bytes()).ok()?;
    let shard_count = |strategy_id| {
        let strategy = config.strategy(&strategy_id)?;
        u16::try_from(strategy.shard_count).ok()
    };
    let resolved = (config.binding_directory().resolve_id(&id, shard_count)).ok()?;
    (resolved.document_class == DocumentClass::Metadata).then(|| PlacementRef {
        strategy_id: resolved.strategy_id,
        shard: u32::from(resolved.bucket.get()),
    })
}

/// Every shard a metadata document may live in, or with `group_id` a document of that group:
/// those of the strategies the append-only id bindings name.
pub fn metadata_shards(config: &RealmConfigDocument, group_id: Option<GroupId>) -> ShardSet {
    let bound = (config.placement_bindings.iter())
        .filter(|binding| binding.document_class == DocumentClass::Metadata)
        .filter(|binding| match binding.scope {
            PlacementScope::Realm(realm_id) => realm_id == config.realm_id,
            PlacementScope::Group(scope) => group_id.is_none_or(|group_id| group_id == scope),
        })
        .map(|binding| binding.strategy_id)
        .collect::<BTreeSet<_>>();
    (bound.into_iter())
        .filter_map(|strategy_id| config.strategy(&strategy_id))
        .flat_map(|strategy| {
            (0..strategy.shard_count).map(|shard| PlacementRef {
                strategy_id: strategy.strategy_id,
                shard,
            })
        })
        .collect()
}

/// The nodes to ask with the shards each answers for, and the shards no node is left for.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShardCover {
    pub nodes: Vec<(NodeId, ShardSet)>,
    pub missing: ShardSet,
}

/// The nodes a request may ask for each of its shards.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShardHolders {
    holders: Vec<(PlacementRef, Vec<NodeId>)>,
}

impl ShardHolders {
    /// The nodes serving each of `shards`: its holders, then those a cutover replaced. A shard
    /// that resolves to no holder keeps none.
    pub fn new(config: &RealmConfigDocument, shards: &ShardSet) -> Self {
        let mut resolved = (config.strategies.iter())
            .filter(|strategy| shards.0.contains_key(&strategy.strategy_id))
            .flat_map(|strategy| strategy_holders(config, strategy))
            .map(|(placement, nodes)| ((placement.strategy_id, placement.shard), nodes))
            .collect::<BTreeMap<_, _>>();
        let holders = (shards.iter())
            .map(|placement| {
                let key = (placement.strategy_id, placement.shard);
                let mut nodes = resolved.remove(&key).unwrap_or_default();
                for transition in &config.placement_transitions {
                    for node_id in transition.departing_holders(placement.shard) {
                        if !nodes.contains(&node_id)
                            && retained_departing_holder(config, &placement, node_id)
                        {
                            nodes.push(node_id);
                        }
                    }
                }
                (placement, nodes)
            })
            .collect();
        Self { holders }
    }

    /// Every node that serves one of the shards.
    pub fn nodes(&self) -> Vec<NodeId> {
        let nodes = self.holders.iter().flat_map(|(_, nodes)| nodes);
        nodes
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Takes `node_id` out of the choice for `shards`, after it failed or refused them.
    pub fn exclude(&mut self, node_id: NodeId, shards: &ShardSet) {
        for (placement, nodes) in &mut self.holders {
            if shards.contains(placement) {
                nodes.retain(|holder| *holder != node_id);
            }
        }
    }

    /// Whether another node than the asked ones is left for a shard of `cover`.
    pub fn spare(&self, cover: &ShardCover) -> bool {
        cover.nodes.iter().any(|(node_id, shards)| {
            self.holders.iter().any(|(placement, nodes)| {
                shards.contains(placement) && nodes.iter().any(|holder| holder != node_id)
            })
        })
    }

    /// Picks nodes for `shards` greedily: `local` takes every shard it serves, then the node
    /// that serves the most open shards. Nodes in `doubtful` only take shards no other node
    /// serves; equal nodes are ranked by `subject`, so requests spread over the holders.
    pub fn cover(
        &self,
        shards: &ShardSet,
        local: NodeId,
        doubtful: &[NodeId],
        subject: &[u8],
    ) -> ShardCover {
        let mut open: Vec<_> = (self.holders.iter())
            .filter(|(placement, _)| shards.contains(placement))
            .collect();
        let mut cover = ShardCover::default();
        while !open.is_empty() {
            let mut served = BTreeMap::<NodeId, usize>::new();
            for (_, nodes) in &open {
                for node_id in nodes {
                    *served.entry(*node_id).or_default() += 1;
                }
            }
            let best = served.into_iter().max_by_key(|(node_id, count)| {
                (
                    *node_id == local,
                    !doubtful.contains(node_id),
                    *count,
                    std::cmp::Reverse(peer_rank(subject, *node_id)),
                )
            });
            let Some((node_id, _)) = best else {
                break;
            };
            let (taken, rest) =
                (open.into_iter()).partition::<Vec<_>, _>(|(_, nodes)| nodes.contains(&node_id));
            let taken = taken.into_iter().map(|(placement, _)| *placement).collect();
            cover.nodes.push((node_id, taken));
            open = rest;
        }
        cover.missing = open.into_iter().map(|(placement, _)| *placement).collect();
        self.merge(&mut cover, local);
        cover
    }

    /// Drops picked nodes whose shards the other picked nodes serve as well.
    fn merge(&self, cover: &mut ShardCover, local: NodeId) {
        for index in (0..cover.nodes.len()).rev() {
            let (dropped, shards) = cover.nodes[index].clone();
            let other = |placement: &PlacementRef| {
                let (_, nodes) = self.holders.iter().find(|(shard, _)| shard == placement)?;
                (cover.nodes.iter())
                    .position(|(picked, _)| *picked != dropped && nodes.contains(picked))
            };
            let moves: Option<Vec<_>> = (shards.iter())
                .map(|placement| Some((other(&placement)?, placement)))
                .collect();
            let Some(moves) = moves.filter(|_| dropped != local) else {
                continue;
            };
            for (position, placement) in moves {
                cover.nodes[position].1.insert(placement);
            }
            cover.nodes.remove(index);
        }
    }
}

#[cfg(test)]
#[path = "cover_tests.rs"]
mod pure_tests;
