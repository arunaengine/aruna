//! Holds how many registry records a node has, by group and shard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use ulid::Ulid;

use crate::placement::cover::ShardSet;
use crate::structs::placement::record::PlacementRef;
use crate::types::GroupId;

/// Records of one kind: those everybody may read, and those only a role lets in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReaderCounts {
    pub public: u64,
    pub private: u64,
}

impl ReaderCounts {
    pub fn total(self) -> u64 {
        self.public + self.private
    }
}

/// The records of a node by group and shard, as its index rows had them at one time.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordCounts(BTreeMap<GroupId, BTreeMap<(Ulid, u32), ReaderCounts>>);

impl RecordCounts {
    pub fn add(&mut self, group_id: GroupId, public: bool, placement: PlacementRef) {
        let shards = self.0.entry(group_id).or_default();
        let shard = shards.entry((placement.strategy_id, placement.shard));
        let counts = shard.or_default();
        match public {
            true => counts.public += 1,
            false => counts.private += 1,
        }
    }

    pub fn groups(&self) -> impl Iterator<Item = GroupId> + '_ {
        self.0.keys().copied()
    }

    /// The records of one group in the asked shards, or in all of them.
    pub fn of_group(&self, group_id: GroupId, shards: Option<&ShardSet>) -> ReaderCounts {
        let mut sum = ReaderCounts::default();
        for ((strategy_id, shard), counts) in self.0.get(&group_id).into_iter().flatten() {
            let placement = PlacementRef {
                strategy_id: *strategy_id,
                shard: *shard,
            };
            if shards.is_none_or(|shards| shards.contains(&placement)) {
                sum.public += counts.public;
                sum.private += counts.private;
            }
        }
        sum
    }
}
