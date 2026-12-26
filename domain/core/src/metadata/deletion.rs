//! What the deletions of a document had seen, and which changes lie outside of it and keep it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use craqle::{ActorId, Dot, VectorClock};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::{MetadataBatch, MetadataDeleteRecord, MetadataEventPayload, MetadataEventRecord};

/// How far a deletion and a change may lie apart so that the change overrules it. No setting, since
/// servers with different values would end differently.
pub const REVIVAL_LIMIT_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// A deletion that ends only what its author had seen, with all deletions that its node knew, in the
/// form that is stored and sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeenDelete {
    /// The newest one of the deletions.
    pub newest: MetadataDeleteRecord,
    /// What the author of each deletion had seen, by the event of the deletion, which has its time.
    pub seen: BTreeMap<Ulid, SeenChanges>,
}

impl SeenDelete {
    /// Adds another deletion of the document. The order and repeats do not matter.
    pub fn merge(&mut self, other: &Self) {
        if self.newest.order() < other.newest.order() {
            self.newest = other.newest.clone();
        }
        for (deletion, seen) in &other.seen {
            let known = self.seen.entry(*deletion).or_default();
            known.events.extend(&seen.events);
            known.edits.merge(&seen.edits);
        }
    }

    /// Whether `event` is a change outside of what all deletions together had seen.
    pub fn misses(&self, event: &MetadataEventRecord) -> bool {
        self.seen.values().all(|seen| seen.misses(event))
    }

    /// Whether `changes` keep the document: each deletion is overruled by one that it had not seen
    /// and that lies near it in time, and one lies outside of what all of them had seen. More
    /// changes only keep and more deletions only end, so their order does not matter.
    pub fn is_overruled<'a>(
        &self,
        changes: impl IntoIterator<Item = &'a MetadataEventRecord>,
    ) -> bool {
        let mut standing = self.seen.clone();
        let mut outside = false;
        for event in changes {
            outside |= self.misses(event);
            standing.retain(|deletion, seen| {
                let apart = event.occurred_at_ms.abs_diff(deletion.timestamp_ms());
                apart > REVIVAL_LIMIT_MS || !seen.misses(event)
            });
        }
        outside && standing.is_empty()
    }
}

/// The changes of a document that somebody had seen. An edit names the one before it of the same
/// author as its dependency, so the newest number of each author stands for all of them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeenChanges {
    /// Creates and graphs stated anew.
    pub events: BTreeSet<Ulid>,
    pub edits: VectorClock,
}

impl SeenChanges {
    /// Takes one accepted event of the log, whether its graph is built or not.
    pub fn take(&mut self, event: &MetadataEventRecord) {
        match &event.payload {
            MetadataEventPayload::ApplyBatch { batch, .. } => {
                let Dot { actor, counter } = dot(batch);
                self.edits.advance(actor, counter);
            }
            MetadataEventPayload::Checkpoint { snapshot } => {
                if event.restates() {
                    self.events.insert(event.event_id);
                }
                // The graph of a private checkpoint of a node is never joined, so nobody saw it.
                let joined = event.restates() || event.record.public;
                if let Some(snapshot) = snapshot.as_ref().filter(|_| joined) {
                    self.edits.merge(&snapshot.clock);
                }
            }
            MetadataEventPayload::Scaffold { .. } | MetadataEventPayload::RoCrate { .. } => {
                self.events.insert(event.event_id);
            }
        }
    }

    /// Whether `event` is a change outside of what was seen. A checkpoint that a node writes itself
    /// only repeats changes.
    pub fn misses(&self, event: &MetadataEventRecord) -> bool {
        match &event.payload {
            MetadataEventPayload::ApplyBatch { batch, .. } => !self.edits.contains(&dot(batch)),
            MetadataEventPayload::Checkpoint { .. } if !event.restates() => false,
            _ => !self.events.contains(&event.event_id),
        }
    }
}

fn dot(batch: &MetadataBatch) -> Dot {
    Dot {
        actor: ActorId::from_bytes(batch.actor),
        counter: batch.counter,
    }
}
