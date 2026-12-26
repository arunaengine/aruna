//! What the deletions of a document had seen, and which changes lie outside of it and keep it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use craqle::{ActorId, Dot, VectorClock};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::{MetadataBatch, MetadataDeleteRecord, MetadataEventPayload, MetadataEventRecord};
use crate::id::NodeId;
use crate::user::id::UserId;

/// A deletion that ends only what its author had seen. It holds the union of all deletions its
/// node knew, in the form that is stored and sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeenDelete {
    /// The newest one of the deletions.
    pub newest: MetadataDeleteRecord,
    pub seen: SeenChanges,
    /// Who made each deletion, by its event.
    pub authors: BTreeMap<Ulid, DeletionAuthor>,
}

impl SeenDelete {
    /// Adds another deletion of the document. The order and repeats do not matter.
    pub fn merge(&mut self, other: &Self) {
        if self.newest.order() < other.newest.order() {
            self.newest = other.newest.clone();
        }
        self.seen.events.extend(&other.seen.events);
        self.seen.edits.merge(&other.seen.edits);
        let authors = other.authors.iter();
        (self.authors).extend(authors.map(|(id, author)| (*id, author.clone())));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionAuthor {
    pub user_id: UserId,
    #[serde(deserialize_with = "crate::id::stored_node")]
    pub node_id: NodeId,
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

    /// Whether `event` is a change outside of what was seen, which keeps the document. A checkpoint
    /// that a node writes itself only repeats changes.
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
