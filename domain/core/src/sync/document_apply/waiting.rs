//! Keeps each admin event that names events this node has not taken in yet in a row of its own,
//! and finds it again once they are here.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use tracing::warn;

use super::quarantine::quarantine_entries;
use super::reads::reducer_state;
use super::{ApplyError, Step, invalid};
use crate::admin_documents::{AdminDocumentClock, AdminDocumentEvent, AdminDocumentTarget};
use crate::document::{BatchEvent, DocumentEvent};
use crate::errors::ConversionError;
use crate::keyspaces::{ADMIN_WAITING_KEYSPACE, DOCUMENT_STATE_KEYSPACE};
use crate::operation::TransactionMode;
use crate::reducer::AdminDocumentState;
use crate::row_plan::{PlanRows, PlanStop, Planned, RowPlan};
use crate::storage_entries::{reducer_state_entry, reducer_state_key};
use crate::structs::identity::realm::RealmId;
use crate::structs::sync_quarantine::{SyncQuarantineIdentity, SyncRejection};
use crate::types::Key;

/// How many waiting rows one search reads; the next one goes on behind them.
const PAGE: usize = 256;

/// Lost conflicts a refusal reruns; a transient conflict must not wedge the topic.
const CONFLICT_RETRIES: u32 = 63;

/// An admin event that waits, with the place in its topic it came from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitingEvent {
    pub identity: SyncQuarantineIdentity,
    /// The complete [`DocumentEvent`] with the signature of its origin.
    pub event: DocumentEvent,
    /// When it first came here.
    pub since_ms: u64,
}

impl WaitingEvent {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// The row of a waiting event: the events of a document lie together, each origin's in order. The
/// event id keeps two events apart that a dishonest origin gave one number.
pub fn waiting_key(event: &AdminDocumentEvent) -> Key {
    let mut key = reducer_state_key(&event.target).to_vec();
    key.extend_from_slice(event.origin_node_id.as_bytes());
    key.extend_from_slice(&event.origin_seq.to_be_bytes());
    key.extend_from_slice(&event.event_id.to_bytes());
    key.into()
}

/// The other documents whose clocks `event` names, with what it names of each. The group that owns
/// a service account is left out, since only some verdicts need it.
pub(super) fn named_clocks(
    realm_id: RealmId,
    event: &AdminDocumentEvent,
) -> Vec<(AdminDocumentTarget, &AdminDocumentClock)> {
    let known = event.known_clocks.iter();
    let named = known.flat_map(|known| {
        [
            (AdminDocumentTarget::RealmConfig { realm_id }, &known.nodes),
            (AdminDocumentTarget::Realm { realm_id }, &known.rights),
        ]
    });
    named.collect()
}

/// Puts an event into its waiting row; the pass then goes on with the topic.
#[derive(Clone, Debug, PartialEq)]
pub struct WaitPlan {
    pub event: AdminDocumentEvent,
    pub waiting: WaitingEvent,
}

impl RowPlan for WaitPlan {
    type Output = ();
    type Error = ApplyError;

    /// A repeated pass finds the row and leaves the time in it.
    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<()>> {
        let key = waiting_key(&self.event);
        if rows.read(ADMIN_WAITING_KEYSPACE, key.clone())?.is_some() {
            return Ok(Planned::output(()));
        }
        let waiting = WaitingEvent {
            since_ms: rows.now_ms(),
            ..self.waiting.clone()
        };
        let value = waiting.to_bytes().map_err(invalid)?.into();
        let row = (ADMIN_WAITING_KEYSPACE, key, value);
        Ok(Planned::changes((), Vec::new(), vec![row]))
    }
}

/// Notes refused events in the clocks of their documents. They count nowhere, but this node took
/// them in, so what names them does not wait for them.
#[derive(Clone, Debug, PartialEq)]
pub struct RefusedPlan {
    pub events: Vec<AdminDocumentEvent>,
    /// Of events that waited: their evidence goes into the quarantine while they leave their rows.
    /// The pass keeps the evidence of all others until it moves the cursor.
    pub evidence: Vec<SyncRejection>,
}

impl RowPlan for RefusedPlan {
    /// `false` when the quarantine is full; the events then keep waiting.
    type Output = bool;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<bool>> {
        let Some(mut writes) = quarantine_entries(rows, &self.evidence)? else {
            return Ok(Planned::output(false));
        };
        let mut states: Vec<(AdminDocumentState, bool)> = Vec::new();
        for event in &self.events {
            let known = (states.iter()).position(|(state, _)| state.target == event.target);
            let index = match known {
                Some(index) => index,
                None => {
                    let stored = reducer_state(rows, &event.target)?;
                    let first = || AdminDocumentState::new(event.target.clone());
                    states.push((stored.unwrap_or_else(first), false));
                    states.len() - 1
                }
            };
            let (state, moved) = &mut states[index];
            if !state.clock.observes(&event.dot()) {
                state.clock.advance(event.origin_node_id, event.origin_seq);
                *moved = true;
            }
        }
        for (state, _) in states.iter().filter(|(_, moved)| *moved) {
            writes.push(reducer_state_entry(state).map_err(invalid)?);
        }
        let waited = (self.events.iter()).filter(|_| !self.evidence.is_empty());
        let deletes = waited.map(|event| (ADMIN_WAITING_KEYSPACE, waiting_key(event)));
        Ok(Planned::changes(true, deletes.collect(), writes))
    }

    fn conflict_retries() -> u32 {
        CONFLICT_RETRIES
    }
}

/// Reads one page of waiting events and answers those whose named events are all here.
#[derive(Clone, Debug, PartialEq)]
pub struct FindReadyPlan {
    pub realm_id: RealmId,
    /// The last row of the page before.
    pub after: Option<Key>,
}

/// The events of one page that can be judged now, by the topic they came from.
#[derive(Debug, Default, PartialEq)]
pub struct ReadyEvents {
    pub topics: BTreeMap<irokle::TopicId, Vec<BatchEvent>>,
    /// The last row read, when more may follow.
    pub after: Option<Key>,
}

impl RowPlan for FindReadyPlan {
    type Output = ReadyEvents;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<ReadyEvents>> {
        let found = rows.scan_after(ADMIN_WAITING_KEYSPACE, None, self.after.clone(), PAGE)?;
        let mut ready = ReadyEvents {
            after: (found.last().filter(|_| found.len() == PAGE)).map(|(key, _)| key.clone()),
            ..ReadyEvents::default()
        };
        let mut waiting = Vec::with_capacity(found.len());
        for (_, value) in &found {
            match WaitingEvent::from_bytes(value) {
                Ok(row) => waiting.push(row),
                Err(error) => warn!(%error, "A waiting admin event does not decode"),
            }
        }
        let named = |row: &WaitingEvent| match &row.event {
            DocumentEvent::AdminOperation { event, .. } => {
                let own = (event.target.clone(), event.observed.clone());
                let others = named_clocks(self.realm_id, event).into_iter();
                let others = others.map(|(target, clock)| (target, clock.clone()));
                std::iter::once(own).chain(others).collect()
            }
            _ => Vec::new(),
        };
        let named: Vec<Vec<_>> = waiting.iter().map(named).collect();
        let mut clocks: HashMap<Key, Option<AdminDocumentClock>> = HashMap::new();
        for (target, _) in named.iter().flatten() {
            let key = reducer_state_key(target);
            rows.want(DOCUMENT_STATE_KEYSPACE, key.clone());
            clocks.insert(key, None);
        }
        for (target, _) in named.iter().flatten() {
            let clock = clocks.entry(reducer_state_key(target)).or_default();
            if clock.is_none() {
                // One state that cannot be read must not stop the release of all other documents.
                let state = match reducer_state(rows, target) {
                    Err(PlanStop::Failed(ApplyError::Invalid(error))) => {
                        warn!(?target, %error, "The state of an admin document does not decode");
                        None
                    }
                    state => state?,
                };
                *clock = Some(state.map(|state| state.clock).unwrap_or_default());
            }
        }
        for (row, named) in waiting.into_iter().zip(&named) {
            let here = |(target, clock): &(AdminDocumentTarget, AdminDocumentClock)| {
                let taken = clocks.get(&reducer_state_key(target));
                (taken.and_then(Option::as_ref)).is_some_and(|taken| taken.covers(clock))
            };
            if !named.iter().all(here) {
                continue;
            }
            // The rows of an origin lie in order, so the next one may name this one.
            if let DocumentEvent::AdminOperation { event, .. } = &row.event
                && let Some(Some(clock)) = clocks.get_mut(&reducer_state_key(&event.target))
            {
                clock.advance(event.origin_node_id, event.origin_seq);
            }
            let topic = ready.topics.entry(row.identity.topic).or_default();
            topic.push(BatchEvent {
                event: row.event,
                actor: row.identity.actor,
                actor_seq: row.identity.actor_seq,
                position: row.identity.position,
                publisher_allowed: true,
            });
        }
        Ok(Planned::output(ready))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::None
    }
}

#[cfg(test)]
#[path = "waiting_tests.rs"]
mod tests;
