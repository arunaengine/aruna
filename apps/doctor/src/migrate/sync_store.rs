//! Leaves the old document sync database aside, since the documents begin a new history. What only
//! that database told, the operator gets to read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, OldNode, RowError, Run, decode};
use crate::repair::cursor_repair::decode_cursor;
use crate::repair::topic_rows::cursor_key;
use aruna_core::document::{DocumentEvent, DocumentTarget};
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, CRAQLE_GRAPHS_KEYSPACE, NODE_STATE_KEY, NODE_STATE_KEYSPACE,
    SYNC_QUARANTINE_KEYSPACE,
};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::sync_quarantine::SyncQuarantineEvidence;
use chrono::{DateTime, SecondsFormat, Utc};
use commonstorage::backup::BackupError;
use craqle::CraqleGraphEvent;
use irokle::storage::{PeerAck, TopicState};
use irokle::{
    ActorClock, ActorId, Op, OpId, PeerId, TopicEviction, TopicId, TopicPayload, actor_id_for,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

const RECORDS: &str = "sync/records";
const FANOUT: &str = "sync/document-sync-fanout";
/// The form of the records that release alpha.159 writes.
const SCHEMA: u32 = 2;
const CURSOR_PREFIX: &[u8] = b"topic-cursor/";
const DEFERRED_KEY: &[u8] = b"deferred-admin-topics";
const DOCUMENT_EVENTS: &str = "aruna.document.v3";
const GRAPH_EVENTS: &str = "craqle.graph.v1";

/// Drops the old history and how far the node had read it, and names the changes in it that the
/// documents of this node do not show or that no other node has.
pub(super) fn leave_history(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let mut history = History::default();
    run.each_row(name, |_, key, value| {
        let is_known = match name {
            RECORDS => return history.read(key, value).map(|()| Fate::Dropped),
            APPLIED_OPS_KEYSPACE if key == DEFERRED_KEY => true,
            APPLIED_OPS_KEYSPACE | FANOUT => {
                (key.strip_prefix(CURSOR_PREFIX)).is_some_and(|topic| topic.len() == TopicId::LEN)
            }
            _ => is_record(key),
        };
        match is_known {
            true => Ok(Fate::Dropped),
            false => Err(unknown_kind()),
        }
    })?;
    if name == RECORDS {
        let gaps = history.find_gaps(run.old)?;
        run.notes.extend(history.notes(gaps));
    }
    Ok(())
}

/// Names each change that this node refused, since the new history does not hold it.
pub(super) fn report_refused(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let mut notes = Vec::new();
    run.each_row(name, |_, key, value| {
        if name == SYNC_QUARANTINE_KEYSPACE {
            let refusal: Refusal = decode(value)?;
            let (topic, actor, actor_seq) = refusal.identity;
            if key
                != [
                    topic.as_bytes(),
                    actor.as_bytes(),
                    &actor_seq.to_be_bytes()[..],
                ]
                .concat()
            {
                return Err(RowError::unreadable("the key names another change"));
            }
            notes.push(refusal.to_string());
        }
        Ok(Fate::Dropped)
    })?;
    run.notes.extend(notes);
    Ok(())
}

/// A refused change as release alpha.159 stored it, without its position in a signed event.
#[derive(Deserialize)]
struct Refusal {
    identity: (TopicId, ActorId, u64),
    reason: String,
    quarantined_at_ms: u64,
    acknowledged: bool,
    evidence: SyncQuarantineEvidence,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let change = match &self.evidence {
            SyncQuarantineEvidence::Event {
                target,
                origin_node_id,
                bytes,
                ..
            } => match postcard::from_bytes::<DocumentEvent>(bytes) {
                Ok(event) => Change::of_event(&event),
                Err(_) => Change {
                    subject: subject(target),
                    author: origin_node_id.to_string(),
                    at_ms: None,
                },
            },
            SyncQuarantineEvidence::Raw { .. } => {
                let (topic, actor, _) = &self.identity;
                Change::unreadable(topic, actor.to_string())
            }
        };
        write!(
            f,
            "this node refused at {} a change of {change}: {}",
            shown_time(Some(self.quarantined_at_ms)),
            self.reason
        )?;
        match self.acknowledged {
            true => write!(f, " (an administrator has seen it)"),
            false => Ok(()),
        }
    }
}

/// What one pass over the old records keeps in memory: the state of each topic, but no event.
#[derive(Default)]
struct History {
    events: u64,
    topics: Vec<TopicState>,
    clocks: BTreeMap<TopicId, ActorClock>,
    acks: BTreeMap<TopicId, Vec<PeerAck>>,
    /// Changes that were buffered, since an earlier one never arrived.
    waiting: Changes,
    /// Changes that a second beginning of their topic put out of it, not sent again yet.
    replaced: Changes,
    /// Topics that this node began to copy from another node.
    copies: u64,
    sealed: u64,
}

impl History {
    fn read(&mut self, key: &[u8], value: &[u8]) -> Result<(), RowError> {
        if !is_record(key) {
            return Err(unknown_kind());
        }
        match (key.first_chunk::<2>(), key.len()) {
            (Some(b"sv"), 2) if decode::<u32>(value)? != SCHEMA => {
                return Err(RowError::unreadable(
                    "the old sync database has another form",
                ));
            }
            (Some(b"as"), 74) => self.events += 1,
            (Some(b"ac"), 34) => {
                let topic = <[u8; 32]>::try_from(&key[2..]).map_err(RowError::unreadable)?;
                self.clocks
                    .insert(TopicId::from_bytes(topic), decode(value)?);
            }
            (Some(b"ak"), 66) => {
                let ack: PeerAck = decode(value)?;
                self.acks.entry(ack.topic_id).or_default().push(ack);
            }
            (Some(b"ts"), 34) => {
                let state: TopicState = decode(value)?;
                if ![DOCUMENT_EVENTS, GRAPH_EVENTS].contains(&state.event_type_id.as_str()) {
                    let kind = &state.event_type_id;
                    return Err(RowError::unreadable(format!(
                        "a topic holds events of {kind}"
                    )));
                }
                self.topics.push(state);
            }
            (Some(b"pp"), 34) => {
                let body = decode::<Op>(value)?.signed.body;
                let change = Change::of_payload(&body.topic_id, body.author, &body.payload);
                self.waiting.extend(change);
            }
            (Some(b"ev"), 34) => {
                let eviction: TopicEviction = decode(value)?;
                let changes = eviction.evicted.iter().filter_map(|op| {
                    Change::of_payload(&eviction.topic_id, op.author, &op.payload)
                });
                self.replaced.extend(changes);
            }
            (Some(b"bn"), 66) => self.copies += 1,
            (Some(b"se"), 34) => self.sealed += 1,
            _ => {}
        }
        Ok(())
    }

    /// Reads the events behind the cursors and those that no other node confirmed, one by one.
    fn find_gaps(&self, old: &OldNode) -> Result<Gaps, BackupError> {
        let own = own_peer(old)?;
        let mut gaps = Gaps::default();
        for state in &self.topics {
            let topic = Topic { old, state };
            let clock = self
                .clocks
                .get(&state.topic_id)
                .cloned()
                .unwrap_or_default();
            let applied = topic.applied()?;
            let actor_of = |peer: &PeerId| actor_id_for(state.topic_id, *peer);
            let others = state.members.iter().filter(|peer| **peer != own);
            let others: BTreeSet<_> = others.map(actor_of).collect();
            let mut confirmed = ActorClock::default();
            for ack in self.acks.get(&state.topic_id).into_iter().flatten() {
                // Sequences of another beginning of the topic name other events.
                if ack.genesis == Some(state.genesis) && ack.peer_id != own {
                    confirmed.merge(&ack.clock);
                }
            }
            gaps.lone_topics += u64::from(others.is_empty());
            for (actor, last) in clock.iter() {
                // The node applied its own changes of documents before it published them.
                if *actor != actor_of(&own) || state.event_type_id == GRAPH_EVENTS {
                    for seq in applied.get(actor) + 1..=*last {
                        gaps.unapplied.extend(topic.change(actor, seq)?);
                    }
                }
                let open = confirmed.get(actor) + 1..=*last;
                if others.is_empty() {
                    gaps.lone_events += open.count() as u64;
                } else if !others.contains(actor) {
                    // Any other member has its own changes.
                    for seq in open {
                        gaps.unconfirmed.extend(topic.change(actor, seq)?);
                    }
                }
            }
        }
        Ok(gaps)
    }

    fn notes(self, gaps: Gaps) -> Vec<String> {
        let mut notes = vec![format!(
            "the old document sync database stays in the old folder, since every document begins a \
             new history. It holds {} events in {} topics. Received and never applied here: {}. \
             Waiting for an earlier change: {}. Put out of their topic and not sent again: {}. \
             Confirmed by no other node: {}.",
            self.events,
            self.topics.len(),
            gaps.unapplied.count(),
            self.waiting.count(),
            self.replaced.count(),
            gaps.unconfirmed.count(),
        )];
        for (kind, changes) in [
            ("never applied here", gaps.unapplied),
            ("waits for an earlier change", self.waiting),
            ("put out of its topic and not sent again", self.replaced),
            ("confirmed by no other node", gaps.unconfirmed),
        ] {
            notes.extend(changes.lines(kind));
        }
        for (what, count) in [
            (
                "events in topics that only this node holds",
                gaps.lone_events,
            ),
            ("topics that only this node holds", gaps.lone_topics),
            (
                "topics it began to copy from another node, which has them",
                self.copies,
            ),
            (
                "topics it had closed, since it was giving them away",
                self.sealed,
            ),
        ] {
            if count > 0 {
                notes.push(format!("{what}: {count}"));
            }
        }
        notes
    }
}

/// What the old history holds beyond the documents of this node, or beyond the other nodes.
#[derive(Default)]
struct Gaps {
    unapplied: Changes,
    unconfirmed: Changes,
    /// Events that no other node can have, since this one is the only member of their topic.
    lone_events: u64,
    lone_topics: u64,
}

/// One topic of the old history.
struct Topic<'a> {
    old: &'a OldNode,
    state: &'a TopicState,
}

impl Topic<'_> {
    /// How far the node applied the events. A cursor of another beginning counts for nothing, as
    /// for the node itself.
    fn applied(&self) -> Result<ActorClock, BackupError> {
        let (topic, genesis) = (&self.state.topic_id, self.state.genesis);
        if self.state.event_type_id == GRAPH_EVENTS {
            let key = [b"C", &topic.as_bytes()[..]].concat();
            let stored = self.old.get(CRAQLE_GRAPHS_KEYSPACE, &key)?;
            let cursor = stored.and_then(|cursor| decode_cursor(topic, &cursor).ok());
            let cursor = cursor.filter(|cursor| cursor.genesis == genesis);
            return Ok(cursor.map(|cursor| cursor.clock).unwrap_or_default());
        }
        let stored = self.old.get(APPLIED_OPS_KEYSPACE, &cursor_key(topic))?;
        let Some(cursor) = AppliedCursor::decode(stored.as_deref(), genesis) else {
            return Ok(ActorClock::default());
        };
        Ok(match cursor.stands(|actor, seq| self.op_id(actor, seq))? {
            true => cursor.clock,
            false => ActorClock::default(),
        })
    }

    fn op_id(&self, actor: &ActorId, seq: u64) -> Result<Option<OpId>, BackupError> {
        let topic = self.state.topic_id.as_bytes();
        let key = [b"as", &topic[..], actor.as_bytes(), &seq.to_be_bytes()].concat();
        let stored = self.old.get(RECORDS, &key)?;
        Ok(stored.and_then(|id| decode(&id).ok()))
    }

    /// What the event changed. One that is lost or unreadable is told as such.
    fn change(&self, actor: &ActorId, seq: u64) -> Result<Option<Change>, BackupError> {
        let stored = match self.op_id(actor, seq)? {
            Some(id) => self
                .old
                .get(RECORDS, &[b"o", &id.as_bytes()[..]].concat())?,
            None => None,
        };
        let topic = &self.state.topic_id;
        Ok(match stored.and_then(|op| decode::<Op>(&op).ok()) {
            Some(op) => Change::of_payload(topic, op.signed.body.author, &op.signed.body.payload),
            None => Some(Change::unreadable(topic, actor.to_string())),
        })
    }
}

/// One change of a document or graph.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Change {
    subject: String,
    author: String,
    at_ms: Option<u64>,
}

impl Change {
    /// `None` for an event that only founds a topic or changes its members.
    fn of_payload(topic: &TopicId, author: PeerId, payload: &TopicPayload) -> Option<Self> {
        let TopicPayload::Event(event) = payload else {
            return None;
        };
        let change = match event.type_id.as_str() {
            DOCUMENT_EVENTS => {
                let event = decode::<DocumentEvent>(&event.payload).ok();
                event.map(|event| Self::of_event(&event))
            }
            _ => {
                let event = decode::<CraqleGraphEvent>(&event.payload).ok();
                event.map(|event| Self {
                    subject: format!("the graph {}", event.graph()),
                    author: author.to_string(),
                    at_ms: None,
                })
            }
        };
        Some(change.unwrap_or_else(|| Self::unreadable(topic, author.to_string())))
    }

    fn of_event(event: &DocumentEvent) -> Self {
        let (author, at_ms) = match event {
            DocumentEvent::Upsert { change, .. } | DocumentEvent::Delete { change, .. } => {
                (change.current.actor, change.current.updated_at_ms)
            }
            DocumentEvent::AdminOperation { event, .. } => {
                (event.origin_node_id, event.event_id.timestamp_ms())
            }
        };
        Self {
            subject: subject(event.target()),
            author: author.to_string(),
            at_ms: Some(at_ms),
        }
    }

    fn unreadable(topic: &TopicId, author: String) -> Self {
        Self {
            subject: format!("something unreadable in the topic {topic}"),
            author,
            at_ms: None,
        }
    }
}

impl std::fmt::Display for Change {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (subject, author) = (&self.subject, &self.author);
        write!(f, "{subject} by {author} at {}", shown_time(self.at_ms))
    }
}

/// Changes by their document and author, with their number and the time of the last one.
#[derive(Default)]
struct Changes(BTreeMap<(String, String), (u64, Option<u64>)>);

impl Changes {
    fn count(&self) -> u64 {
        self.0.values().map(|(count, _)| count).sum()
    }

    fn lines(self, kind: &str) -> impl Iterator<Item = String> {
        self.0
            .into_iter()
            .map(move |((subject, author), (count, last))| {
                let last = shown_time(last);
                format!("{kind}: {subject}, changes by {author}: {count}, the last one at {last}")
            })
    }
}

impl Extend<Change> for Changes {
    fn extend<T: IntoIterator<Item = Change>>(&mut self, changes: T) {
        for change in changes {
            let (count, last) = self.0.entry((change.subject, change.author)).or_default();
            *count += 1;
            *last = change.at_ms.max(*last);
        }
    }
}

/// Whether schema 2 of the old records has a kind with such a key, which its length and first
/// letters tell.
fn is_record(key: &[u8]) -> bool {
    let kind = key.get(..2).unwrap_or_default();
    match key.len() {
        2 => [b"ae", b"sv", b"bc", b"nb", b"pu"]
            .iter()
            .any(|known| kind == *known),
        6 => [b"bs", b"bq"].iter().any(|known| kind == *known),
        33 => matches!(kind[0], b'o' | b'm' | b'h'),
        34 => [
            b"ac", b"fp", b"mg", b"ts", b"ep", b"ev", b"se", b"ba", b"pp", b"pm", b"pr", b"ps",
            b"pc", b"pe", b"wn", b"rc",
        ]
        .iter()
        .any(|known| kind == *known),
        42 => kind == b"rq",
        66 => [
            b"ak", b"at", b"ss", b"to", b"ch", b"cn", b"pt", b"pw", b"rj", b"bn",
        ]
        .iter()
        .any(|known| kind == *known),
        67 => kind == b"ob",
        74 => kind == b"as",
        _ => false,
    }
}

/// This node as the author of signed events.
fn own_peer(old: &OldNode) -> Result<PeerId, BackupError> {
    let missing = BackupError::InvalidStructure("the node store holds no readable identity");
    let stored = old.get(NODE_STATE_KEYSPACE, NODE_STATE_KEY)?;
    let state = stored.and_then(|state| decode::<PersistedNodeState>(&state).ok());
    let key = iroh::SecretKey::from_bytes(&state.ok_or(missing)?.net_secret_key);
    Ok(PeerId::from_bytes(*key.public().as_bytes()))
}

/// What a change concerns, as an operator can look it up.
fn subject(target: &DocumentTarget) -> String {
    match target {
        DocumentTarget::MetadataRegistry { document_id, .. }
        | DocumentTarget::MetadataCreateEvent { document_id, .. }
        | DocumentTarget::MetadataDocumentLifecycle { document_id }
        | DocumentTarget::PersistentIdMapping { document_id }
        | DocumentTarget::RepositoryLink { document_id, .. }
        | DocumentTarget::GitRecord { document_id, .. }
        | DocumentTarget::GitPack { document_id, .. } => {
            format!("the document {document_id} ({})", target.storage_keyspace())
        }
        DocumentTarget::MetadataGraphLifecycle { graph_iri } => format!("the graph {graph_iri}"),
        DocumentTarget::Group { group_id } | DocumentTarget::GroupAuthorization { group_id } => {
            format!("the group {group_id} ({})", target.storage_keyspace())
        }
        DocumentTarget::User { user_id }
        | DocumentTarget::VaultRevision { user_id, .. }
        | DocumentTarget::UserKey { user_id, .. }
        | DocumentTarget::WatchSubscription { owner: user_id, .. } => {
            format!("the user {user_id} ({})", target.storage_keyspace())
        }
        other => format!("{other:?}"),
    }
}

fn shown_time(at_ms: Option<u64>) -> String {
    let time = at_ms.and_then(|at_ms| DateTime::<Utc>::from_timestamp_millis(at_ms as i64));
    time.map_or_else(
        || "an unknown time".to_string(),
        |time| time.to_rfc3339_opts(SecondsFormat::Secs, true),
    )
}

fn unknown_kind() -> RowError {
    RowError::unreadable("this command does not know this kind of record")
}

#[cfg(test)]
#[path = "sync_store_tests.rs"]
mod tests;
