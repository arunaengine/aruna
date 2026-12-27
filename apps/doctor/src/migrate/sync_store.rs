//! Leaves the old document sync database aside, since the documents begin a new history. What only
//! that database told, the operator gets to read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::{OldAdminEvent, OldDocumentEvent};
use super::release::Release;
use super::rows::{Fate, OldNode, RowError, Run, decode};
use crate::explorer::ExplorerError;
use crate::repair::cursor_repair::decode_cursor;
use crate::repair::topic_rows::cursor_key;
use aruna_core::document::DocumentTarget;
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, CRAQLE_GRAPHS_KEYSPACE, SYNC_QUARANTINE_KEYSPACE, SYNC_SPACE_PREFIX,
};
use aruna_core::structs::sync_quarantine::{SyncQuarantineEvidence, SyncQuarantineFamily};
use aruna_ops_identity::migrated::part::OpenCause;
use chrono::{DateTime, SecondsFormat, Utc};
use commonstorage::backup::BackupError;
use commonstorage::{Database, Readable};
use craqle::CraqleGraphEvent;
use irokle::storage::{PeerAck, TopicState};
use irokle::{
    ActorClock, ActorId, Op, OpId, PeerId, TopicEviction, TopicId, TopicPayload, actor_id_for,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

const RECORDS: &str = "sync/records";
const FANOUT: &str = "sync/document-sync-fanout";
/// Which operation of the old history each own change became, of release 3.0.0-alpha.232 alone.
const PUBLISHED: &str = "sync/document-sync-published";
/// The form of the records that release alpha.159 writes.
const SCHEMA: u32 = 2;
const CURSOR_PREFIX: &[u8] = b"topic-cursor/";
const DEFERRED_KEY: &[u8] = b"deferred-admin-topics";
const DOCUMENT_EVENTS: &str = "aruna.document.v3";
const GRAPH_EVENTS: &str = "craqle.graph.v1";

/// Drops the old history and how far the node had read it, and names the changes in it that the
/// documents of this node do not show or that no other node has.
pub(super) fn leave_history(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let (mut history, release) = (History::default(), run.old.release);
    run.each_row(name, |_, key, value| {
        let read = history.read_row(release, name, key, value);
        read.map(|()| Fate::Dropped)
    })?;
    if name == RECORDS {
        let gaps = history.find_gaps(run.old)?;
        history.tell(gaps, run);
    }
    Ok(())
}

/// Whether the old history in `sync` has `topic`.
pub(super) fn holds_topic(sync: &Database, topic: &TopicId) -> Result<bool, ExplorerError> {
    let Some(records) = sync.existing_keyspace("records")? else {
        return Ok(false);
    };
    let key = [b"ts", &topic.as_bytes()[..]].concat();
    Ok(sync.snapshot().get(&records, key)?.is_some())
}

/// Whether [`leave_history`] knows the row, or never gets it.
pub(super) fn is_left(release: Release, name: &str, key: &[u8], value: &[u8]) -> bool {
    let is_history = name.starts_with(SYNC_SPACE_PREFIX) || name == APPLIED_OPS_KEYSPACE;
    let mut history = History::default();
    !is_history || history.read_row(release, name, key, value).is_ok()
}

/// Names each change that this node refused, since the new history does not hold it. One of rights
/// also goes to the decision over the realm.
pub(super) fn report_refused(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let (mut notes, mut open) = (Vec::new(), Vec::new());
    run.each_row(name, |_, key, value| {
        if name == SYNC_QUARANTINE_KEYSPACE {
            let refusal: Refusal = decode(value)?;
            let (topic, actor, actor_seq) = refusal.identity;
            let seq = actor_seq.to_be_bytes();
            if key != [topic.as_bytes(), actor.as_bytes(), &seq[..]].concat() {
                return Err(RowError::unreadable("the key names another change"));
            }
            let change = refusal.change()?;
            // Every node tells the others about itself again.
            if !matches!(refusal.target(), Some(DocumentTarget::NodeInfo { .. })) {
                notes.push(refusal.note(&change));
            }
            if let Some(event) = change.rights {
                let (reason, seen) = (refusal.reason, refusal.acknowledged);
                open.push(event.open(OpenCause::Refused { reason, seen }));
            }
        }
        Ok(Fate::Dropped)
    })?;
    run.notes.extend(notes);
    run.open_changes.extend(open);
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

impl Refusal {
    /// What was refused. The run stops at a change of rights that nobody can read, since the
    /// decision over the realm would miss it.
    fn change(&self) -> Result<Change, RowError> {
        let (topic, actor, _) = &self.identity;
        let SyncQuarantineEvidence::Event {
            family,
            target,
            origin_node_id,
            bytes,
            ..
        } = &self.evidence
        else {
            return Ok(Change::unreadable(topic, actor.to_string()));
        };
        match decode(bytes) {
            Ok(event) => Ok(Change::of_event(event)),
            Err(error) if *family == SyncQuarantineFamily::AdminOperation => Err(error),
            Err(_) => Ok(Change {
                subject: subject(target),
                author: origin_node_id.to_string(),
                at_ms: None,
                rights: None,
            }),
        }
    }

    fn target(&self) -> Option<&DocumentTarget> {
        match &self.evidence {
            SyncQuarantineEvidence::Event { target, .. } => Some(target),
            _ => None,
        }
    }

    fn note(&self, change: &Change) -> String {
        let (at, reason) = (shown_time(Some(self.quarantined_at_ms)), &self.reason);
        let Change {
            subject, author, ..
        } = change;
        let made = shown_time(change.at_ms);
        let mut note = format!(
            "this node refused at {at} a change of {subject} by {author} at {made}: {reason}"
        );
        if self.acknowledged {
            note.push_str(". An administrator has seen it");
        }
        if change.rights.is_some() {
            note.push_str(". The decision over the realm checks it");
        }
        note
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
    fn read_row(
        &mut self,
        release: Release,
        name: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), RowError> {
        let is_known = match name {
            RECORDS => return self.read(key, value),
            APPLIED_OPS_KEYSPACE if key == DEFERRED_KEY => true,
            APPLIED_OPS_KEYSPACE | FANOUT => {
                (key.strip_prefix(CURSOR_PREFIX)).is_some_and(|topic| topic.len() == TopicId::LEN)
            }
            // A change of a topic and its operation, or a topic with the last number and operation.
            PUBLISHED if release == Release::Alpha232 => {
                matches!((key.len(), value.len()), (64, 32) | (32, 40))
            }
            _ => is_record(key),
        };
        match is_known {
            true => Ok(()),
            false => Err(unknown_kind()),
        }
    }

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
        let own = PeerId::from_bytes(*old.node.as_bytes());
        let mut gaps = Gaps::default();
        let told = |state: &&TopicState| !old.left_topics.contains(&state.topic_id);
        for state in self.topics.iter().filter(told) {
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

    /// Names every gap for the operator, and hands those of rights to the decision over the realm.
    fn tell(self, gaps: Gaps, run: &mut Run<'_>) {
        run.notes.push(format!(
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
        ));
        let open_before = run.open_changes.len();
        for (kind, cause, changes) in [
            ("never applied here", OpenCause::Unapplied, gaps.unapplied),
            (
                "waits for an earlier change",
                OpenCause::Unapplied,
                self.waiting,
            ),
            (
                "put out of its topic and not sent again",
                OpenCause::Unsent,
                self.replaced,
            ),
            (
                "confirmed by no other node",
                OpenCause::Unsent,
                gaps.unconfirmed,
            ),
        ] {
            run.notes.extend(changes.lines(kind));
            let open = changes.rights.iter().map(|event| event.open(cause.clone()));
            run.open_changes.extend(open);
        }
        let rights = run.open_changes.len() - open_before;
        for (what, count) in [
            (
                "changes of rights, groups, users and settings among these, which the decision \
                 over the realm checks, so nobody has to repeat them",
                rights as u64,
            ),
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
                run.notes.push(format!("{what}: {count}"));
            }
        }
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
#[derive(Debug)]
struct Change {
    subject: String,
    author: String,
    at_ms: Option<u64>,
    /// The change itself, if it is one of rights, groups, users or settings.
    rights: Option<Box<OldAdminEvent>>,
}

impl Change {
    /// `None` for an event that only founds a topic or changes its members.
    fn of_payload(topic: &TopicId, author: PeerId, payload: &TopicPayload) -> Option<Self> {
        let TopicPayload::Event(event) = payload else {
            return None;
        };
        let change = match event.type_id.as_str() {
            DOCUMENT_EVENTS => {
                let event = decode::<OldDocumentEvent>(&event.payload).ok();
                event.map(Self::of_event)
            }
            _ => {
                let event = decode::<CraqleGraphEvent>(&event.payload).ok();
                event.map(|event| Self {
                    subject: format!("the graph {}", event.graph()),
                    author: author.to_string(),
                    at_ms: None,
                    rights: None,
                })
            }
        };
        Some(change.unwrap_or_else(|| Self::unreadable(topic, author.to_string())))
    }

    fn of_event(event: OldDocumentEvent) -> Self {
        let (target, author, at_ms, rights) = match event {
            OldDocumentEvent::Upsert { target, change, .. }
            | OldDocumentEvent::Delete { target, change, .. } => {
                let revision = change.current;
                (target, revision.actor, revision.updated_at_ms, None)
            }
            OldDocumentEvent::AdminOperation { target, event, .. } => {
                let at_ms = event.event_id.timestamp_ms();
                (target, event.origin_node_id, at_ms, Some(event))
            }
        };
        Self {
            subject: subject(&target),
            author: author.to_string(),
            at_ms: Some(at_ms),
            rights,
        }
    }

    fn unreadable(topic: &TopicId, author: String) -> Self {
        Self {
            subject: format!("something unreadable in the topic {topic}"),
            author,
            at_ms: None,
            rights: None,
        }
    }
}

/// Changes of one kind.
#[derive(Default)]
struct Changes {
    /// Their number and the time of the last one, by document and author.
    counts: BTreeMap<(String, String), (u64, Option<u64>)>,
    rights: Vec<OldAdminEvent>,
}

impl Changes {
    fn count(&self) -> u64 {
        self.counts.values().map(|(count, _)| count).sum()
    }

    fn lines(&self, kind: &str) -> impl Iterator<Item = String> {
        let counts = self.counts.iter();
        counts.map(move |((subject, author), (count, last))| {
            let last = shown_time(*last);
            format!("{kind}: {subject}, changes by {author}: {count}, the last one at {last}")
        })
    }
}

impl Extend<Change> for Changes {
    fn extend<T: IntoIterator<Item = Change>>(&mut self, changes: T) {
        for change in changes {
            let key = (change.subject, change.author);
            let (count, last) = self.counts.entry(key).or_default();
            *count += 1;
            *last = change.at_ms.max(*last);
            self.rights.extend(change.rights.map(|event| *event));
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
