//! Reads what the nodes of a migrated realm bring to their first meeting, and takes the decision
//! into one of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::decide::RealmDecision;
use super::part::NodePart;
use super::{DecisionError, refused};
use crate::sync::outbox::record::{new_identified_record, outbox_write_entry};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget, ShardManifestEntry,
};
use aruna_core::document_apply::stated::DecidedPlan;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::federation::Signed;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    NODE_STATE_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE,
    VAULT_RETIRED_KEYSPACE, VAULT_REVISION_KEYSPACE,
};
use aruna_core::node::state::hold_row;
use aruna_core::operation::Operation;
use aruna_core::storage_entries::{sync_revision_entry, sync_revision_key};
use aruna_core::structs::identity::node_layout::{
    DECIDED_ROW, MIGRATION_ROW, MigratedValue, PageError, ValuePage,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{Key, KeySpace, Value};
use std::collections::{BTreeSet, HashSet};
use ulid::Ulid;

/// Rows of the outbox and of the shard manifest read at once.
const PAGE_ROWS: usize = 1_024;
/// After this time the realm has gone on, so a node that takes the decision only now lacks changes.
const LATE_AFTER_MS: u64 = 30_000;
/// The bytes of a node id in [`MIGRATION_ROW`].
const ID_BYTES: usize = 32;

/// The nodes that somebody named as gone for good, from the value of [`MIGRATION_ROW`].
pub fn gone_nodes(row: &[u8]) -> Result<BTreeSet<NodeId>, DecisionError> {
    let ids = row.chunks(ID_BYTES).map(NodeId::try_from);
    ids.collect::<Result<_, _>>()
        .map_err(|error| refused(format!("the nodes that are gone are unreadable: {error}")))
}

/// The value of [`MIGRATION_ROW`] that names these nodes.
pub fn gone_row(gone: &BTreeSet<NodeId>) -> Vec<u8> {
    gone.iter().flat_map(|node| *node.as_bytes()).collect()
}

/// Reads a [`MigratedValue`] of this node, or of `peer`, page by page, with its age. Answers nothing
/// if the node does not have it yet, or why a page did not arrive.
#[derive(Debug, PartialEq)]
pub struct ReadValueOperation {
    peer: Option<NodeId>,
    value: MigratedValue,
    index: u32,
    read: ValuePage,
}

impl ReadValueOperation {
    pub fn new(peer: Option<NodeId>, value: MigratedValue) -> Self {
        Self {
            peer,
            value,
            index: 0,
            read: ValuePage::default(),
        }
    }
}

impl Operation for ReadValueOperation {
    type Output = Result<Option<ValuePage>, PageError>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
        let (value, index) = (self.value, self.index);
        Ok(Next::Call(match self.peer {
            None => IoCall::Read(vec![(NODE_STATE_KEYSPACE, Key::from(value.row(index)))]),
            Some(peer) => IoCall::Effect(Box::new(Effect::Net(NetEffect::MigratedPage {
                peer,
                value,
                index,
            }))),
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
        let page = match self.peer {
            None => result.value()?.map(|page| ValuePage {
                bytes: page.to_vec(),
                age_ms: 0,
            }),
            Some(_) => match result.event()? {
                Event::Net(NetEvent::MigratedPage(Ok(page))) => page,
                Event::Net(NetEvent::MigratedPage(Err(error))) => {
                    // A node that gave a page before is not gone.
                    let error = match error {
                        PageError::Silent(reason) if self.index > 0 => PageError::Refused(reason),
                        error => error,
                    };
                    return Ok(Next::Done(Err(error)));
                }
                _ => return Err(IoError::Unfinished),
            },
        };
        let first = page.as_ref().and_then(|page| page.bytes.split_first());
        let Some((mark, bytes)) = first else {
            // Without its first page the value is not there yet.
            return match self.index {
                0 => Ok(Next::Done(Ok(None))),
                index => {
                    let reason = format!("the page {index} is missing");
                    Ok(Next::Done(Err(PageError::Refused(reason))))
                }
            };
        };
        self.read.bytes.extend_from_slice(bytes);
        self.read.age_ms = page.as_ref().map_or(0, |page| page.age_ms);
        self.index += 1;
        match mark {
            0 => self.first(),
            _ => Ok(Next::Done(Ok(Some(std::mem::take(&mut self.read))))),
        }
    }
}

/// Finds the rows of this node that are about documents which the realm drops: the documents, their
/// entries in the shard manifest and their announcements.
#[derive(Debug, PartialEq)]
pub struct DroppedRowsOperation {
    targets: HashSet<DocumentTarget>,
    /// The rows of the documents themselves, until they were read.
    documents: Vec<(KeySpace, Key)>,
    spaces: Vec<KeySpace>,
    found: Vec<(KeySpace, Key)>,
}

impl DroppedRowsOperation {
    pub fn new(targets: &[DocumentTarget]) -> Self {
        let row = |target: &DocumentTarget| (target.storage_keyspace(), target.storage_key());
        Self {
            targets: targets.iter().cloned().collect(),
            documents: targets.iter().map(row).collect(),
            spaces: vec![SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE],
            found: Vec::new(),
        }
    }

    fn page(&mut self, after: Option<Key>) -> Next<Vec<(KeySpace, Key)>> {
        match self.spaces.last() {
            None => Next::Done(std::mem::take(&mut self.found)),
            Some(space) => Next::Call(IoCall::Page {
                space,
                prefix: Key::from(&[][..]),
                after,
                limit: PAGE_ROWS,
            }),
        }
    }
}

impl Operation for DroppedRowsOperation {
    type Output = Vec<(KeySpace, Key)>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
        Ok(match self.documents.is_empty() {
            true => Next::Done(Vec::new()),
            false => Next::Call(IoCall::Read(self.documents.clone())),
        })
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
        if !self.documents.is_empty() {
            let rows = std::mem::take(&mut self.documents).into_iter();
            let held = rows
                .zip(result.values()?)
                .filter(|(_, value)| value.is_some());
            self.found.extend(held.map(|(row, _)| row));
            return Ok(self.page(None));
        }
        let (rows, next) = result.page()?;
        let space = *self.spaces.last().ok_or(IoError::Unfinished)?;
        for (key, value) in rows {
            let target = match space {
                SHARD_MANIFEST_KEYSPACE => {
                    postcard::from_bytes::<ShardManifestEntry>(&value).map(|row| row.target)
                }
                _ => postcard::from_bytes::<DocumentOutboxRecord>(&value).map(|row| row.target),
            };
            // A row that nobody can read names none of them.
            if target.is_ok_and(|target| self.targets.contains(&target)) {
                self.found.push((space, key));
            }
        }
        if next.is_none() {
            self.spaces.pop();
        }
        Ok(self.page(next))
    }
}

/// All that the node of `own` writes and deletes to take the `signed` decision, in one transaction.
/// `found` are the rows of [`DroppedRowsOperation`], and `new_id` makes the ids of announcements. The
/// realm went on `age_ms` before `now_ms`. If that is some time ago, this node catches up before it
/// serves, like a restored one.
pub fn take_plan(
    signed: &Signed<RealmDecision>,
    own: &NodePart,
    found: Vec<(KeySpace, Key)>,
    (now_ms, age_ms): (u64, u64),
    mut new_id: impl FnMut() -> Ulid,
) -> Result<DecidedPlan, DecisionError> {
    let failed = |error: &dyn std::fmt::Display| refused(error.to_string());
    let events = RealmDecision::checked(signed, own)?;
    let decision = &signed.payload;
    let mut writes: Vec<(KeySpace, Key, Value)> = Vec::new();
    for event in &events {
        // The node looks for its peers and the shard when it publishes the event.
        let record = new_identified_record(
            new_id(),
            own.node_id,
            event.payload.sync_target(),
            Vec::new(),
            DocumentOutboxEvent::AdminState {
                state: Box::new(event.clone()),
            },
            PlacementRef::NIL,
            false,
        );
        writes.push(outbox_write_entry(&record).map_err(|error| failed(&error))?);
    }
    for write in &decision.writes {
        let (space, key) = (write.target.storage_keyspace(), write.target.storage_key());
        writes.push((space, key, Value::from(&write.value[..])));
        if let Some(change) = &write.change {
            let row = sync_revision_entry(&write.target, change);
            writes.push(row.map_err(|error| failed(&error))?);
        }
    }
    let bytes = postcard::to_allocvec(signed).map_err(|error| failed(&error))?;
    for (key, page) in MigratedValue::Decision.pages(&bytes) {
        writes.push((NODE_STATE_KEYSPACE, Key::from(key), Value::from(page)));
    }

    let since = now_ms.saturating_sub(age_ms).to_be_bytes();
    writes.push((
        NODE_STATE_KEYSPACE,
        Key::from(DECIDED_ROW),
        Value::from(&since[..]),
    ));
    if age_ms > LATE_AFTER_MS {
        let (space, key) = hold_row();
        writes.push((space, key, Value::from(&[1][..])));
    }

    // A replaced save stays marked, so that a late announcement does not bring it back.
    let saves = found
        .iter()
        .filter(|(space, _)| *space == VAULT_REVISION_KEYSPACE);
    let marks = saves.map(|(_, save)| (VAULT_RETIRED_KEYSPACE, save.clone(), Value::from(&[][..])));
    writes.extend(marks);
    let mut deletes = found;
    let registers = decision.dropped.iter();
    let registers = registers.filter(|target| target.storage_keyspace() != VAULT_REVISION_KEYSPACE);
    deletes.extend(registers.map(|target| (SYNC_REVISION_KEYSPACE, sync_revision_key(target))));
    deletes.push((NODE_STATE_KEYSPACE, Key::from(MIGRATION_ROW)));
    for (key, _) in MigratedValue::Part.pages(&own.to_bytes()?) {
        deletes.push((NODE_STATE_KEYSPACE, Key::from(key)));
    }
    Ok(DecidedPlan {
        events,
        realm_id: decision.realm_id,
        deletes,
        writes,
    })
}
