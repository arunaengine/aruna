//! Encodes a topic's applied cursor and checks that a stored one still describes its history.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use byteview::ByteView;
use irokle::{ActorClock, ActorId, OpId};
use serde::{Deserialize, Serialize};

use super::registry::Row;
use super::{Step, invalid};
use crate::row_plan::PlanRows;

/// An applied-ops cursor with the history it describes: the genesis it was built
/// from and the op at each actor position. A chain replacement or orphan rebuild
/// renumbers sequences, so a position alone is never evidence its op stands.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppliedCursor {
    pub lineage: OpId,
    pub clock: ActorClock,
    pub marks: BTreeMap<ActorId, OpId>,
}

impl AppliedCursor {
    /// The cursor `stored` holds for `genesis`; `None` when it is unreadable or of another one.
    pub fn decode(stored: Option<&[u8]>, genesis: OpId) -> Option<Self> {
        stored
            .and_then(|value| postcard::from_bytes::<Self>(value).ok())
            .filter(|cursor| cursor.lineage == genesis)
    }

    /// The value to store for `value`, which a pass computed from an earlier cursor: where `stored`
    /// describes the same history and is further, as after a publish meanwhile, that position stays.
    pub fn joined(stored: Option<&[u8]>, value: &[u8]) -> Result<Vec<u8>, postcard::Error> {
        if stored.is_none() {
            return Ok(value.to_vec());
        }
        let mut cursor = postcard::from_bytes::<Self>(value)?;
        if let Some(stored) = Self::decode(stored, cursor.lineage) {
            for (actor_id, actor_seq) in stored.clock.iter() {
                if *actor_seq <= cursor.clock.get(actor_id) {
                    continue;
                }
                cursor.clock.observe(*actor_id, *actor_seq);
                match stored.marks.get(actor_id) {
                    Some(mark) => cursor.marks.insert(*actor_id, *mark),
                    None => cursor.marks.remove(actor_id),
                };
            }
        }
        postcard::to_allocvec(&cursor)
    }

    /// Marks each position of `clock` with the op `held` finds there. A position with no op is
    /// left unmarked, which [`Self::stands`] treats as untrusted.
    pub fn marked<E>(
        genesis: OpId,
        clock: ActorClock,
        mut held: impl FnMut(&ActorId, u64) -> Result<Option<OpId>, E>,
    ) -> Result<Self, E> {
        let mut marks = BTreeMap::new();
        for (actor_id, actor_seq) in clock.iter().filter(|(_, seq)| **seq > 0) {
            if let Some(op_id) = held(actor_id, *actor_seq)? {
                marks.insert(*actor_id, op_id);
            }
        }
        Ok(Self {
            lineage: genesis,
            clock,
            marks,
        })
    }

    /// Whether every position still holds its marked op, as `held` reads the positions.
    pub fn stands<E>(
        &self,
        mut held: impl FnMut(&ActorId, u64) -> Result<Option<OpId>, E>,
    ) -> Result<bool, E> {
        for (actor_id, actor_seq) in self.clock.iter().filter(|(_, seq)| **seq > 0) {
            let current = held(actor_id, *actor_seq)?;
            if current.is_none() || current.as_ref() != self.marks.get(actor_id) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// What a topic holds of this node: the last own op whose documents have notes, and the sequence up
/// to which own events applied before they were published. Only publishes write it, so they never
/// meet a pass at the cursor of the topic.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OwnMark {
    pub seq: u64,
    pub op_id: OpId,
    pub applied: u64,
}

impl OwnMark {
    pub fn row(&self) -> Vec<u8> {
        let mut mark = self.seq.to_be_bytes().to_vec();
        mark.extend_from_slice(self.op_id.as_bytes());
        mark.extend_from_slice(&self.applied.to_be_bytes());
        mark
    }

    /// A mark without the applied sequence, as earlier versions wrote it, leaves it to the cursor.
    pub fn read(value: &[u8]) -> Option<Self> {
        let (seq, rest) = value.split_first_chunk::<8>()?;
        let (op_id, applied) = rest.split_first_chunk::<32>()?;
        let applied = match applied.is_empty() {
            true => 0,
            false => u64::from_be_bytes(applied.try_into().ok()?),
        };
        Some(Self {
            seq: u64::from_be_bytes(*seq),
            op_id: OpId::from_bytes(*op_id),
            applied,
        })
    }
}

/// The write of a pass that moves a cursor, joined with the row stored now.
pub(super) fn moved_cursor(rows: &mut PlanRows, (space, key, value): &Row) -> Step<Row> {
    let stored = rows.read(space, key.clone())?;
    let joined = AppliedCursor::joined(stored.as_deref(), value).map_err(invalid)?;
    Ok((space, key.clone(), ByteView::from(joined)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(lineage: u8, positions: &[(u8, u64)]) -> AppliedCursor {
        let mut cursor = AppliedCursor {
            lineage: OpId::from_bytes([lineage; 32]),
            ..AppliedCursor::default()
        };
        for (actor, seq) in positions {
            let actor = ActorId::from_bytes([*actor; 32]);
            cursor.clock.observe(actor, *seq);
            let mark = format!("{actor}-{seq}");
            cursor.marks.insert(actor, OpId::hash(mark.as_bytes()));
        }
        cursor
    }

    fn joined(stored: &AppliedCursor, value: &AppliedCursor) -> AppliedCursor {
        let bytes = |cursor| postcard::to_allocvec(cursor).unwrap();
        let joined = AppliedCursor::joined(Some(&bytes(stored)), &bytes(value)).unwrap();
        postcard::from_bytes(&joined).unwrap()
    }

    // A pass never moves a cursor back over an event that was published while it ran, but a cursor
    // of another history counts for nothing.
    #[test]
    fn join_keeps_later() {
        let pass = cursor(1, &[(1, 4), (2, 9)]);
        let published = cursor(1, &[(1, 6), (2, 3)]);
        assert_eq!(joined(&published, &pass), cursor(1, &[(1, 6), (2, 9)]));
        let replaced = cursor(2, &[(1, 60)]);
        assert_eq!(joined(&replaced, &pass), pass);
    }
}
