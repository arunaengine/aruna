//! Sends the final copy of an ended run again to the holders its delivery row names, and keeps in
//! the row only the holders that still lack it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::RUN_DELIVERY_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::{decode_owed, encode_owed, run_key};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::Key;
use tracing::warn;
use ulid::Ulid;

use super::send::{ReplicateLogOperation, SendReport};
use crate::workflows::CatalogError;

/// Delivery rows one storage page reads.
const ROWS: usize = 256;

/// Works off every delivery row of this node, page by page. Each run's final copy goes again to
/// the holders in its row that hold the group's records now; a holder that is no longer one is
/// dropped, and one that gave no answer in this pass is not tried again before the next pass.
#[derive(Debug, PartialEq)]
pub struct ResendOwedOperation {
    local: (NodeId, RealmId),
    after: Option<Key>,
    rows: VecDeque<(Ulid, BTreeSet<NodeId>)>,
    away: BTreeSet<NodeId>,
    step: ResendStep,
}

#[derive(Debug, PartialEq)]
enum ResendStep {
    Page,
    Send(Ulid, BTreeSet<NodeId>),
    Settle,
}

impl Operation for ResendOwedOperation {
    type Output = ();
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        Ok(self.page())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        match std::mem::replace(&mut self.step, ResendStep::Settle) {
            ResendStep::Page => {
                let (rows, after) = result.page()?;
                self.after = after;
                // A row that does not read names no run or holder, so it is passed over.
                let readable = rows.iter().filter_map(|(key, value)| {
                    let id = <[u8; 16]>::try_from(&key[..]).ok()?;
                    Some((Ulid::from_bytes(id), decode_owed(value).ok()?))
                });
                self.rows.extend(readable);
                self.next_row()
            }
            ResendStep::Send(run_id, owed) => {
                let left: BTreeSet<NodeId> = match result.child::<SendReport, CatalogError>()? {
                    Ok(sent) => {
                        let skipped = owed.intersection(&self.away).copied();
                        let left = sent.missed.iter().copied().chain(skipped).collect();
                        self.away.extend(sent.unreached);
                        left
                    }
                    // A deleted run owes nothing any more.
                    Err(CatalogError::NotFound) => BTreeSet::new(),
                    // An unresolved placement or a failed read keeps the row for the next pass.
                    Err(error) => {
                        warn!(%error, run = %run_id, "the final run copy was not sent again");
                        return self.next_row();
                    }
                };
                // The row goes once no holder lacks the copy, else it keeps the holders `left`.
                let key = run_key(run_id);
                let call = match left.is_empty() {
                    true => IoCall::Delete(vec![(RUN_DELIVERY_KEYSPACE, key)]),
                    false if left == owed => return self.next_row(),
                    false => {
                        let row = (RUN_DELIVERY_KEYSPACE, key, encode_owed(&left).into());
                        IoCall::Write(vec![row])
                    }
                };
                Ok(Next::Call(call))
            }
            ResendStep::Settle => {
                result.done()?;
                self.next_row()
            }
        }
    }
}

impl ResendOwedOperation {
    pub fn new(local: (NodeId, RealmId)) -> Self {
        Self {
            local,
            after: None,
            rows: VecDeque::new(),
            away: BTreeSet::new(),
            step: ResendStep::Page,
        }
    }

    /// Sends the next row's copy to its holders that missed none in this pass, or reads the next
    /// page once every row of this one is done.
    fn next_row(&mut self) -> Result<Next<()>, CatalogError> {
        while let Some((run_id, owed)) = self.rows.pop_front() {
            let targets: BTreeSet<NodeId> = owed.difference(&self.away).copied().collect();
            if targets.is_empty() {
                continue;
            }
            let send = ReplicateLogOperation::new(run_id, self.local, 0).with_peers(targets);
            self.step = ResendStep::Send(run_id, owed);
            return Ok(Next::Call(IoCall::child(send)));
        }
        match self.after.is_some() {
            true => Ok(self.page()),
            false => Ok(Next::Done(())),
        }
    }

    fn page(&mut self) -> Next<()> {
        self.step = ResendStep::Page;
        Next::Call(IoCall::Page {
            space: RUN_DELIVERY_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.take(),
            limit: ROWS,
        })
    }
}
