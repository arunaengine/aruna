//! Sends the final copy of an ended run again to the holders its delivery row names, and keeps in
//! the row only the holders that still lack it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rows::{SettleRowsOperation, SettledRow};
use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::RUN_DELIVERY_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow_run::{decode_owed, encode_owed, run_key};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, Value};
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
    rows: VecDeque<(Ulid, Owed, Value)>,
    away: BTreeSet<NodeId>,
    step: ResendStep,
}

#[derive(Debug, PartialEq)]
enum ResendStep {
    Page,
    /// The run, its replicas still owed the entry, and the stored row.
    Send(Ulid, Owed, Value),
    Settle,
}

/// What a delivery row holds: its count of misses and the holders.
type Owed = (u64, BTreeSet<NodeId>);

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
                    Some((
                        Ulid::from_bytes(id),
                        decode_owed(value).ok()?,
                        value.clone(),
                    ))
                });
                self.rows.extend(readable);
                self.next_row()
            }
            ResendStep::Send(run_id, (misses, owed), seen) => {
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
                // The row goes once no holder lacks the copy, else it keeps the holders `left`. One
                // that a newer copy wrote meanwhile stays for the next pass.
                let key = run_key(run_id);
                let write = match left.is_empty() {
                    true => None,
                    false if left == owed => return self.next_row(),
                    false => {
                        let left = encode_owed(misses, &left).into();
                        Some((RUN_DELIVERY_KEYSPACE, key.clone(), left))
                    }
                };
                let settle = SettleRowsOperation::new(vec![SettledRow {
                    space: RUN_DELIVERY_KEYSPACE,
                    key,
                    seen,
                    write,
                }]);
                Ok(Next::Call(settle.into_call()))
            }
            ResendStep::Settle => {
                result.child::<(), IoError>()??;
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
        while let Some((run_id, owed, seen)) = self.rows.pop_front() {
            let targets: BTreeSet<NodeId> = owed.1.difference(&self.away).copied().collect();
            if targets.is_empty() {
                continue;
            }
            let send = ReplicateLogOperation::new(run_id, self.local, 0).with_peers(targets);
            self.step = ResendStep::Send(run_id, owed, seen);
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
