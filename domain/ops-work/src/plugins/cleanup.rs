//! Deletes plugin rows that are no longer needed: gap counts past the dedup retention on senders
//! and receivers, and the replay, waiting, gap and create key rows of removed installs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{
    PLUGIN_CREATES_KEYSPACE, PLUGIN_GAPS_KEYSPACE, PLUGIN_QUEUE_KEYSPACE, PLUGIN_REPLAYS_KEYSPACE,
    PLUGIN_WAITING_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::plugin_installs::InstallState;
use aruna_core::plugin_runs::{DEDUP_RETENTION_MS, GapRow, RECEIVER_GAP};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use std::collections::BTreeMap;

use ulid::Ulid;

use super::install::{config_answer, config_call};
use super::rows::{Rows, Scan, StoreError, decode, delete_call, done, seen_delete};
use aruna_core::rows::SettleRowsOperation;

#[derive(Debug, PartialEq)]
pub struct SweepEvents {
    realm_id: RealmId,
    installs: BTreeMap<Ulid, Standing>,
    now_ms: u64,
    phase: SweepPhase,
    /// Deletes still to send before the next table, last first.
    deletes: Vec<IoCall>,
    dropped: usize,
}

/// How a row's install stands in the realm config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Kept,
    Removing,
    Absent,
}

#[derive(Debug, PartialEq)]
enum SweepPhase {
    Scanning(Table, Scan),
    /// Reads the installs again for a page with rows of one the list lacks.
    Listing(Table, Rows, SweepNext),
    /// Sends the deletes of one page; the same table goes on, or the next table follows.
    Deleting(SweepNext),
    /// The sweep ended; another answer is refused.
    Finished,
}

/// Where a sweep goes once a page's deletes are sent.
#[derive(Debug, PartialEq)]
enum SweepNext {
    Page(Table, Scan),
    Table(Option<Table>),
}

impl Operation for SweepEvents {
    type Output = usize;
    type Error = StoreError;

    /// A removed install never comes back, and gap rows go only as they were read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<usize>, StoreError> {
        match &self.phase {
            SweepPhase::Scanning(_, scan) => Ok(Next::Call(scan.ask())),
            _ => Err(StoreError::Message("swept twice".into())),
        }
    }

    fn next(&mut self, answer: IoResult) -> Result<Next<usize>, StoreError> {
        match std::mem::replace(&mut self.phase, SweepPhase::Finished) {
            SweepPhase::Finished => Err(StoreError::Message("swept twice".into())),
            SweepPhase::Deleting(next) => {
                match answer {
                    IoResult::Child(_) => answer.child::<(), IoError>()??,
                    answer => done(answer)?,
                }
                Ok(self.advance(next))
            }
            SweepPhase::Scanning(table, mut scan) => {
                // Each page is reduced and deleted before the next one is read.
                let (rows, more) = scan.page(answer)?;
                let next = match more {
                    true => SweepNext::Page(table, scan),
                    false => SweepNext::Table(table.after()),
                };
                if self.lists_again(table, &rows) {
                    self.phase = SweepPhase::Listing(table, rows, next);
                    return Ok(Next::Call(config_call(self.realm_id)));
                }
                Ok(self.reduce(table, rows, next))
            }
            // An install is listed before its first row is written, so a list read after the rows
            // names every install that still has a use for them.
            SweepPhase::Listing(table, rows, next) => {
                let config = config_answer(answer);
                let config = config.map_err(|error| StoreError::Message(error.to_string()))?;
                self.installs = standings(&config);
                Ok(self.reduce(table, rows, next))
            }
        }
    }
}

impl SweepEvents {
    fn standing(&self, install_id: Ulid) -> Standing {
        (self.installs.get(&install_id).copied()).unwrap_or(Standing::Absent)
    }

    /// Whether rows of `table` that go with an absent install name one.
    fn lists_again(&self, table: Table, rows: &Rows) -> bool {
        let at = match table {
            Table::Replays => 1,
            Table::Creates => 0,
            Table::Waiting | Table::Gaps => return false,
        };
        let absent = |key: &[u8]| self.standing(install_at(key, at)) == Standing::Absent;
        rows.iter().any(|(key, _)| absent(key))
    }

    /// Starts the deletes of one page, then goes on with `next`.
    fn reduce(&mut self, table: Table, rows: Rows, next: SweepNext) -> Next<usize> {
        let (mut deletes, dropped) = self.dropped(table, rows);
        self.dropped += dropped;
        deletes.reverse();
        self.deletes = deletes;
        self.advance(next)
    }

    /// The deletes of one table's rows, in order, and how many rows go as far as it is known now.
    fn dropped(&self, table: Table, rows: Rows) -> (Vec<IoCall>, usize) {
        match table {
            Table::Replays => {
                let keys = (rows.into_iter().map(|(key, _)| key))
                    .filter(|key| self.standing(install_at(key, 1)) != Standing::Kept)
                    .map(|key| (PLUGIN_REPLAYS_KEYSPACE, key));
                counted_delete(keys.collect())
            }
            Table::Waiting => {
                let keys: Vec<_> = (rows.into_iter().map(|(key, _)| key))
                    .filter(|key| self.standing(install_at(key, 0)) == Standing::Removing)
                    .collect();
                let queue = (keys.iter()).map(|key| (PLUGIN_QUEUE_KEYSPACE, key.clone()));
                let queue = delete_call(queue.collect());
                let waiting = (keys.into_iter()).map(|key| (PLUGIN_WAITING_KEYSPACE, key));
                let (waiting, count) = counted_delete(waiting.collect());
                (std::iter::once(queue).chain(waiting).collect(), count)
            }
            Table::Gaps => {
                let keys = (rows.into_iter()).filter(|(key, value)| {
                    let expired = decode::<GapRow>(value).is_ok_and(|row| {
                        self.now_ms > row.latest_ms.saturating_add(DEDUP_RETENTION_MS)
                    });
                    // A sender row starts with the install id, a receiver row with the sender's
                    // 32 bytes.
                    let at = match key.first() == Some(&RECEIVER_GAP) {
                        true => 33,
                        false => 1,
                    };
                    expired || self.standing(install_at(key, at)) == Standing::Removing
                });
                // A gap counted again since the page was read stays.
                let gaps: Vec<_> = keys
                    .map(|(key, seen)| seen_delete(PLUGIN_GAPS_KEYSPACE, key, seen))
                    .collect();
                let count = gaps.len();
                (vec![SettleRowsOperation::new(gaps).into_call()], count)
            }
            Table::Creates => {
                let keys = (rows.into_iter())
                    .filter(|(key, _)| self.standing(install_at(key, 0)) != Standing::Kept);
                let keys = keys.map(|(key, _)| (PLUGIN_CREATES_KEYSPACE, key));
                counted_delete(keys.collect())
            }
        }
    }

    /// The next delete, or the next page or table once every delete was sent.
    fn advance(&mut self, next: SweepNext) -> Next<usize> {
        if let Some(delete) = self.deletes.pop() {
            self.phase = SweepPhase::Deleting(next);
            return Next::Call(delete);
        }
        let (table, scan) = match next {
            SweepNext::Page(table, scan) => (table, scan),
            SweepNext::Table(Some(table)) => (table, table.scan()),
            SweepNext::Table(None) => return Next::Done(self.dropped),
        };
        let ask = scan.ask();
        self.phase = SweepPhase::Scanning(table, scan);
        Next::Call(ask)
    }
}

/// Deletes the rows this node no longer needs; returns how many. Replay and create key rows go
/// once their install is absent or removing, as only this node wrote them; waiting and reported
/// rows go only while it is removing, as a receiver may not have the install record yet.
pub fn sweep_events(config: &RealmConfigDocument, now_ms: u64) -> SweepEvents {
    SweepEvents {
        realm_id: config.realm_id,
        installs: standings(config),
        now_ms,
        phase: SweepPhase::Scanning(Table::Replays, Table::Replays.scan()),
        deletes: Vec::new(),
        dropped: 0,
    }
}

fn standings(config: &RealmConfigDocument) -> BTreeMap<Ulid, Standing> {
    (config.installs.iter())
        .map(|install| {
            let standing = match install.state == InstallState::Removing {
                true => Standing::Removing,
                false => Standing::Kept,
            };
            (install.install_id, standing)
        })
        .collect()
}

/// The tables a sweep reads, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Table {
    Replays,
    Waiting,
    Gaps,
    Creates,
}

impl Table {
    fn scan(self) -> Scan {
        let space = match self {
            Table::Replays => PLUGIN_REPLAYS_KEYSPACE,
            Table::Waiting => PLUGIN_WAITING_KEYSPACE,
            Table::Gaps => PLUGIN_GAPS_KEYSPACE,
            Table::Creates => PLUGIN_CREATES_KEYSPACE,
        };
        Scan::new(space, Vec::new())
    }

    fn after(self) -> Option<Table> {
        match self {
            Table::Replays => Some(Table::Waiting),
            Table::Waiting => Some(Table::Gaps),
            Table::Gaps => Some(Table::Creates),
            Table::Creates => None,
        }
    }
}

fn install_at(key: &[u8], at: usize) -> Ulid {
    Ulid::from_bytes(
        key.get(at..at + 16)
            .and_then(|id| id.try_into().ok())
            .unwrap_or_default(),
    )
}

fn counted_delete(keys: Vec<(&'static str, Vec<u8>)>) -> (Vec<IoCall>, usize) {
    let count = keys.len();
    (vec![delete_call(keys)], count)
}

#[cfg(test)]
#[path = "cleanup_tests.rs"]
mod tests;
