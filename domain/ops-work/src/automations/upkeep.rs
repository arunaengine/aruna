//! Periodic automation upkeep: prunes expired counters, dedup rows, old kept events and repairs
//! automation service accounts when they drift from their records.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rows::{SettleRowsOperation, SettledRow};
use std::time::Duration;

use aruna_core::automation::keys::{KEPT_ROW, REPLAY_ROW, SEEN_ROW, USAGE_ROW, record_prefix};
use aruna_core::automation::record::{Automation, KeptEvent};
use aruna_core::automation::usage::{count_u64, counter_ended};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::AUTOMATIONS_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, Value};
use tracing::{debug, warn};

use super::AutomationError;
use super::identity::SyncIdentityOperation;
use super::start::parse_replay;
use crate::applets::AppletError;
use crate::applets::upkeep::{UpkeepOperation as AppletUpkeep, UpkeepReport as AppletUpkeepReport};

/// How often a node keeps its hosted applets and automation records.
pub const UPKEEP_INTERVAL: Duration = Duration::from_secs(300);

const RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpkeepReport {
    pub pruned_counters: usize,
    pub pruned_seen: usize,
    pub pruned_kept: usize,
    pub repaired: usize,
}

#[derive(Debug, PartialEq)]
enum UpkeepPhase {
    Counters(Option<Key>),
    Seen(Option<Key>),
    Kept(Option<Key>),
    Replay(Option<Key>),
    /// The deletes of one page, counted as this kind; the phase goes on after them.
    DeleteBatch(Pruned, Box<UpkeepPhase>),
    Records(Option<Key>),
    /// The sync of an automation that was read at this revision.
    Sync(u64),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pruned {
    Counters,
    Seen,
    Kept,
}

/// Sweeps expired automation rows and repairs any drifted automation service accounts.
#[derive(Debug, PartialEq)]
pub struct AutoUpkeepOperation {
    local: (NodeId, RealmId),
    now_ms: u64,
    repair: Vec<Automation>,
    report: UpkeepReport,
    phase: UpkeepPhase,
}

impl AutoUpkeepOperation {
    pub fn new(local: (NodeId, RealmId), now_ms: u64) -> Self {
        Self {
            local,
            now_ms,
            repair: Vec::new(),
            report: UpkeepReport::default(),
            phase: UpkeepPhase::Counters(None),
        }
    }

    fn page(prefix: Key, after: Option<Key>) -> Next<UpkeepReport> {
        Next::Call(IoCall::Page {
            space: AUTOMATIONS_KEYSPACE,
            prefix,
            after,
            limit: 256,
        })
    }

    fn next_repair(&mut self) -> Next<UpkeepReport> {
        if let Some(auto) = self.repair.pop() {
            self.phase = UpkeepPhase::Sync(auto.revision);
            return Next::Call(IoCall::child(SyncIdentityOperation::new(&auto, self.local)));
        }
        Next::Done(self.report)
    }

    fn continue_phase(&mut self, next: UpkeepPhase) -> Next<UpkeepReport> {
        match next {
            UpkeepPhase::Counters(after) => {
                self.phase = UpkeepPhase::Counters(after.clone());
                Self::page(Key::from(vec![USAGE_ROW]), after)
            }
            UpkeepPhase::Seen(after) => {
                self.phase = UpkeepPhase::Seen(after.clone());
                Self::page(Key::from(vec![SEEN_ROW]), after)
            }
            UpkeepPhase::Kept(after) => {
                self.phase = UpkeepPhase::Kept(after.clone());
                Self::page(Key::from(vec![KEPT_ROW]), after)
            }
            UpkeepPhase::Replay(after) => {
                self.phase = UpkeepPhase::Replay(after.clone());
                Self::page(Key::from(vec![REPLAY_ROW]), after)
            }
            UpkeepPhase::Records(after) => {
                self.phase = UpkeepPhase::Records(after.clone());
                Self::page(record_prefix(), after)
            }
            _ => self.next_repair(),
        }
    }
}

impl Operation for AutoUpkeepOperation {
    type Output = UpkeepReport;
    type Error = AutomationError;

    fn first(&mut self) -> Result<Next<UpkeepReport>, AutomationError> {
        Ok(Self::page(Key::from(vec![USAGE_ROW]), None))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<UpkeepReport>, AutomationError> {
        let cutoff = self.now_ms.saturating_sub(RETENTION_MS);
        match std::mem::replace(&mut self.phase, UpkeepPhase::Sync(0)) {
            UpkeepPhase::Counters(_) => {
                let (rows, next) = result.page()?;
                let dead: Vec<_> = rows
                    .into_iter()
                    .filter(|(k, _)| counter_ended(k, self.now_ms))
                    .map(seen_row)
                    .collect();
                let follow = match next {
                    Some(after) => UpkeepPhase::Counters(Some(after)),
                    None => UpkeepPhase::Seen(None),
                };
                if !dead.is_empty() {
                    self.phase = UpkeepPhase::DeleteBatch(Pruned::Counters, Box::new(follow));
                    return Ok(Next::Call(SettleRowsOperation::new(dead).counted()));
                }
                Ok(self.continue_phase(follow))
            }
            UpkeepPhase::Seen(_) => {
                let (rows, next) = result.page()?;
                let dead: Vec<_> = rows
                    .into_iter()
                    .filter(|(_, v)| count_u64(Some(v)) < cutoff)
                    .map(seen_row)
                    .collect();
                let follow = match next {
                    Some(after) => UpkeepPhase::Seen(Some(after)),
                    None => UpkeepPhase::Kept(None),
                };
                if !dead.is_empty() {
                    self.phase = UpkeepPhase::DeleteBatch(Pruned::Seen, Box::new(follow));
                    return Ok(Next::Call(SettleRowsOperation::new(dead).counted()));
                }
                Ok(self.continue_phase(follow))
            }
            UpkeepPhase::Kept(_) => {
                let (rows, next) = result.page()?;
                let dead: Vec<_> = rows
                    .into_iter()
                    .filter(|(_, v)| {
                        KeptEvent::from_bytes(v).is_ok_and(|ev| ev.kept_at_ms < cutoff)
                    })
                    .map(seen_row)
                    .collect();
                let follow = match next {
                    Some(after) => UpkeepPhase::Kept(Some(after)),
                    None => UpkeepPhase::Replay(None),
                };
                if !dead.is_empty() {
                    self.phase = UpkeepPhase::DeleteBatch(Pruned::Kept, Box::new(follow));
                    return Ok(Next::Call(SettleRowsOperation::new(dead).counted()));
                }
                Ok(self.continue_phase(follow))
            }
            UpkeepPhase::Replay(_) => {
                let (rows, next) = result.page()?;
                let dead: Vec<_> = rows
                    .into_iter()
                    .filter(|(_, v)| parse_replay(v).is_some_and(|(_, at)| at < cutoff))
                    .map(seen_row)
                    .collect();
                let follow = match next {
                    Some(after) => UpkeepPhase::Replay(Some(after)),
                    None => UpkeepPhase::Records(None),
                };
                if !dead.is_empty() {
                    self.phase = UpkeepPhase::DeleteBatch(Pruned::Seen, Box::new(follow));
                    return Ok(Next::Call(SettleRowsOperation::new(dead).counted()));
                }
                Ok(self.continue_phase(follow))
            }
            UpkeepPhase::DeleteBatch(kind, follow) => {
                let count = result.child::<usize, IoError>()??;
                match kind {
                    Pruned::Counters => self.report.pruned_counters += count,
                    Pruned::Seen => self.report.pruned_seen += count,
                    Pruned::Kept => self.report.pruned_kept += count,
                }
                Ok(self.continue_phase(*follow))
            }
            UpkeepPhase::Records(_) => {
                let (rows, next) = result.page()?;
                for (_, value) in rows {
                    let auto = Automation::from_bytes(&value)?;
                    // One in step may hold rights that only an ended firing needed.
                    let holds = auto.needs_identity_sync() || auto.role_id.is_some();
                    if holds && auto.granter().is_some() {
                        self.repair.push(auto);
                    }
                }
                match next {
                    Some(after) => Ok(self.continue_phase(UpkeepPhase::Records(Some(after)))),
                    None => Ok(self.next_repair()),
                }
            }
            UpkeepPhase::Sync(revision) => {
                let synced = result.child::<Automation, AutomationError>()?;
                if synced.is_ok_and(|auto| auto.revision != revision) {
                    self.report.repaired += 1;
                }
                Ok(self.next_repair())
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimerStep {
    Applets,
    Automations,
}

/// Runs hosted applet upkeep followed by automation upkeep for the `RunAppletUpkeep` timer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpkeepTimerOperation {
    local: (NodeId, RealmId),
    now_ms: u64,
    step: TimerStep,
}

impl UpkeepTimerOperation {
    pub fn new(local: (NodeId, RealmId), now_ms: u64) -> Self {
        Self {
            local,
            now_ms,
            step: TimerStep::Applets,
        }
    }
}

impl Operation for UpkeepTimerOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        self.step = TimerStep::Applets;
        Ok(Next::Call(IoCall::child(AppletUpkeep::new(
            self.local,
            self.now_ms,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match std::mem::replace(&mut self.step, TimerStep::Automations) {
            TimerStep::Applets => {
                match result.child::<AppletUpkeepReport, AppletError>()? {
                    Ok(report) => debug!(?report, "Kept the hosted applets"),
                    Err(error) => warn!(%error, "Applet upkeep failed"),
                }
                Ok(Next::Call(IoCall::child(AutoUpkeepOperation::new(
                    self.local,
                    self.now_ms,
                ))))
            }
            TimerStep::Automations => {
                match result.child::<UpkeepReport, AutomationError>()? {
                    Ok(report) => debug!(?report, "Pruned automation records and kept events"),
                    Err(error) => warn!(%error, "Automation upkeep failed"),
                }
                Ok(Next::Done(()))
            }
        }
    }
}

/// One row as its page read it, to delete while it is unchanged.
fn seen_row((key, seen): (Key, Value)) -> SettledRow {
    SettledRow {
        space: AUTOMATIONS_KEYSPACE,
        key,
        seen,
        write: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::types::Value;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_runner::testing::{assert_serial, write_entries};

    // An event seen again while its old mark expires keeps the new mark.
    #[tokio::test]
    async fn renewed_mark_stays() {
        let mark = |at: u64| {
            let value = Value::from(at.to_be_bytes().to_vec());
            (AUTOMATIONS_KEYSPACE, Key::from(vec![SEEN_ROW, 1]), value)
        };
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let upkeep = async |context: DriverContext| {
            let upkeep = AutoUpkeepOperation::new((node, RealmId([1; 32])), RETENTION_MS + 9);
            drive(upkeep, &context).await.unwrap();
        };
        let renew = async |context: DriverContext| {
            write_entries(&context.storage_handle, vec![mark(u64::MAX)]).await;
        };
        assert_serial(&[mark(1)], upkeep, renew).await;
    }

    // A replay that is renewed during the upkeep stays as well.
    #[tokio::test]
    async fn renewed_replay_stays() {
        let replay = |at: u64| {
            let value = [0, 0, at].map(u64::to_be_bytes).concat();
            let key = Key::from(vec![REPLAY_ROW, 1]);
            (AUTOMATIONS_KEYSPACE, key, Value::from(value))
        };
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let upkeep = async |context: DriverContext| {
            let upkeep = AutoUpkeepOperation::new((node, RealmId([1; 32])), RETENTION_MS + 9);
            drive(upkeep, &context).await.unwrap();
        };
        let renew = async |context: DriverContext| {
            write_entries(&context.storage_handle, vec![replay(u64::MAX)]).await;
        };
        assert_serial(&[replay(1)], upkeep, renew).await;
    }
}
