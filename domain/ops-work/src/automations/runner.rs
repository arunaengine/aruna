//! Advances active automation firings through their pinned DAG with conditional updates,
//! cross-firing workflow slot accounting, feature switches, child cancel retry and recovery.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::automation::firing::Firing;
use aruna_core::automation::record::Automation;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use tracing::{debug, warn};
use ulid::Ulid;

use super::firing_commit::{FiringCommitResult, FiringDelta};
use super::matcher::{MatchCursor, MatchEventsOperation, MatchReport};
use super::schedule::{
    ClaimRecovery, DispatchPlan, NextAction, ReconcileAction, RecoveryStep, RunTrack, StepPhase,
    build_poll_deltas, build_stage_dispatch, cancel_reply_delta, claim_recovery_call, decode_pair,
    drop_active_call, firing_commit_call, first_stranded_claim, load_pair_call, poll_reads_call,
    polled_runs, resolve_claim_recovery, resolve_reconciled_run, stage_outcome_delta,
    start_run_delta,
};
use super::timer::{TickTimersOperation, TimerReport};
use super::{AutomationError, active_page};

/// Idle wait between automation ticks when neither matching nor stepping made progress.
pub const TICK_IDLE: Duration = Duration::from_secs(2);
/// Short wait between automation ticks while events or firings are actively advancing.
pub const TICK_BUSY: Duration = Duration::from_millis(200);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StepReport {
    pub checked: usize,
    pub advanced: usize,
    pub finished: usize,
}

/// Drives every active automation firing one tick forward on `local`.
#[derive(Debug, PartialEq)]
pub struct StepFiringsOperation {
    local: (NodeId, RealmId),
    track: RunTrack,
    auto: Option<Automation>,
    firing: Option<Firing>,
    report: StepReport,
    phase: StepPhase,
}

impl Operation for StepFiringsOperation {
    type Output = StepReport;
    type Error = AutomationError;

    /// An active row is written with its firing, and a removed firing never comes back.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<StepReport>, AutomationError> {
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.local.1,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<StepReport>, AutomationError> {
        match std::mem::replace(&mut self.phase, StepPhase::Active) {
            StepPhase::Config => {
                self.track.config = result.child::<RealmConfigDocument, GetConfigError>()?.ok();
                self.phase = StepPhase::Active;
                Ok(Next::Call(active_page(None)))
            }
            StepPhase::Active => {
                let (rows, next) = result.page()?;
                self.track.collect_active(rows);
                if let Some(after) = next {
                    self.phase = StepPhase::Active;
                    return Ok(Next::Call(active_page(Some(after))));
                }
                self.count_batch(0)
            }
            StepPhase::CountRuns(offset) => {
                self.track.tally_active_runs(result.values()?);
                self.count_batch(offset)
            }
            StepPhase::LoadPair(firing_id, _) => {
                let Some((auto, firing)) = decode_pair(result.values()?)? else {
                    self.phase = StepPhase::DropActive(firing_id);
                    return Ok(Next::Call(drop_active_call(firing_id)));
                };
                self.report.checked += 1;
                (self.auto, self.firing) = (Some(auto), Some(firing));
                self.continue_after_load()
            }
            StepPhase::RecoverClaim(claim) => {
                let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                match resolve_claim_recovery(claim, firing, self.local, result, &mut self.track)? {
                    RecoveryStep::Commit(call) => {
                        self.phase = StepPhase::CommitRecovery(false);
                        Ok(Next::Call(call))
                    }
                    RecoveryStep::ReconcileRun(idx, call) => {
                        self.phase = StepPhase::ReconcileRun(idx);
                        Ok(Next::Call(call))
                    }
                }
            }
            StepPhase::ReconcileRun(idx) => {
                let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                match resolve_reconciled_run(idx, firing, result, &mut self.track)? {
                    ReconcileAction::Commit(delta, terminal) => {
                        self.tx_step(delta, StepPhase::CommitRecovery(terminal))
                    }
                    ReconcileAction::Defer => self.continue_after_load(),
                }
            }
            StepPhase::CommitRecovery(terminal) => {
                let child = self.take_tx(result)?.1.into_iter().next();
                match (terminal, child) {
                    (false, Some((idx, run_id))) => {
                        let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?;
                        let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                        let action = self
                            .track
                            .retry_cancel_action(auto, firing, self.local, idx, run_id);
                        self.apply_action(action)
                    }
                    _ => self.continue_after_load(),
                }
            }
            StepPhase::PollRuns(polling) => {
                let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                let deltas = build_poll_deltas(polling, result.values()?, firing)?;
                match deltas.is_empty() {
                    true => self.evaluate_current(),
                    false => self.tx_step(
                        FiringDelta::Poll(deltas),
                        StepPhase::CommitPoll(firing.active_runs()),
                    ),
                }
            }
            StepPhase::CommitPoll(before) => {
                self.take_tx(result)?;
                // A concurrent cancellation can leave a polled stage in flight.
                let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                if let Some(count) = self.track.active_runs.get_mut(&firing.automation_id) {
                    let released = before.saturating_sub(firing.active_runs());
                    *count = count.saturating_sub(released);
                }
                self.evaluate_current()
            }
            StepPhase::Evaluate | StepPhase::CommitCancel | StepPhase::ReleaseRun => {
                self.take_tx(result)?;
                self.dispatch_next()
            }
            StepPhase::RetryCancel(idx, run_id) => {
                let delta = cancel_reply_delta(idx, run_id, result)?;
                self.tx_step(delta, StepPhase::CommitCancel)
            }
            StepPhase::Claim(work) => {
                if !self.take_tx(result)?.0 {
                    return self.dispatch_next();
                }
                let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?.clone();
                let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?.clone();
                match build_stage_dispatch(work, auto, firing, self.local)? {
                    DispatchPlan::StartRun(idx, call) => {
                        self.phase = StepPhase::StartRun(idx);
                        Ok(Next::Call(call))
                    }
                    DispatchPlan::RunStage(idx, call) => {
                        self.phase = StepPhase::RunStage(idx);
                        Ok(Next::Call(call))
                    }
                    DispatchPlan::Commit(delta) => self.tx_step(delta, StepPhase::CommitRun),
                }
            }
            StepPhase::StartRun(idx) => {
                let aid = self
                    .firing
                    .as_ref()
                    .ok_or(IoError::Unfinished)?
                    .automation_id;
                let (delta, next) = start_run_delta(idx, aid, result, &mut self.track)?;
                self.tx_step(delta, next)
            }
            StepPhase::CommitRun => match self.take_tx(result)?.1.into_iter().next() {
                Some((idx, run_id)) => {
                    let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?;
                    let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
                    let action = self
                        .track
                        .retry_cancel_action(auto, firing, self.local, idx, run_id);
                    self.apply_action(action)
                }
                None => self.evaluate_current(),
            },
            StepPhase::RunStage(idx) => {
                let (delta, stop) = stage_outcome_delta(idx, result)?;
                self.tx_step(delta, StepPhase::CommitOutcome(stop))
            }
            StepPhase::CommitOutcome(stop_after) => {
                self.take_tx(result)?;
                if self.firing.as_ref().is_some_and(|f| f.state.is_terminal()) {
                    self.report.finished += 1;
                    return self.next_firing();
                }
                if stop_after {
                    self.next_firing()
                } else {
                    self.evaluate_current()
                }
            }
            StepPhase::DropActive(_) => {
                result.done()?;
                self.next_firing()
            }
        }
    }
}

impl StepFiringsOperation {
    pub fn new(local: (NodeId, RealmId)) -> Self {
        Self {
            local,
            track: RunTrack::default(),
            auto: None,
            firing: None,
            report: StepReport::default(),
            phase: StepPhase::Config,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.track.disabled_features = disabled;
        self
    }

    fn tx_step(
        &mut self,
        delta: FiringDelta,
        phase: StepPhase,
    ) -> Result<Next<StepReport>, AutomationError> {
        let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
        self.phase = phase;
        Ok(Next::Call(firing_commit_call(firing, delta)))
    }

    fn take_tx(&mut self, result: IoResult) -> Result<(bool, Vec<(usize, Ulid)>), AutomationError> {
        let tx = result.child::<FiringCommitResult, AutomationError>()??;
        if tx.changed {
            self.report.advanced += 1;
        }
        self.firing = Some(tx.firing);
        Ok((tx.claimed, tx.child_runs))
    }

    fn count_batch(&mut self, offset: usize) -> Result<Next<StepReport>, AutomationError> {
        let Some((end, call)) = self.track.count_batch_call(offset) else {
            return self.next_firing();
        };
        self.phase = StepPhase::CountRuns(end);
        Ok(Next::Call(call))
    }

    fn next_firing(&mut self) -> Result<Next<StepReport>, AutomationError> {
        let Some((firing_id, auto_id)) = self.track.queue.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.report)));
        };
        (self.auto, self.firing) = (None, None);
        self.phase = StepPhase::LoadPair(firing_id, auto_id);
        Ok(Next::Call(load_pair_call(auto_id, firing_id)))
    }

    fn evaluate_current(&mut self) -> Result<Next<StepReport>, AutomationError> {
        let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?;
        let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
        let delta = self.track.evaluate_delta(auto, firing);
        self.tx_step(delta, StepPhase::Evaluate)
    }

    fn apply_action(&mut self, action: NextAction) -> Result<Next<StepReport>, AutomationError> {
        match action {
            NextAction::Finished => {
                self.report.finished += 1;
                self.next_firing()
            }
            NextAction::NextFiring => self.next_firing(),
            NextAction::Call(phase, call) => {
                self.phase = phase;
                Ok(Next::Call(call))
            }
            NextAction::Tx(phase, delta) => self.tx_step(delta, phase),
        }
    }

    fn continue_after_load(&mut self) -> Result<Next<StepReport>, AutomationError> {
        let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?;
        let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
        if let Some(mut claim) = first_stranded_claim(firing, &self.track.deferred) {
            if let Some(call) = claim_recovery_call(&mut claim, auto, firing) {
                self.phase = StepPhase::RecoverClaim(claim);
                return Ok(Next::Call(call));
            }
            if let ClaimRecovery::RunIdem { idx, .. } = claim {
                if let Some(count) = self.track.active_runs.get_mut(&firing.automation_id) {
                    *count = count.saturating_sub(1);
                }
                return self.tx_step(
                    FiringDelta::ReleaseStage(idx),
                    StepPhase::CommitRecovery(false),
                );
            }
        }
        let polling = polled_runs(firing);
        if polling.is_empty() {
            return self.evaluate_current();
        }
        let call = poll_reads_call(&polling);
        self.phase = StepPhase::PollRuns(polling);
        Ok(Next::Call(call))
    }

    fn dispatch_next(&mut self) -> Result<Next<StepReport>, AutomationError> {
        let auto = self.auto.as_ref().ok_or(IoError::Unfinished)?;
        let firing = self.firing.as_ref().ok_or(IoError::Unfinished)?;
        let action = self.track.plan_next(auto, firing, self.local);
        self.apply_action(action)
    }
}

/// Output of one automation timer tick, carrying the bounded journal cursor to the next turn.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TickOutcome {
    pub busy: bool,
    pub next_cursor: Option<MatchCursor>,
}

/// Runs automation journal matching, schedule ticks and DAG firing advancement for
/// `TickAutomations`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AutomationTickOperation {
    local: (NodeId, RealmId),
    disabled_features: BTreeSet<Feature>,
    cursor: Option<MatchCursor>,
    busy: bool,
    step: TickStep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TickStep {
    Match,
    Timers,
    Step,
}

impl Operation for AutomationTickOperation {
    type Output = TickOutcome;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<TickOutcome>, IoError> {
        self.step = TickStep::Match;
        let matcher = MatchEventsOperation::new(self.local.1)
            .with_disabled_features(self.disabled_features.clone())
            .with_cursor(self.cursor.clone());
        Ok(Next::Call(IoCall::child(matcher)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<TickOutcome>, IoError> {
        match self.step {
            TickStep::Match => {
                match result.child::<MatchReport, AutomationError>()? {
                    Ok(report) => {
                        let progressed = report.scanned > report.deferred
                            || report.fired > 0
                            || report.skipped > 0;
                        self.cursor = report.next_cursor.clone();
                        if progressed || self.cursor.is_some() {
                            self.busy = true;
                            debug!(?report, "Matched automation journal events");
                        }
                    }
                    Err(error) => warn!(%error, "Automation event matching failed"),
                }
                self.step = TickStep::Timers;
                let timers = TickTimersOperation::new(self.local.1)
                    .with_disabled_features(self.disabled_features.clone());
                Ok(Next::Call(IoCall::child(timers)))
            }
            TickStep::Timers => {
                match result.child::<TimerReport, AutomationError>()? {
                    Ok(report) if report.fired > 0 || report.skipped > 0 => {
                        self.busy = true;
                        debug!(?report, "Processed scheduled automation triggers");
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Automation schedule tick failed"),
                }
                self.step = TickStep::Step;
                let stepper = StepFiringsOperation::new(self.local)
                    .with_disabled_features(self.disabled_features.clone());
                Ok(Next::Call(IoCall::child(stepper)))
            }
            TickStep::Step => {
                match result.child::<StepReport, AutomationError>()? {
                    Ok(report) if report.advanced > 0 || report.finished > 0 => {
                        self.busy = true;
                        debug!(?report, "Advanced active automation firings");
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Automation firing step failed"),
                }
                Ok(Next::Done(TickOutcome {
                    busy: self.busy,
                    next_cursor: self.cursor.take(),
                }))
            }
        }
    }
}

impl AutomationTickOperation {
    pub fn new(local: (NodeId, RealmId), disabled_features: BTreeSet<Feature>) -> Self {
        Self {
            local,
            disabled_features,
            cursor: None,
            busy: false,
            step: TickStep::Match,
        }
    }

    pub fn with_cursor(mut self, cursor: Option<MatchCursor>) -> Self {
        self.cursor = cursor;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;

    #[test]
    fn retains_cursor_error() {
        let realm = RealmId([9; 32]);
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let saved = MatchCursor {
            after: vec![1, 2, 3],
            end_key: vec![4, 5, 6],
        };
        let mut op = AutomationTickOperation::new((node, realm), BTreeSet::new())
            .with_cursor(Some(saved.clone()));
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
        assert!(matches!(
            op.next(IoResult::Child(ChildOutcome::new(Err::<
                MatchReport,
                AutomationError,
            >(
                AutomationError::Storage("transient".into())
            )))),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(matches!(
            op.next(IoResult::Child(ChildOutcome::new(Ok::<
                TimerReport,
                AutomationError,
            >(
                TimerReport::default()
            )))),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let done = op
            .next(IoResult::Child(ChildOutcome::new(Ok::<
                StepReport,
                AutomationError,
            >(
                StepReport::default()
            ))))
            .unwrap();
        assert_eq!(
            done,
            Next::Done(TickOutcome {
                busy: false,
                next_cursor: Some(saved),
            })
        );
    }
}
