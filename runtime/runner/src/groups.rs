//! Runs effect groups for the effect loop: all-at-once groups, windows, sets and member deadlines.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_blob::blob::group::GroupHold;
use aruna_core::effects::{Effect, EffectGroup, GroupForm, StorageEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::types::Effects;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use std::collections::VecDeque;
use std::task::{Context, Poll};
use tokio::time::Instant;
use tracing::{trace, warn};

use super::sets::run_set;
use super::{Dispatch, Drive, DriverContext, RunState, hold_backends, managed_effect};

/// Whether a group refuses `effect`: storage must see transaction work in emission order, and a
/// group runs only plain effects and sub operations.
fn refused_member(effect: &Effect) -> bool {
    match effect {
        Effect::Group(_) => true,
        Effect::Storage(storage_effect) => match storage_effect {
            StorageEffect::StartTransaction { .. }
            | StorageEffect::CommitTransaction { .. }
            | StorageEffect::AbortTransaction { .. }
            | StorageEffect::AddUsage { .. }
            | StorageEffect::AddCounters { .. }
            | StorageEffect::BeginUsageRebuild { .. }
            | StorageEffect::FinishUsageRebuild { .. } => true,
            StorageEffect::Read { txn_id, .. }
            | StorageEffect::BatchRead { txn_id, .. }
            | StorageEffect::Write { txn_id, .. }
            | StorageEffect::BatchWrite { txn_id, .. }
            | StorageEffect::Delete { txn_id, .. }
            | StorageEffect::BatchDelete { txn_id, .. }
            | StorageEffect::Iter { txn_id, .. }
            | StorageEffect::IterRange { txn_id, .. }
            | StorageEffect::Last { txn_id, .. }
            | StorageEffect::VaultWrite { txn_id, .. }
            | StorageEffect::VaultRead { txn_id, .. }
            | StorageEffect::VaultDelete { txn_id, .. } => txn_id.is_some(),
            StorageEffect::SyncAll
            | StorageEffect::RealmOpen(_)
            | StorageEffect::CompilePolicies(_) => false,
        },
        _ => false,
    }
}

/// When group members stop: at `at` every member still running ends as unfinished, except a
/// managed one while `protect_managed` holds, as for a single effect.
#[derive(Clone, Copy)]
pub(super) struct MemberStop {
    pub(super) at: Option<Instant>,
    pub(super) protect_managed: bool,
}

/// The members of one group: waiting ones in emission order and at most `limit` running. Each
/// started member keeps its backend hold in the run state until the parent operation ends.
pub(super) struct GroupRun<'a> {
    dispatch: Box<Dispatch<'a>>,
    context: &'a DriverContext,
    stop: MemberStop,
    limit: usize,
    added: usize,
    waiting: VecDeque<(usize, Effect)>,
    running: FuturesUnordered<BoxFuture<'a, (usize, GroupResult)>>,
    /// Pure delay members, dropped once a window's operation has already completed.
    delays: FuturesUnordered<BoxFuture<'a, (usize, GroupResult)>>,
}

impl<'a> GroupRun<'a> {
    pub(super) fn new(
        dispatch: Box<Dispatch<'a>>,
        context: &'a DriverContext,
        limit: usize,
        stop: MemberStop,
    ) -> Self {
        Self {
            dispatch,
            context,
            stop,
            limit: limit.max(1),
            added: 0,
            waiting: VecDeque::new(),
            running: FuturesUnordered::new(),
            delays: FuturesUnordered::new(),
        }
    }

    /// Queues members; their indices continue the emission order.
    pub(super) fn add(&mut self, members: impl IntoIterator<Item = Effect>) {
        for member in members {
            self.waiting.push_back((self.added, member));
            self.added += 1;
        }
    }

    /// Starts waiting members while fewer than `limit` run.
    pub(super) fn fill(&mut self, holds: &mut Vec<GroupHold>) {
        while self.running.len() + self.delays.len() < self.limit
            && let Some((index, member)) = self.waiting.pop_front()
        {
            let delay = matches!(member, Effect::Delay(_));
            let run = self.start(index, member, holds);
            match delay {
                true => self.delays.push(run),
                false => self.running.push(run),
            }
        }
    }

    fn start(
        &self,
        index: usize,
        member: Effect,
        holds: &mut Vec<GroupHold>,
    ) -> BoxFuture<'a, (usize, GroupResult)> {
        if refused_member(&member) {
            warn!(
                index,
                "Effect group refused a transaction effect or nested group"
            );
            return Box::pin(std::future::ready((index, GroupResult::Refused)));
        }
        let protected = self.stop.protect_managed && managed_effect(&member);
        let cut_at = self.stop.at.filter(|_| !protected);
        if cut_at.is_some_and(|at| at <= Instant::now()) {
            return Box::pin(std::future::ready((index, GroupResult::Unfinished)));
        }
        hold_backends(self.context, &member, holds);
        // A started child applies the cut itself and then runs its cleanup, which a timeout here
        // would drop. A child that ends at or past the cut still counts as unfinished.
        let child = matches!(member, Effect::SubOperation(_));
        let dispatch = (self.dispatch)(member, self.stop.at);
        Box::pin(async move {
            let result = match cut_at {
                Some(at) if child => {
                    let event = dispatch.await;
                    (Instant::now() < at).then_some(event)
                }
                Some(at) => tokio::time::timeout_at(at, dispatch).await.ok(),
                None => Some(dispatch.await),
            };
            let result = result.map_or(GroupResult::Unfinished, |event| {
                GroupResult::Done(Box::new(event))
            });
            (index, result)
        })
    }

    /// Whether no member runs or waits.
    pub(super) fn idle(&self) -> bool {
        self.running.is_empty() && self.waiting.is_empty()
    }

    /// One result for each member, as long as none finished.
    pub(super) fn unfinished(&self) -> Vec<GroupResult> {
        std::iter::repeat_with(|| GroupResult::Unfinished)
            .take(self.added)
            .collect()
    }

    /// The next finished member; `None` once no member runs.
    async fn next(&mut self) -> Option<(usize, GroupResult)> {
        match (self.running.is_empty(), self.delays.is_empty()) {
            (true, true) => None,
            (false, true) => self.running.next().await,
            (true, false) => self.delays.next().await,
            (false, false) => tokio::select! {
                Some(done) = self.running.next() => Some(done),
                Some(done) = self.delays.next() => Some(done),
            },
        }
    }

    /// Drops pure delay members once the operation has finished and will ignore their wake.
    fn drop_delays(&mut self) {
        self.waiting
            .retain(|(_, member)| !matches!(member, Effect::Delay(_)));
        self.delays.clear();
    }

    pub(super) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<(usize, GroupResult)>> {
        self.running.poll_next_unpin(cx)
    }

    /// Starts nothing more and waits for the started members, which always finish or stop at
    /// their deadline, like a single effect.
    async fn drain(&mut self) {
        self.waiting.clear();
        self.delays.clear();
        while self.next().await.is_some() {}
    }
}

/// How a group ended for the effect loop.
pub(super) enum GroupEnd {
    /// The operation saw the group's last event and asked for these effects.
    Stepped(Effects),
    /// The run deadline cut members off; the loop runs the expiry path.
    Expired,
    /// The cleanup deadline cut members off; cleanup stops.
    CleanupExpired,
}

/// Runs one group for the effect loop and steps the operation with its events. Members stop at
/// the cleanup deadline after expiry, otherwise at the earlier of the run and group deadline.
pub(super) async fn run_group<'a>(
    executable: &mut dyn Drive,
    group: EffectGroup,
    dispatch: Box<Dispatch<'a>>,
    context: &'a DriverContext,
    deadline: Option<tokio::time::Instant>,
    state: &mut RunState,
) -> GroupEnd {
    let EffectGroup {
        members,
        limit,
        form,
    } = group;
    let stop = match (state.expired, form) {
        (true, _) => MemberStop {
            at: state.cleanup_deadline,
            protect_managed: false,
        },
        (false, GroupForm::All { deadline: wait }) => MemberStop {
            at: [
                deadline,
                wait.and_then(|wait| Instant::now().checked_add(wait)),
            ]
            .into_iter()
            .flatten()
            .min(),
            protect_managed: true,
        },
        (false, GroupForm::Window | GroupForm::Tasks | GroupForm::Set) => MemberStop {
            at: deadline,
            protect_managed: true,
        },
    };
    // The members of a set all run at once; the limit bounds their graph calls.
    let running = match form {
        GroupForm::Set => members.len(),
        _ => limit,
    };
    let mut run = GroupRun::new(dispatch, context, running, stop);
    run.add(members);
    trace!(members = run.added, "Running effect group");
    let expired = state.expired;
    let cut_end = match expired {
        true => GroupEnd::CleanupExpired,
        false => GroupEnd::Expired,
    };
    if let GroupForm::Window | GroupForm::Tasks = form {
        return run_window(executable, &mut run, &mut state.holds, cut_end).await;
    }
    let results = match form {
        GroupForm::Set => run_set(&mut run, &mut state.holds, context, limit).await,
        _ => run_all(&mut run, &mut state.holds).await,
    };
    // An unfinished member past the group deadline is a result; past the run deadline the
    // run has expired, as after a single effect that timed out.
    let unfinished = results
        .iter()
        .any(|result| matches!(result, GroupResult::Unfinished));
    if unfinished && (expired || deadline.is_some_and(|deadline| deadline <= Instant::now())) {
        return cut_end;
    }
    match executable.is_complete() {
        true => GroupEnd::Stepped(Effects::new()),
        false => GroupEnd::Stepped(executable.step(Event::Group(GroupEvent::Finished { results }))),
    }
}

/// Runs every member of an all-at-once group and returns the results in emission order.
pub(super) async fn run_all(
    run: &mut GroupRun<'_>,
    holds: &mut Vec<GroupHold>,
) -> Vec<GroupResult> {
    let mut results = run.unfinished();
    loop {
        run.fill(holds);
        let Some((index, result)) = run.next().await else {
            return results;
        };
        if let Some(slot) = results.get_mut(index) {
            *slot = result;
        }
    }
}

/// Steps the operation with each window member result as it arrives and adds the effects it
/// returns as new members. Once no member runs or waits, steps it with `GroupEvent::Closed`.
/// A complete operation is not stepped again; pure delays drop, other started members finish.
pub(super) async fn run_window(
    executable: &mut dyn Drive,
    run: &mut GroupRun<'_>,
    holds: &mut Vec<GroupHold>,
    cut_end: GroupEnd,
) -> GroupEnd {
    loop {
        if executable.is_complete() {
            run.drop_delays();
        }
        run.fill(holds);
        let Some((index, result)) = run.next().await else {
            break;
        };
        // Window members stop only at the run or cleanup deadline.
        if matches!(result, GroupResult::Unfinished) {
            run.drain().await;
            return cut_end;
        }
        if !executable.is_complete() {
            let effects = executable.step(Event::Group(GroupEvent::Member { index, result }));
            run.add(effects);
        }
    }
    match executable.is_complete() {
        true => GroupEnd::Stepped(Effects::new()),
        false => GroupEnd::Stepped(executable.step(Event::Group(GroupEvent::Closed))),
    }
}
