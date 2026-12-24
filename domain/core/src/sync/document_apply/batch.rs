//! Applies one causal batch of a sync topic: screens each event, buffers realm config runs, retries
//! admin events that waited for state of the same batch, and lets others wait in rows of their own.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use tracing::{debug, warn};
use ulid::Ulid;

use super::admin::{AdminFollowUp, AdminOperationPlan, ConfigRunPlan};
use super::create::PendingCreateApply;
use super::distribution::{DistributionPlan, Handled, RetryParkedPlan};
use super::events::{ApplyEventPlan, ApplyOutcome, family_target};
use super::followups::{FollowUpNode, QueuedApply};
use super::quarantine::{SupersededInfoPlan, superseded_by};
use super::reconcile::net_answer;
use super::stated::StatePlan;
use super::validate::{CheckedPlan, ConfigSnapshot, ValidateAdminPlan};
use super::waiting::{RefusedPlan, WaitPlan, WaitingEvent, waiting_key};
use super::{ApplyError, plan_call};
use crate::admin_checks::coalescible_config_op;
use crate::admin_documents::{AdminDocumentClock, AdminDocumentEvent, AdminDocumentTarget};
use crate::calls::{IoCall, IoError, IoResult, Next};
use crate::config_authority::AdminEventValidation;
use crate::deferred_topics::{DocumentSyncDependency, satisfied_dependencies, stated_dependencies};
use crate::document::{
    BatchEvent, DocumentEffect, DocumentEvent, DocumentNetEvent, DocumentTarget,
};
use crate::effects::{Effect, NetEffect};
use crate::metadata::GraphLifecycleRecord;
use crate::operation::Operation;
use crate::row_plan::{PlanRows, RowPlan};
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::record::PlacementRef;
use crate::structs::sync_quarantine::{
    SyncQuarantineIdentity, SyncQuarantineRecord, SyncRejection,
};
use crate::sync_checks::{EventScreen, screen_event};

/// What applying one batch left for the reconcile pass.
#[derive(Debug, Default, PartialEq)]
pub struct BatchOutcome {
    pub applied_targets: Vec<DocumentTarget>,
    pub rejections: Vec<SyncRejection>,
    pub pending_creates: Vec<PendingCreateApply>,
    pub graph_tombstones: Vec<GraphLifecycleRecord>,
    pub cross_topic: BTreeSet<DocumentSyncDependency>,
    pub satisfied: BTreeSet<DocumentSyncDependency>,
    pub deferred_creates: bool,
    /// Events nothing later in the batch depends on; the pass applies them in one commit.
    pub late_events: Vec<ApplyEventPlan>,
    /// A distribution snapshot could not be parked because the bound was reached.
    pub overflowed: bool,
    /// Admin events were counted or refused, so others that name them may be ready now.
    pub took_in: bool,
}

/// Applies the events of one batch in order and reports what the pass does next.
#[derive(Debug, PartialEq)]
pub struct ApplyBatchOperation {
    topic_id: irokle::TopicId,
    realm_id: RealmId,
    events: VecDeque<BatchEvent>,
    current: Option<BatchEvent>,
    outcome: BatchOutcome,
    /// Config events that apply together; the last one keys the run's follow-up row.
    run: Vec<AdminItem>,
    /// The clock of the events in `run`, which the next one may name.
    run_clock: AdminDocumentClock,
    /// The node whose drain runs the follow-ups, stored with each apply when set.
    followups: Option<FollowUpNode>,
    snapshot: Option<Arc<ConfigSnapshot>>,
    /// Events since the last one that must observe them, kept for the end of the pass.
    late: Vec<ApplyEventPlan>,
    /// How many of the next events apply at once, because a later event must observe them.
    direct: usize,
    deferred: Vec<DeferredAdmin>,
    retrying: VecDeque<DeferredAdmin>,
    still_waiting: Vec<DeferredAdmin>,
    progressed: bool,
    /// Whether the events come from their waiting rows, which they leave when they are decided.
    released: bool,
    wait: Option<Wait>,
}

#[derive(Debug, PartialEq)]
enum Wait {
    /// The buffered run was flushed before the current event applies.
    Flushed,
    /// The buffered run of another target was flushed; this event starts the next run.
    FlushedForRun(Box<AdminItem>),
    /// The last run was flushed; the deferred admin events come next.
    FlushedLast,
    Checked(Box<AdminItem>),
    /// An event applies; a node info upsert then clears the quarantine rows it made obsolete.
    Applied(Option<Box<SupersededInfoPlan>>),
    /// The obsolete quarantine rows of an applied node info upsert are dropped.
    Cleared(Box<SupersededInfoPlan>),
    /// The stored Git record of an applied event is being counted.
    GitNoted,
    AdminApplied(Box<AdminItem>),
    Synced(Option<RealmId>, Box<AdminItem>),
    Parked(Box<AdminItem>),
    Distributed(Box<AdminItem>),
    RetryChecked(Box<AdminItem>),
    RetryApplied(Box<AdminItem>),
    RetrySynced(Option<RealmId>, Box<AdminItem>),
    RetryParked(Box<AdminItem>),
    /// An event moves into its waiting row.
    Kept(Turn),
    /// The state of a whole document is installed where there is none.
    Stated(SyncQuarantineIdentity, Box<DocumentEvent>),
    /// The clocks take in refused events, which then become evidence.
    Refused(Vec<SyncRejection>, Turn),
}

/// Where the batch goes on after an event that does not count now.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Turn {
    Next,
    NextRetry,
    Finish,
}

impl Operation for ApplyBatchOperation {
    type Output = BatchOutcome;
    type Error = ApplyError;

    fn first(&mut self) -> BatchNext {
        self.advance()
    }

    fn next(&mut self, result: IoResult) -> BatchNext {
        let Some(wait) = self.wait.take() else {
            return Err(IoError::Unfinished.into());
        };
        match wait {
            Wait::Flushed => match self.flushed(result)? {
                true => self.handle_current(),
                false => self.repeat_run(None),
            },
            Wait::FlushedForRun(item) => match self.flushed(result)? {
                true => self.join_run(*item),
                false => self.repeat_run(Some(*item)),
            },
            Wait::FlushedLast => match self.flushed(result)? {
                true => self.start_retry(),
                false => self.repeat_run(None),
            },
            Wait::Checked(item) => {
                let validation = self.checked(result)?;
                self.on_checked(*item, validation)
            }
            Wait::Applied(cleanup) => {
                let outcome = result.child::<ApplyOutcome, ApplyError>()??;
                let applied = matches!(outcome, ApplyOutcome::Applied { .. });
                match self.on_event(outcome) {
                    Some(document_id) => self.note_git_record(document_id),
                    None => match cleanup.filter(|_| applied) {
                        Some(plan) => self.call(Wait::Cleared(plan.clone()), plan_call(*plan)),
                        None => self.advance(),
                    },
                }
            }
            Wait::Cleared(plan) => {
                // Earlier rejections of this batch are not stored yet, so they are dropped here.
                if result.child::<bool, ApplyError>()?? {
                    let rejections = std::mem::take(&mut self.outcome.rejections);
                    self.outcome.rejections = (rejections.into_iter())
                        .filter(|rejection| !superseded_by(&pending_record(rejection), &plan))
                        .collect();
                }
                self.advance()
            }
            Wait::GitNoted => match net_answer(result, "DocumentNetEvent::GitRecordNoted")? {
                DocumentNetEvent::GitRecordNoted => self.advance(),
                other => Err(ApplyError::Failed(format!(
                    "unexpected git record answer: {other:?}"
                ))),
            },
            Wait::AdminApplied(item) => match self.installed::<AdminFollowUp>(result)? {
                Ok(follow) => self.follow_up(follow, *item),
                Err(verdict) => self.on_checked(*item, verdict),
            },
            Wait::Synced(parked, item) => {
                result.done()?;
                self.after_sync(parked, *item)
            }
            Wait::Parked(item) => {
                result.child::<(), ApplyError>()??;
                self.admin_done(*item)
            }
            Wait::Distributed(item) => match self.installed::<Handled>(result)? {
                // The cursor still moves on; an overflow replay revisits this batch later.
                Ok(handled) => {
                    self.outcome.overflowed |= handled == Handled::Full;
                    self.admin_done(*item)
                }
                Err(verdict) => self.on_checked(*item, verdict),
            },
            Wait::RetryChecked(item) => {
                let validation = self.checked(result)?;
                self.on_retry_checked(*item, validation)
            }
            Wait::RetryApplied(item) => match self.installed::<AdminFollowUp>(result)? {
                Ok(follow) if follow.sync => {
                    self.call(Wait::RetrySynced(follow.retry_parked, item), IoCall::Sync)
                }
                Ok(follow) => self.retry_sync(follow.retry_parked, *item),
                Err(verdict) => self.on_retry_checked(*item, verdict),
            },
            Wait::RetrySynced(parked, item) => {
                result.done()?;
                self.retry_sync(parked, *item)
            }
            Wait::RetryParked(item) => {
                result.child::<(), ApplyError>()??;
                self.retry_done(*item)
            }
            Wait::Stated(identity, event) => {
                let installed = result.child::<Result<bool, String>, ApplyError>()??;
                self.stated(identity, *event, installed)
            }
            Wait::Kept(turn) => {
                result.child::<(), ApplyError>()??;
                self.go_on(turn)
            }
            Wait::Refused(evidence, turn) => {
                // A full quarantine leaves a released event in its row for a later pass.
                self.outcome.took_in |= result.child::<bool, ApplyError>()??;
                self.forget_config();
                self.outcome.rejections.extend(evidence);
                self.go_on(turn)
            }
        }
    }
}

type BatchNext = Result<Next<BatchOutcome>, ApplyError>;

impl ApplyBatchOperation {
    pub fn new(
        topic_id: irokle::TopicId,
        realm_id: RealmId,
        events: Vec<BatchEvent>,
        rejections: Vec<SyncRejection>,
    ) -> Self {
        Self {
            topic_id,
            realm_id,
            events: events.into(),
            current: None,
            outcome: BatchOutcome {
                rejections,
                ..BatchOutcome::default()
            },
            run: Vec::new(),
            run_clock: AdminDocumentClock::default(),
            followups: None,
            snapshot: None,
            late: Vec::new(),
            direct: 0,
            deferred: Vec::new(),
            retrying: VecDeque::new(),
            still_waiting: Vec::new(),
            progressed: false,
            released: false,
            wait: None,
        }
    }

    /// Takes the events from their waiting rows instead of a topic.
    pub fn releasing(mut self) -> Self {
        self.released = true;
        self
    }

    /// Stores each apply's follow-ups for `node`'s drain in the apply's own transaction.
    pub fn queuing(mut self, node: Option<FollowUpNode>) -> Self {
        self.followups = node;
        self
    }

    fn call(&mut self, wait: Wait, call: IoCall) -> BatchNext {
        self.wait = Some(wait);
        Ok(Next::Call(call))
    }

    /// Runs `plan`, with the follow-up row of the event `identity` when this batch queues them.
    fn apply_call<P>(&self, plan: P, identity: SyncQuarantineIdentity) -> IoCall
    where
        P: RowPlan<Error = ApplyError> + Clone + 'static,
        P::Output: PartialEq + 'static,
        QueuedApply<P>: RowPlan<Output = P::Output, Error = ApplyError> + Clone,
    {
        match self.followups {
            Some(node) => plan_call(QueuedApply {
                plan,
                node,
                identity,
            }),
            None => plan_call(plan),
        }
    }

    /// Runs `plan` for the admin events of `items` while they still pass their checks.
    fn install_call<P>(&self, plan: P, items: &[AdminItem]) -> Option<IoCall>
    where
        P: RowPlan<Error = ApplyError> + Clone + 'static,
        P::Output: PartialEq + 'static,
        QueuedApply<P>: RowPlan<Output = P::Output, Error = ApplyError> + Clone,
    {
        let identity = items.last()?.identity;
        let mut ahead = AdminDocumentClock::default();
        let checks = items.iter().map(|item| {
            // The clocks an event names decide about it, so only the config itself is read again.
            let config = matches!(item.target, DocumentTarget::RealmConfig { .. });
            let cache = self.snapshot.clone().filter(|_| !config);
            let check = self.check_plan(item, ahead.clone(), cache);
            ahead.advance(item.event.origin_node_id, item.event.origin_seq);
            check
        });
        let checks = checks.collect();
        let waited = items.iter().filter(|_| self.released);
        let waited = waited.map(|item| waiting_key(&item.event)).collect();
        Some(match self.followups {
            Some(node) => plan_call(CheckedPlan {
                checks,
                waited,
                plan: QueuedApply {
                    plan,
                    node,
                    identity,
                },
            }),
            None => plan_call(CheckedPlan {
                checks,
                waited,
                plan,
            }),
        })
    }

    /// The answer of an install. A verdict that refuses means that the rights changed after the
    /// first check, and the snapshot of that check with them.
    fn installed<T: PartialEq + 'static>(
        &mut self,
        result: IoResult,
    ) -> Result<Result<T, AdminEventValidation>, ApplyError> {
        let installed = result.child::<Result<T, AdminEventValidation>, ApplyError>()??;
        self.forget_config();
        Ok(installed)
    }

    /// Drops the snapshot when the events of this batch change the config in it. For all others it
    /// stays, as their verdict rests on the clocks they name.
    fn forget_config(&mut self) {
        let realm_id = self.realm_id;
        let config = DocumentTarget::RealmConfig { realm_id };
        if config.sync_topic_id(realm_id, &PlacementRef::NIL) == self.topic_id {
            self.snapshot = None;
        }
    }

    /// Applies the run and keeps its events until the answer. No call without a run.
    fn flush(&mut self, wait: Wait) -> Option<BatchNext> {
        let target = self.run.first()?.target.clone();
        let events = self.run.iter().map(|item| item.event.clone()).collect();
        let call = self.install_call(ConfigRunPlan { target, events }, &self.run)?;
        Some(self.call(wait, call))
    }

    fn take_run(&mut self) -> Vec<AdminItem> {
        self.run_clock = AdminDocumentClock::default();
        std::mem::take(&mut self.run)
    }

    /// Whether the run applied; its events count only then.
    fn flushed(&mut self, result: IoResult) -> Result<bool, ApplyError> {
        let applied = self.installed::<()>(result)?.is_ok();
        if applied {
            for item in self.take_run() {
                self.finish_admin(&item);
            }
        }
        Ok(applied)
    }

    /// Checks the events of a refused run again, before `next` and the current event.
    fn repeat_run(&mut self, next: Option<AdminItem>) -> BatchNext {
        let run = self.take_run().into_iter();
        let events = (run.chain(next).map(AdminItem::batch_event)).chain(self.current.take());
        for event in events.collect::<Vec<_>>().into_iter().rev() {
            self.events.push_front(event);
        }
        self.advance()
    }

    /// Moves to the next event, or to the end of the batch.
    fn advance(&mut self) -> BatchNext {
        self.current = self.events.pop_front();
        self.handle_current()
    }

    /// Handles the current event and those after it, until one needs a call or the batch ends.
    fn handle_current(&mut self) -> BatchNext {
        loop {
            if let Some(next) = self.handle_event() {
                return next;
            }
            self.current = self.events.pop_front();
        }
    }

    /// The call the current event needs, or the end of the batch; `None` when the event is done.
    fn handle_event(&mut self) -> Option<BatchNext> {
        let Some(batch_event) = self.current.as_ref() else {
            self.outcome.late_events = std::mem::take(&mut self.late);
            return Some(match self.flush(Wait::FlushedLast) {
                Some(next) => next,
                None => self.start_retry(),
            });
        };
        let waits = joins_pass(&batch_event.event) || creates_document(&batch_event.event);
        if !self.late.is_empty() && !waits {
            self.apply_late();
            return None;
        }
        // Any event outside the run must observe the run's state.
        if !is_config_candidate(&batch_event.event)
            && let Some(next) = self.flush(Wait::Flushed)
        {
            return Some(next);
        }
        let BatchEvent {
            event,
            actor,
            actor_seq,
            position,
            publisher_allowed,
        } = self.current.take()?;
        let identity = SyncQuarantineIdentity {
            topic: self.topic_id,
            actor,
            actor_seq,
            position,
        };
        let target_topic = event
            .target()
            .sync_topic_id(self.realm_id, &event.placement());
        // An admin event has the signature of its origin, or of the realm, and says what was known.
        // It counts whoever brings it, also when that node holds the shard no longer.
        let signed = matches!(
            event,
            DocumentEvent::AdminOperation { .. } | DocumentEvent::AdminState { .. }
        );
        match screen_event(
            self.topic_id,
            target_topic,
            event.target(),
            publisher_allowed || signed,
        ) {
            EventScreen::Apply => {}
            EventScreen::Drop => return None,
            EventScreen::Reject(reason) => {
                warn!(topic_id = %self.topic_id, actor_id = %actor, %target_topic, reason, "Rejecting a document sync event");
                self.outcome
                    .rejections
                    .push(SyncRejection::new(identity, event, reason));
                return None;
            }
        }
        match event {
            DocumentEvent::AdminOperation {
                target,
                event,
                placement,
                origin_signature,
            } if !family_target(&target) => {
                let item = AdminItem {
                    target,
                    event: *event,
                    placement,
                    identity,
                    signature: origin_signature,
                };
                let check = self.check_call(&item);
                Some(self.call(Wait::Checked(Box::new(item)), check))
            }
            DocumentEvent::AdminState {
                target,
                state,
                placement,
            } => {
                let plan = StatePlan {
                    target: target.clone(),
                    signed: (*state).clone(),
                    realm_id: self.realm_id,
                };
                let call = self.apply_call(plan, identity);
                let event = DocumentEvent::AdminState {
                    target,
                    state,
                    placement,
                };
                Some(self.call(Wait::Stated(identity, Box::new(event)), call))
            }
            event => {
                let direct = self.direct > 0;
                self.direct = self.direct.saturating_sub(1);
                let cleanup = match &event {
                    DocumentEvent::Upsert {
                        target: target @ DocumentTarget::NodeInfo { .. },
                        bytes,
                        ..
                    } => Some(Box::new(SupersededInfoPlan {
                        identity,
                        target: target.clone(),
                        realm_id: self.realm_id,
                        bytes: bytes.clone(),
                    })),
                    _ => None,
                };
                let plan = ApplyEventPlan {
                    topic_id: self.topic_id,
                    actor_id: actor,
                    realm_id: self.realm_id,
                    identity,
                    event,
                };
                if joins_pass(&plan.event) && !direct {
                    self.late.push(plan);
                    return None;
                }
                // A create only waits for the end of the pass, which takes no transaction.
                if creates_document(&plan.event)
                    && let Ok(planned) = plan.plan(&mut PlanRows::default())
                    && matches!(planned.output, ApplyOutcome::Pending(_))
                {
                    self.on_event(planned.output);
                    return None;
                }
                if !self.late.is_empty() {
                    self.current = Some(kept_event(plan));
                    self.apply_late();
                    return None;
                }
                let call = self.apply_call(plan, identity);
                Some(self.call(Wait::Applied(cleanup), call))
            }
        }
    }

    /// Puts the kept events back in front, so they apply one by one before the current event, which
    /// must observe them.
    fn apply_late(&mut self) {
        let current = self.current.take();
        self.direct = self.late.len();
        let late = std::mem::take(&mut self.late).into_iter().map(kept_event);
        for event in late.chain(current).rev() {
            self.events.push_front(event);
        }
    }

    fn check_call(&self, item: &AdminItem) -> IoCall {
        let ahead = match self.run.first() {
            Some(first) if first.event.target == item.event.target => self.run_clock.clone(),
            _ => AdminDocumentClock::default(),
        };
        plan_call(self.check_plan(item, ahead, self.snapshot.clone()))
    }

    /// The check of `item` after the events `ahead` covers, which apply together with it.
    fn check_plan(
        &self,
        item: &AdminItem,
        ahead: AdminDocumentClock,
        cache: Option<Arc<ConfigSnapshot>>,
    ) -> ValidateAdminPlan {
        ValidateAdminPlan {
            topic_id: self.topic_id,
            target: item.target.clone(),
            event: item.event.clone(),
            realm_id: self.realm_id,
            placement: item.placement,
            signature: item.signature,
            ahead,
            cache,
        }
    }

    fn checked(&mut self, result: IoResult) -> Result<AdminEventValidation, ApplyError> {
        let (validation, snapshot) =
            result.child::<(AdminEventValidation, Option<Arc<ConfigSnapshot>>), ApplyError>()??;
        self.snapshot = snapshot;
        Ok(validation)
    }

    fn on_checked(&mut self, item: AdminItem, validation: AdminEventValidation) -> BatchNext {
        match validation {
            AdminEventValidation::Accepted => self.apply_admin(item),
            AdminEventValidation::Invalid(reason) => {
                warn!(topic_id = %self.topic_id, event_id = %item.event.event_id, %reason, "Rejecting an admin operation that is not one of its origin");
                self.outcome.rejections.push(item.rejection(reason));
                self.advance()
            }
            AdminEventValidation::Rejected(reason) => {
                if !self.run.is_empty() {
                    // The clock must not pass checked events that are not installed yet.
                    self.current = Some(item.batch_event());
                    let flushed = self.flush(Wait::Flushed);
                    return flushed.unwrap_or_else(|| Err(IoError::Unfinished.into()));
                }
                warn!(topic_id = %self.topic_id, event_id = %item.event.event_id, %reason, "Rejecting invalid or unauthorized admin operation");
                self.refuse(vec![(item, reason)], Turn::Next)
            }
            AdminEventValidation::Waiting => self.keep_waiting(item, Turn::Next),
            AdminEventValidation::Deferred { dependency, reason } => {
                warn!(topic_id = %self.topic_id, event_id = %item.event.event_id, %reason, "Deferring admin operation until prerequisite state is available");
                self.deferred.push(DeferredAdmin {
                    item,
                    dependency,
                    reason,
                });
                self.advance()
            }
        }
    }

    /// Goes on after a state event: what waited for the document can count now.
    fn stated(
        &mut self,
        identity: SyncQuarantineIdentity,
        event: DocumentEvent,
        installed: Result<bool, String>,
    ) -> BatchNext {
        match (installed, event) {
            // Also when it was here already: a pass may have stopped before it released what waited.
            (Ok(_), DocumentEvent::AdminState { target, state, .. }) => {
                let dependencies = stated_dependencies(&state.payload.state);
                self.outcome.satisfied.extend(dependencies);
                self.outcome.applied_targets.push(target);
                self.outcome.took_in = true;
                self.forget_config();
            }
            (Ok(_), _) => {}
            (Err(reason), event) => {
                warn!(topic_id = %self.topic_id, %reason, "Rejecting the state of an admin document");
                let rejection = SyncRejection::new(identity, event, reason);
                self.outcome.rejections.push(rejection);
            }
        }
        self.advance()
    }

    /// Lets an event wait in a row of its own, so that the topic goes on without it.
    fn keep_waiting(&mut self, item: AdminItem, turn: Turn) -> BatchNext {
        if self.released {
            return self.go_on(turn);
        }
        debug!(topic_id = %self.topic_id, event_id = %item.event.event_id, "An admin operation waits for the events it names");
        let event = item.event.clone();
        let waiting = WaitingEvent {
            identity: item.identity,
            event: item.batch_event().event,
            since_ms: 0,
        };
        self.call(Wait::Kept(turn), plan_call(WaitPlan { event, waiting }))
    }

    /// Takes refused events into the clocks of their documents and keeps the evidence.
    fn refuse(&mut self, items: Vec<(AdminItem, String)>, turn: Turn) -> BatchNext {
        let events = items.iter().map(|(item, _)| item.event.clone()).collect();
        let evidence = items.into_iter();
        let evidence: Vec<_> = evidence
            .map(|(item, reason)| item.rejection(reason))
            .collect();
        let (stored, kept) = match self.released {
            true => (evidence, Vec::new()),
            false => (Vec::new(), evidence),
        };
        let plan = RefusedPlan {
            events,
            evidence: stored,
        };
        self.call(Wait::Refused(kept, turn), plan_call(plan))
    }

    fn go_on(&mut self, turn: Turn) -> BatchNext {
        match turn {
            Turn::Next => self.advance(),
            Turn::NextRetry => self.next_retry(),
            Turn::Finish => Ok(Next::Done(std::mem::take(&mut self.outcome))),
        }
    }

    fn apply_admin(&mut self, item: AdminItem) -> BatchNext {
        if matches!(item.target, DocumentTarget::RealmConfig { .. })
            && coalescible_config_op(&item.event.op)
        {
            if self
                .run
                .first()
                .is_none_or(|first| first.target == item.target)
            {
                return self.join_run(item);
            }
            let flushed = self.flush(Wait::FlushedForRun(Box::new(item)));
            return flushed.unwrap_or_else(|| Err(IoError::Unfinished.into()));
        }
        let (target, event) = (item.target.clone(), item.event.clone());
        let items = std::slice::from_ref(&item);
        let distributed = matches!(event.target, AdminDocumentTarget::Distribution { .. });
        let call = match distributed {
            true => self.install_call(DistributionPlan { target, event }, items),
            false => self.install_call(AdminOperationPlan { target, event }, items),
        };
        let call = call.ok_or(IoError::Unfinished)?;
        match distributed {
            true => self.call(Wait::Distributed(Box::new(item)), call),
            false => self.call(Wait::AdminApplied(Box::new(item)), call),
        }
    }

    fn join_run(&mut self, item: AdminItem) -> BatchNext {
        (self.run_clock).advance(item.event.origin_node_id, item.event.origin_seq);
        self.run.push(item);
        self.advance()
    }

    fn finish_admin(&mut self, item: &AdminItem) {
        self.outcome
            .satisfied
            .extend(satisfied_dependencies(&item.target, &item.event));
        self.outcome.applied_targets.push(item.target.clone());
        self.outcome.took_in = true;
    }

    fn admin_done(&mut self, item: AdminItem) -> BatchNext {
        self.forget_config();
        self.finish_admin(&item);
        self.advance()
    }

    fn follow_up(&mut self, follow: AdminFollowUp, item: AdminItem) -> BatchNext {
        if follow.sync {
            return self.call(
                Wait::Synced(follow.retry_parked, Box::new(item)),
                IoCall::Sync,
            );
        }
        self.after_sync(follow.retry_parked, item)
    }

    fn after_sync(&mut self, parked: Option<RealmId>, item: AdminItem) -> BatchNext {
        match parked {
            Some(realm_id) => self.call(
                Wait::Parked(Box::new(item)),
                plan_call(RetryParkedPlan { realm_id }),
            ),
            None => self.admin_done(item),
        }
    }

    /// Folds one event outcome in; a stored Git record names its document.
    fn on_event(&mut self, outcome: ApplyOutcome) -> Option<Ulid> {
        match outcome {
            ApplyOutcome::Applied {
                target,
                tombstone,
                git_document,
            } => {
                self.outcome
                    .graph_tombstones
                    .extend(tombstone.map(|record| *record));
                self.outcome.applied_targets.push(target);
                return git_document;
            }
            ApplyOutcome::Deferred(dependency) => {
                warn!(topic_id = %self.topic_id, ?dependency, "Deferring a document until its dependency replicates");
                self.outcome.cross_topic.insert(dependency);
            }
            ApplyOutcome::Pending(pending) => {
                self.outcome.pending_creates.push(*pending);
                self.outcome.deferred_creates = true;
            }
            ApplyOutcome::Rejected(rejection) => {
                warn!(topic_id = %self.topic_id, reason = %rejection.reason, "Rejecting a replicated document event");
                self.outcome.rejections.push(*rejection);
            }
            ApplyOutcome::Skipped => {}
        }
        None
    }

    fn note_git_record(&mut self, document_id: Ulid) -> BatchNext {
        let effect = DocumentEffect::NoteGitRecord { document_id };
        let effect = Effect::Net(NetEffect::DocumentSync(effect));
        self.call(Wait::GitNoted, IoCall::Effect(Box::new(effect)))
    }

    fn start_retry(&mut self) -> BatchNext {
        self.retrying = std::mem::take(&mut self.deferred).into();
        self.progressed = false;
        self.next_retry()
    }

    fn next_retry(&mut self) -> BatchNext {
        let Some(deferred) = self.retrying.pop_front() else {
            return self.end_retry_pass();
        };
        let check = self.check_call(&deferred.item);
        // The check gives the new reason, so only the item stays.
        self.call(Wait::RetryChecked(Box::new(deferred.item)), check)
    }

    fn end_retry_pass(&mut self) -> BatchNext {
        let waiting = std::mem::take(&mut self.still_waiting);
        if self.progressed && !waiting.is_empty() {
            self.retrying = waiting.into();
            self.progressed = false;
            return self.next_retry();
        }
        let mut unresolved = Vec::new();
        for deferred in waiting {
            if let Some(dependency) = deferred.dependency {
                self.outcome.cross_topic.insert(dependency);
                continue;
            }
            warn!(topic_id = %self.topic_id, event_id = %deferred.item.event.event_id, reason = %deferred.reason, "Rejecting admin operation whose same-topic prerequisite is absent");
            unresolved.push((deferred.item, deferred.reason));
        }
        match unresolved.is_empty() {
            true => self.go_on(Turn::Finish),
            false => self.refuse(unresolved, Turn::Finish),
        }
    }

    fn on_retry_checked(&mut self, item: AdminItem, validation: AdminEventValidation) -> BatchNext {
        match validation {
            AdminEventValidation::Accepted => {
                let plan = AdminOperationPlan {
                    target: item.target.clone(),
                    event: item.event.clone(),
                };
                let call = self.install_call(plan, std::slice::from_ref(&item));
                let call = call.ok_or(IoError::Unfinished)?;
                self.call(Wait::RetryApplied(Box::new(item)), call)
            }
            AdminEventValidation::Invalid(reason) => {
                warn!(topic_id = %self.topic_id, event_id = %item.event.event_id, %reason, "Rejecting an admin operation that is not one of its origin");
                self.outcome.rejections.push(item.rejection(reason));
                self.next_retry()
            }
            AdminEventValidation::Rejected(reason) => {
                warn!(topic_id = %self.topic_id, event_id = %item.event.event_id, %reason, "Rejecting deferred admin operation after prerequisite replay");
                self.refuse(vec![(item, reason)], Turn::NextRetry)
            }
            AdminEventValidation::Waiting => self.keep_waiting(item, Turn::NextRetry),
            AdminEventValidation::Deferred { dependency, reason } => {
                self.still_waiting.push(DeferredAdmin {
                    item,
                    dependency,
                    reason,
                });
                self.next_retry()
            }
        }
    }

    fn retry_done(&mut self, item: AdminItem) -> BatchNext {
        self.forget_config();
        self.finish_admin(&item);
        self.progressed = true;
        self.next_retry()
    }

    fn retry_sync(&mut self, parked: Option<RealmId>, item: AdminItem) -> BatchNext {
        match parked {
            Some(realm_id) => self.call(
                Wait::RetryParked(Box::new(item)),
                plan_call(RetryParkedPlan { realm_id }),
            ),
            None => self.retry_done(item),
        }
    }
}

/// An admin event that passed the shared checks, or waits for them to pass.
#[derive(Debug, Clone, PartialEq)]
struct AdminItem {
    target: DocumentTarget,
    event: AdminDocumentEvent,
    placement: PlacementRef,
    identity: SyncQuarantineIdentity,
    signature: iroh::Signature,
}

impl AdminItem {
    /// The event this item came from, which passed the screen before.
    fn batch_event(self) -> BatchEvent {
        BatchEvent {
            actor: self.identity.actor,
            actor_seq: self.identity.actor_seq,
            position: self.identity.position,
            publisher_allowed: true,
            event: DocumentEvent::AdminOperation {
                target: self.target,
                event: Box::new(self.event),
                placement: self.placement,
                origin_signature: self.signature,
            },
        }
    }

    fn rejection(self, reason: impl Into<String>) -> SyncRejection {
        SyncRejection::new(self.identity, self.batch_event().event, reason.into())
    }
}

#[derive(Debug, PartialEq)]
struct DeferredAdmin {
    item: AdminItem,
    dependency: Option<DocumentSyncDependency>,
    reason: String,
}

/// Whether an event waits for the end of the pass, where many apply in one commit. Such an event
/// reads single rows only, so each sees what those before it changed.
fn joins_pass(event: &DocumentEvent) -> bool {
    matches!(
        event,
        DocumentEvent::Upsert {
            target: DocumentTarget::PersistentIdMapping { .. },
            ..
        }
    )
}

/// The batch event a screened `plan` came from.
fn kept_event(plan: ApplyEventPlan) -> BatchEvent {
    BatchEvent {
        event: plan.event,
        actor: plan.identity.actor,
        actor_seq: plan.identity.actor_seq,
        position: plan.identity.position,
        publisher_allowed: true,
    }
}

/// Whether an event may hold a metadata create or update, which waits for the end of the pass.
fn creates_document(event: &DocumentEvent) -> bool {
    matches!(
        event,
        DocumentEvent::Upsert {
            target: DocumentTarget::MetadataCreateEvent { .. }
                | DocumentTarget::MetadataDocumentLifecycle { .. },
            ..
        }
    )
}

/// A rejection of this batch as the quarantine row it would become.
fn pending_record(rejection: &SyncRejection) -> SyncQuarantineRecord {
    let evidence = rejection.evidence.clone();
    SyncQuarantineRecord::new(rejection.identity, evidence, &rejection.reason, 0)
}

/// Whether an event may join a buffered run of realm config events.
fn is_config_candidate(event: &DocumentEvent) -> bool {
    matches!(
        event,
        DocumentEvent::AdminOperation { target, event, .. }
            if matches!(target, DocumentTarget::RealmConfig { .. })
                && coalescible_config_op(&event.op)
    )
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
