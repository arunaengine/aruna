//! Replicates locally published job records to the other family holders.
//! Delivery is asynchronous and needs no quorum; an unreachable family leaves entries queued.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod drain;
pub mod timers;

use aruna_core::rows::{SettleRowsOperation, SettledRow};
use aruna_core::types::Value;
use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{
    Effect, EffectGroup, GroupForm, JobRecordFrame, MAX_RECORD_BYTES, MAX_RECORD_HOLDERS, NetEffect,
};
use aruna_core::events::{
    Event, GroupEvent, GroupResult, JobRecordRejection, MetadataAnswer, NetEvent,
};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::FAMILY_OUTBOX_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{JobFamilyRecord, JobRecordKey, JobRecordKind};
use aruna_core::structs::execution::job::record_keys::record_key;
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, PendingNeed, from_bytes, to_bytes,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::task::{TaskEffect, TaskKey};
use tracing::{debug, warn};

use super::LifecycleError;
use super::cancel::CancelRunsOperation;
use crate::jobs::records::RecordStoreError;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::{
    AppendOutcome, AppendRecordConfig, AppendRecordOperation, RecordOrigin,
};
use aruna_core::metadata::protocol::{
    MetadataTransportMessage, decode_message, encode_message, metadata_request,
};

/// Records one drain pass delivers before it re-arms.
pub const OUTBOX_DRAIN_BATCH: usize = 32;
/// Wall-clock budget of one record publish.
const PUBLISH_DEADLINE: Duration = Duration::from_secs(10);
/// Spacing between drain passes while entries remain undeliverable.
pub const OUTBOX_RETRY_AFTER: Duration = Duration::from_secs(5);
/// Definitive refusals one record is offered through before it is dropped.
/// Unreachable holders never count: only a holder's own refusal does.
const MAX_PUBLISH_REJECTIONS: u32 = 16;

/// How many of `holders` get a record of `bytes` at the same time. A large record goes to one after
/// the other, so that each send has the whole line.
fn publish_lanes(bytes: usize, holders: usize) -> usize {
    match bytes > MAX_RECORD_BYTES {
        true => 1,
        false => holders,
    }
}

/// Kicks the outbox drain without persisting a timer of its own.
pub fn schedule_outbox_drain(after: Duration) -> Effect {
    Effect::Task(TaskEffect::ResetTimer {
        key: TaskKey::DrainFamilyOutbox,
        after,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishRecordConfig {
    pub placement: PlacementRef,
    pub holders: Vec<NodeId>,
    pub record: Box<JobRecordFrame>,
    pub key: JobRecordKey,
    /// The spec the record binds, offered with it to a holder that holds no spec of the family.
    pub attached: Vec<JobRecordFrame>,
    /// This node and its realm, and the pass's time, for the cancel of a cancelled family.
    pub serving: (NodeId, RealmId),
    pub now_ms: u64,
}

/// What one offer of a queued record left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    /// Every holder has the record, or it is refused for good; the entry is gone.
    Cleared,
    Queued,
    /// A holder holds no spec of the family; the record goes again together with its spec.
    SpecNeeded,
    /// A holder refused the family as older than the horizon; the entry is gone.
    Stale,
}

/// One queued record offered to the family holders at once. The entry is cleared only
/// after every current holder durably accepted it; an unreachable family keeps it queued, and so
/// does a cancelled one until the runs here were stopped. An entry queued again meanwhile stays.
#[derive(Debug, PartialEq)]
pub struct PublishRecordOperation {
    config: PublishRecordConfig,
    /// The entry row as it was read.
    seen: Option<Value>,
    entry: OutboxEntry,
    /// The holders asked in this offer, in the order of the group's members.
    asked: Vec<NodeId>,
    /// The holders this drain pass could not reach; they are not asked again before the next one.
    away: BTreeSet<NodeId>,
    /// The asked holders that gave no answer.
    unreached: Vec<NodeId>,
    /// Whether this node vouches for the authors, as a holder or as one a cutover replaced.
    handover: bool,
    /// Whether the last call clears the entry instead of storing it.
    clearing: bool,
    spec_needed: bool,
    /// The holder whose cancel names a spec that is not here; the drain pulls it from there.
    spec_missing: Option<NodeId>,
    stale: bool,
    /// Set while a cancel the holders answered with is checked and obeyed here.
    stopping: Option<Stopping>,
}

/// A family the holders report as cancelled.
#[derive(Debug, PartialEq)]
struct Stopping {
    /// The holders that have the record; they count as delivered once the runs stopped.
    published: Vec<NodeId>,
    /// The cancel records to check here, each with the holder that sent it.
    cancels: Vec<(NodeId, Box<JobRecordFrame>)>,
    /// Whether one was admitted here, so the runs are being stopped.
    admitted: bool,
    /// Whether one may still be admitted later, which keeps the entry queued.
    undecided: bool,
}

/// What the asked holders answered together.
enum Answers {
    Published(Vec<NodeId>),
    Cancelled(Stopping),
    Rejected(NodeId, JobRecordRejection),
    Unavailable,
}

impl Operation for PublishRecordOperation {
    type Output = PublishOutcome;
    type Error = LifecycleError;

    fn first(&mut self) -> Result<Next<PublishOutcome>, LifecycleError> {
        Ok(Next::Call(IoCall::Read(vec![(
            FAMILY_OUTBOX_KEYSPACE,
            self.row_key(),
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PublishOutcome>, LifecycleError> {
        if let Some(stopping) = self.stopping.take() {
            return self.obey(stopping, result);
        }
        match result {
            IoResult::Values(values) => {
                let Some(Some(value)) = values.into_iter().next() else {
                    return Ok(Next::Done(PublishOutcome::Cleared));
                };
                let mut entry = from_bytes::<OutboxEntry>(&value)?;
                self.seen = Some(value);
                entry
                    .delivered
                    .retain(|holder| self.config.holders.contains(holder));
                self.entry = entry;
                self.offer()
            }
            IoResult::Group(GroupEvent::Finished { results }) => match self.answers(results) {
                Answers::Published(holders) => self.delivered_to(holders),
                Answers::Cancelled(stopping) => self.check_cancel(stopping),
                Answers::Rejected(holder, reason) => self.rejected(holder, reason),
                Answers::Unavailable => {
                    debug!("No family holder accepted the record yet");
                    self.store()
                }
            },
            settled @ IoResult::Child(_) => {
                settled.child::<(), IoError>()??;
                Ok(Next::Done(self.outcome()))
            }
            _ => Err(LifecycleError::UnexpectedEvent {
                state: "publish".to_string(),
                expected: "outbox row, holder answers or a write",
                got: "another result",
            }),
        }
    }
}

impl PublishRecordOperation {
    pub fn new(config: PublishRecordConfig) -> Self {
        Self {
            config,
            seen: None,
            entry: OutboxEntry {
                queued_at_ms: 0,
                delivered: Vec::new(),
                next_holder: 0,
                rejections: 0,
            },
            asked: Vec::new(),
            away: BTreeSet::new(),
            unreached: Vec::new(),
            handover: false,
            clearing: false,
            spec_needed: false,
            spec_missing: None,
            stale: false,
            stopping: None,
        }
    }

    /// Leaves out the holders of `away`; the record stays queued for them.
    pub fn without(mut self, away: BTreeSet<NodeId>) -> Self {
        self.away = away;
        self
    }

    /// Hands the records over instead of publishing them.
    pub fn handing_over(mut self, handover: bool) -> Self {
        self.handover = handover;
        self
    }

    fn spec_attached(&self) -> bool {
        (self.config.attached.iter())
            .any(|frame| matches!(frame.envelope().record, JobFamilyRecord::Spec(_)))
    }

    fn outcome(&self) -> PublishOutcome {
        match (self.clearing, self.spec_needed) {
            (true, _) if self.stale => PublishOutcome::Stale,
            (true, _) => PublishOutcome::Cleared,
            (false, true) => PublishOutcome::SpecNeeded,
            (false, false) => PublishOutcome::Queued,
        }
    }

    fn row_key(&self) -> aruna_core::types::Key {
        record_key(&self.config.key)
    }

    fn clear(&mut self) -> Next<PublishOutcome> {
        self.clearing = true;
        self.settle(None)
    }

    fn store(&mut self) -> Result<Next<PublishOutcome>, LifecycleError> {
        let value = to_bytes(&self.entry)?;
        Ok(self.settle(Some(value.into())))
    }

    /// Deletes the entry or stores its `next` state, unless it was queued again meanwhile.
    fn settle(&mut self, next: Option<Value>) -> Next<PublishOutcome> {
        let (space, key) = (FAMILY_OUTBOX_KEYSPACE, self.row_key());
        let rows = self.seen.take().map(|seen| SettledRow {
            space,
            key: key.clone(),
            seen,
            write: next.map(|next| (space, key, next)),
        });
        let settle = SettleRowsOperation::new(rows.into_iter().collect());
        Next::Call(settle.into_call())
    }

    /// Asks the next bounded set of holders that do not have the record yet, all at once.
    fn offer(&mut self) -> Result<Next<PublishOutcome>, LifecycleError> {
        let holder_count = self.config.holders.len();
        let start = self.entry.next_holder as usize % holder_count.max(1);
        let mut pending = Vec::new();
        let mut last_index = None;
        let mut waits = false;
        for offset in 0..holder_count {
            let index = (start + offset) % holder_count;
            let holder = self.config.holders[index];
            if self.entry.delivered.contains(&holder) {
                continue;
            }
            if self.away.contains(&holder) {
                waits = true;
                continue;
            }
            pending.push(holder);
            last_index = Some(index);
            if pending.len() == MAX_RECORD_HOLDERS {
                break;
            }
        }
        if pending.is_empty() && waits {
            if !never_offered(&self.entry) {
                return Ok(Next::Done(PublishOutcome::Queued));
            }
            self.entry.next_holder = 1;
            return self.store();
        }
        if pending.is_empty() {
            return Ok(self.clear());
        }
        // Counted on past the last holder, so zero stays the mark of a record never offered.
        if let Some(index) = last_index {
            self.entry.next_holder = u32::try_from(index + 1).unwrap_or(1);
        }
        let placement = self.config.placement;
        let record = self.config.record.clone();
        let attached = self.config.attached.clone();
        let message = match self.handover {
            true => MetadataTransportMessage::HandoverJobRecord {
                placement,
                record,
                attached,
            },
            false => MetadataTransportMessage::ForwardJobRecord {
                placement,
                record,
                attached,
            },
        };
        let frame = match encode_message(&message) {
            Ok(frame) => frame,
            Err(error) => {
                warn!(error = %error, "Job record publish frame does not encode");
                return self.store();
            }
        };
        let lanes = publish_lanes(frame.len(), pending.len());
        let turns = u32::try_from(pending.len() / lanes).unwrap_or(1);
        let members = pending
            .iter()
            .map(|holder| {
                Effect::Net(NetEffect::MetadataRequest(Box::new(metadata_request(
                    *holder,
                    frame.clone(),
                    PUBLISH_DEADLINE,
                ))))
            })
            .collect();
        self.asked = pending;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            limit: lanes,
            members,
            form: GroupForm::All {
                deadline: Some(PUBLISH_DEADLINE * turns),
            },
        })))
    }

    /// Reads the holders' answers. A holder that is not a holder of the family
    /// may simply be stale, so the next drain can resolve the current set again.
    fn answers(&mut self, results: Vec<GroupResult>) -> Answers {
        let mut published = Vec::new();
        let mut cancels = Vec::new();
        let mut rejected = None;
        for (holder, result) in self.asked.iter().copied().zip(results) {
            let GroupResult::Done(event) = result else {
                self.unreached.push(holder);
                continue;
            };
            let Event::Net(NetEvent::MetadataAnswer(answer)) = *event else {
                continue;
            };
            let MetadataAnswer { result, .. } = *answer;
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(error) => {
                    warn!(peer = %holder, error = ?error, "Job record publish failed");
                    self.unreached.push(holder);
                    continue;
                }
            };
            match decode_message(&bytes) {
                Ok(MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) }) => {
                    published.push(holder);
                }
                Ok(MetadataTransportMessage::CancelledJobRecord { cancel })
                    if cancel.envelope().kind() == JobRecordKind::Cancel
                        && cancel.envelope().family() == self.config.key.family =>
                {
                    published.push(holder);
                    cancels.push((holder, cancel));
                }
                Ok(MetadataTransportMessage::ForwardedJobRecord {
                    result: Err(JobRecordRejection::NotHolder),
                })
                | Ok(MetadataTransportMessage::ForwardedWriteUnavailable) => {}
                Ok(MetadataTransportMessage::ForwardedJobRecord {
                    result: Err(reason),
                }) => {
                    rejected.get_or_insert((holder, reason));
                }
                Ok(other) => warn!(
                    peer = %holder,
                    reply = aruna_core::metadata::protocol::transport_message_kind(&other),
                    "Unexpected job record publish reply"
                ),
                Err(error) => {
                    warn!(peer = %holder, error = %error, "Job record publish reply does not decode")
                }
            }
        }
        if !cancels.is_empty() {
            return Answers::Cancelled(Stopping {
                published,
                cancels,
                admitted: false,
                undecided: false,
            });
        }
        match (published.is_empty(), rejected) {
            (false, _) => Answers::Published(published),
            (true, Some((holder, reason))) => Answers::Rejected(holder, reason),
            (true, None) => Answers::Unavailable,
        }
    }

    /// Appends the next cancel record here, which checks its signature and that a holder of the
    /// family signed it. Without an admitted one nothing is stopped.
    fn check_cancel(&mut self, stopping: Stopping) -> Result<Next<PublishOutcome>, LifecycleError> {
        let Some((holder, record)) = stopping.cancels.last().cloned() else {
            return match stopping.undecided {
                true => self.store(),
                false => self.delivered_to(stopping.published),
            };
        };
        let (local_node_id, realm_id) = self.config.serving;
        let append = AppendRecordOperation::new(AppendRecordConfig {
            realm_id,
            local_node_id,
            record: *record,
            local: None,
            origin: RecordOrigin::Handover(holder),
            now_ms: self.config.now_ms,
        });
        self.stopping = Some(stopping);
        Ok(Next::Call(IoCall::child(append)))
    }

    /// Stops the runs here once a cancel was admitted. The entry goes only after that; a failed
    /// stop keeps it, so the next drain pass offers the record and stops the runs again.
    fn obey(
        &mut self,
        mut stopping: Stopping,
        result: IoResult,
    ) -> Result<Next<PublishOutcome>, LifecycleError> {
        if stopping.admitted {
            return match result.child::<(), IoError>()? {
                Ok(()) => self.delivered_to(stopping.published),
                Err(_) => self.store(),
            };
        }
        let holder = stopping.cancels.pop().map(|(holder, _)| holder);
        match result.child::<AppendOutcome, RecordStoreError>()? {
            Ok(AppendOutcome {
                admission: Admission::Authentic | Admission::Duplicate,
                ..
            }) => {
                let (family, serving) = (self.config.key.family, Some(self.config.serving));
                let stop = CancelRunsOperation::new(family, serving, self.config.now_ms);
                stopping.admitted = true;
                self.stopping = Some(stopping);
                Ok(Next::Call(IoCall::child(stop)))
            }
            // A record refused for good is not obeyed and leaves the delivery as it is.
            Ok(AppendOutcome {
                admission: Admission::Rejected(_),
                ..
            }) => self.check_cancel(stopping),
            answer => {
                debug!(?answer, "A holder's cancel record is not admitted here yet");
                let need = PendingNeed::Evidence(JobRecordKind::Spec);
                if answer.is_ok_and(|outcome| outcome.admission == Admission::Pending(need)) {
                    self.spec_missing = holder;
                }
                stopping.undecided = true;
                self.check_cancel(stopping)
            }
        }
    }

    /// Notes the holders that accepted the record; clears the entry once every holder has it.
    fn delivered_to(
        &mut self,
        holders: Vec<NodeId>,
    ) -> Result<Next<PublishOutcome>, LifecycleError> {
        for holder in holders {
            debug!(peer = %holder, "Job record replicated to a family holder");
            if self.config.holders.contains(&holder) && !self.entry.delivered.contains(&holder) {
                self.entry.delivered.push(holder);
            }
        }
        if self
            .config
            .holders
            .iter()
            .all(|holder| self.entry.delivered.contains(holder))
        {
            return Ok(self.clear());
        }
        self.store()
    }

    fn rejected(
        &mut self,
        holder: NodeId,
        reason: JobRecordRejection,
    ) -> Result<Next<PublishOutcome>, LifecycleError> {
        match reason {
            // The family is too old or pruned there, so no holder ever takes it again.
            JobRecordRejection::StaleFamily | JobRecordRejection::FamilyPruned => {
                debug!(peer = %holder, "Family holder refused a record of an old family");
                self.stale = reason == JobRecordRejection::StaleFamily;
                return Ok(self.clear());
            }
            JobRecordRejection::SpecNeeded if !self.spec_attached() => {
                self.spec_needed = true;
                return self.store();
            }
            _ => {}
        }
        warn!(peer = %holder, reason = ?reason, "Family holder refused a record");
        self.entry.rejections = self.entry.rejections.saturating_add(1);
        // A record every holder stands behind refusing will never be accepted, so it
        // stops consuming the queue.
        if self.entry.rejections >= MAX_PUBLISH_REJECTIONS {
            warn!(
                kind = ?self.config.key.kind,
                rejections = self.entry.rejections,
                "Dropping a job record the family holders refuse"
            );
            return Ok(self.clear());
        }
        self.store()
    }
}

/// Whether no drain pass has offered the record yet; such records go before the ones that failed.
fn never_offered(entry: &OutboxEntry) -> bool {
    entry.next_holder == 0 && entry.delivered.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::rows::tests::child_result;
    use crate::tests::records::{Family, REALM, node};
    use aruna_core::structs::execution::job::family::JobRecordError;
    use aruna_core::types::Value;
    use aruna_runner::testing::{RowChanges, child_changes};

    type Step = Result<Next<PublishOutcome>, LifecycleError>;

    fn config(family: &Family, holders: Vec<NodeId>) -> PublishRecordConfig {
        let envelope = family.sign(
            &family.holder,
            aruna_core::structs::execution::job::family::JobFamilyRecord::Spec(Box::new(
                family.spec(),
            )),
        );
        let key = envelope.key();
        PublishRecordConfig {
            placement: family.placement,
            holders,
            record: Box::new(JobRecordFrame::new(envelope).expect("record frame")),
            key,
            attached: Vec::new(),
            serving: (family.target.public(), REALM),
            now_ms: 5,
        }
    }

    fn stored(entry: &OutboxEntry) -> IoResult {
        IoResult::Values(vec![Some(Value::from(
            to_bytes(entry).expect("outbox entry").as_slice(),
        ))])
    }

    /// The entry a step stores while the row still holds `seen`; `None` when it deletes the row.
    fn settled_entry(step: Step, seen: &OutboxEntry) -> Option<OutboxEntry> {
        let Ok(Next::Call(call)) = step else {
            panic!("expected the outbox row change, got {step:?}")
        };
        let seen = Value::from(to_bytes(seen).expect("outbox entry").as_slice());
        let changes = child_changes(call, |_| Some(seen.clone()));
        let stored = changes.writes.first();
        assert_ne!(stored.is_some(), !changes.deletes.is_empty());
        stored.map(|(_, _, value)| from_bytes(value).expect("outbox entry decodes"))
    }

    fn settled() -> IoResult {
        child_result(Ok::<_, IoError>(()))
    }

    fn entry(next_holder: u32, rejections: u32) -> OutboxEntry {
        OutboxEntry {
            queued_at_ms: 1,
            delivered: Vec::new(),
            next_holder,
            rejections,
        }
    }

    fn asked(next: Result<Next<PublishOutcome>, LifecycleError>) -> Vec<NodeId> {
        let Ok(Next::Call(IoCall::Group(group))) = next else {
            panic!("expected a group of publish requests")
        };
        group
            .members
            .into_iter()
            .map(|member| match member {
                Effect::Net(NetEffect::MetadataRequest(request)) => request.peer,
                other => panic!("unexpected member {other:?}"),
            })
            .collect()
    }

    fn refused(holder: NodeId) -> GroupResult {
        refused_for(holder, JobRecordRejection::Invalid)
    }

    fn refused_for(holder: NodeId, reason: JobRecordRejection) -> GroupResult {
        let reply = MetadataTransportMessage::ForwardedJobRecord {
            result: Err(reason),
        };
        replied(holder, &reply)
    }

    fn replied(holder: NodeId, reply: &MetadataTransportMessage) -> GroupResult {
        GroupResult::Done(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
            MetadataAnswer {
                peer: holder,
                elapsed: Duration::ZERO,
                result: Ok(encode_message(reply).expect("reply encodes")),
            },
        )))))
    }

    #[test]
    fn large_record_alone() {
        assert_eq!(publish_lanes(4096, 3), 3);
        assert_eq!(publish_lanes(MAX_RECORD_BYTES + 1, 3), 1);
    }

    #[test]
    fn drops_refused_record() {
        // Holders that stand behind refusing a record must not keep it queued
        // for every drain pass forever.
        let family = Family::new([12u8; 32]);
        let mut operation = PublishRecordOperation::new(config(&family, vec![node(10)]));
        operation.first().expect("outbox read");
        let offer = operation.next(stored(&entry(0, MAX_PUBLISH_REJECTIONS - 1)));
        assert_eq!(asked(offer), vec![node(10)]);
        let results = vec![refused(node(10))];
        let dropped = operation.next(IoResult::Group(GroupEvent::Finished { results }));
        let seen = entry(0, MAX_PUBLISH_REJECTIONS - 1);
        assert_eq!(settled_entry(dropped, &seen), None);
        assert_eq!(
            operation.next(settled()),
            Ok(Next::Done(PublishOutcome::Cleared))
        );
    }

    // A holder without the spec asks for the record again with it, spending no refusal; an old
    // or pruned family clears the entry at once.
    #[test]
    fn offers_spec_again() {
        let family = Family::new([13u8; 32]);
        let refused = |reason| {
            let mut operation = PublishRecordOperation::new(config(&family, vec![node(10)]));
            operation.first().expect("outbox read");
            operation.next(stored(&entry(0, 0))).expect("offer");
            let results = vec![refused_for(node(10), reason)];
            let answer = operation.next(IoResult::Group(GroupEvent::Finished { results }));
            (operation, answer)
        };
        for (reason, outcome) in [
            (JobRecordRejection::StaleFamily, PublishOutcome::Stale),
            (JobRecordRejection::FamilyPruned, PublishOutcome::Cleared),
        ] {
            let (mut operation, answer) = refused(reason);
            assert_eq!(settled_entry(answer, &entry(0, 0)), None);
            assert_eq!(operation.next(settled()), Ok(Next::Done(outcome)));
        }
        let (mut operation, answer) = refused(JobRecordRejection::SpecNeeded);
        let kept = settled_entry(answer, &entry(0, 0)).expect("the entry stays");
        assert_eq!(kept.rejections, 0);
        let done = operation.next(settled());
        assert_eq!(done, Ok(Next::Done(PublishOutcome::SpecNeeded)));
    }

    #[test]
    fn batches_all_holders() {
        // Delivery state must advance beyond one bounded network fan-out.
        let family = Family::new([7u8; 32]);
        let holders: Vec<NodeId> = (10..20).map(node).collect();
        let mut first = PublishRecordOperation::new(config(&family, holders.clone()));
        first.first().expect("outbox read");
        let offer = first.next(stored(&entry(0, 0)));
        assert_eq!(asked(offer), holders[..MAX_RECORD_HOLDERS].to_vec());
        let results = (0..MAX_RECORD_HOLDERS)
            .map(|_| GroupResult::Unfinished)
            .collect();
        let kept = first.next(IoResult::Group(GroupEvent::Finished { results }));
        let stored_entry = settled_entry(kept, &entry(0, 0)).expect("the entry stays");
        assert!(stored_entry.delivered.is_empty());
        assert_eq!(stored_entry.next_holder as usize, MAX_RECORD_HOLDERS);
        assert_eq!(
            first.next(settled()),
            Ok(Next::Done(PublishOutcome::Queued))
        );

        let mut second = PublishRecordOperation::new(config(&family, holders.clone()));
        second.first().expect("outbox read");
        let offer = second.next(stored(&stored_entry));
        assert_eq!(
            asked(offer)[..holders.len() - MAX_RECORD_HOLDERS],
            holders[MAX_RECORD_HOLDERS..]
        );
    }

    // Holders this pass could not reach are not asked again, and the record keeps waiting for
    // them. One owed only to them is marked once, so it no longer counts as never offered.
    #[test]
    fn skips_away_holders() {
        let family = Family::new([18u8; 32]);
        let holders = vec![node(10), node(11)];
        let mut lost = PublishRecordOperation::new(config(&family, holders.clone()));
        lost.first().expect("outbox read");
        assert_eq!(asked(lost.next(stored(&entry(0, 0)))), holders);
        let accepted = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
        let results = vec![GroupResult::Unfinished, replied(node(11), &accepted)];
        let kept = lost.next(IoResult::Group(GroupEvent::Finished { results }));
        assert!(settled_entry(kept, &entry(0, 0)).is_some());
        assert_eq!(lost.unreached, vec![node(10)]);

        let away = BTreeSet::from([node(10)]);
        let mut other = PublishRecordOperation::new(config(&family, holders)).without(away.clone());
        other.first().expect("outbox read");
        assert_eq!(asked(other.next(stored(&entry(0, 0)))), vec![node(11)]);

        let owed = || {
            let publish = PublishRecordOperation::new(config(&family, vec![node(10)]));
            publish.without(away.clone())
        };
        let mut fresh = owed();
        fresh.first().expect("outbox read");
        let marked = fresh.next(stored(&entry(0, 0)));
        let marked = settled_entry(marked, &entry(0, 0)).expect("the entry stays");
        assert!(!never_offered(&marked));
        let mut failed = owed();
        failed.first().expect("outbox read");
        assert_eq!(
            failed.next(stored(&marked)),
            Ok(Next::Done(PublishOutcome::Queued))
        );
    }

    /// A publish that offered its record to node 10 and got `reply`.
    fn answered(
        family: &Family,
        reply: &MetadataTransportMessage,
    ) -> (PublishRecordOperation, Step) {
        let mut operation = PublishRecordOperation::new(config(family, vec![node(10)]));
        operation.first().expect("outbox read");
        operation.next(stored(&entry(0, 0))).expect("offer");
        let results = vec![replied(node(10), reply)];
        let next = operation.next(IoResult::Group(GroupEvent::Finished { results }));
        (operation, next)
    }

    fn cancel_frame(family: &Family) -> JobRecordFrame {
        let cancel = JobFamilyRecord::Cancel(family.cancel(&family.spec()));
        JobRecordFrame::new(family.sign(&family.holder, cancel)).expect("record frame")
    }

    /// A publish whose holder answered with the family's cancel and whose append of that record
    /// ended in `admission`.
    fn cancelled(family: &Family, admission: Admission) -> (PublishRecordOperation, Step) {
        let record = cancel_frame(family);
        let outcome = AppendOutcome {
            key: record.envelope().key(),
            digest: [0; 32],
            admission,
            admitted: 0,
            deferred: false,
        };
        let reply = MetadataTransportMessage::CancelledJobRecord {
            cancel: Box::new(record.clone()),
        };
        let (mut operation, next) = answered(family, &reply);
        let append = AppendRecordOperation::new(AppendRecordConfig {
            realm_id: REALM,
            local_node_id: family.target.public(),
            record,
            local: None,
            origin: RecordOrigin::Handover(node(10)),
            now_ms: 5,
        });
        assert_eq!(next, Ok(Next::Call(IoCall::child(append))));
        let next = operation.next(child_result(Ok::<_, RecordStoreError>(outcome)));
        (operation, next)
    }

    /// Whether `step` writes the entry back with no holder delivered.
    fn keeps_entry(step: Step) -> bool {
        settled_entry(step, &entry(0, 0)).is_some_and(|kept| kept.delivered.is_empty())
    }

    // The executor stores the holder's cancel and stops its runs before the entry goes. A failed
    // stop keeps the entry, so the next pass offers the record again.
    #[test]
    fn stops_before_clearing() {
        let family = Family::new([14u8; 32]);
        let serving = Some((family.target.public(), REALM));
        let stop = || IoCall::child(CancelRunsOperation::new(family.family(), serving, 5));
        for admission in [Admission::Authentic, Admission::Duplicate] {
            let (mut operation, next) = cancelled(&family, admission);
            assert_eq!(next, Ok(Next::Call(stop())));
            let cleared = operation.next(child_result(Ok::<_, IoError>(())));
            assert_eq!(settled_entry(cleared, &entry(0, 0)), None);
            let done = operation.next(settled());
            assert_eq!(done, Ok(Next::Done(PublishOutcome::Cleared)));
        }
        let (mut operation, next) = cancelled(&family, Admission::Authentic);
        assert_eq!(next, Ok(Next::Call(stop())));
        let failed = operation.next(child_result(Err::<(), _>(IoError::Unfinished)));
        assert!(keeps_entry(failed));
        let done = operation.next(settled());
        assert_eq!(done, Ok(Next::Done(PublishOutcome::Queued)));
    }

    // A cancel that is not admitted here stops nothing. One refused for good leaves the delivery
    // as it is, one that waits for its evidence keeps the entry, and another record is no cancel.
    #[test]
    fn unproven_cancel_ignored() {
        let family = Family::new([15u8; 32]);
        let refused = Admission::Rejected(JobRecordError::BadSignature);
        let (_, next) = cancelled(&family, refused);
        assert_eq!(settled_entry(next, &entry(0, 0)), None);
        let waiting = Admission::Pending(PendingNeed::HolderView);
        let (mut operation, next) = cancelled(&family, waiting);
        assert!(keeps_entry(next));
        let done = operation.next(settled());
        assert_eq!(done, Ok(Next::Done(PublishOutcome::Queued)));
        let spec = config(&family, Vec::new()).record;
        let foreign = Box::new(cancel_frame(&Family::new([16u8; 32])));
        for cancel in [spec, foreign] {
            let reply = MetadataTransportMessage::CancelledJobRecord { cancel };
            let (_, next) = answered(&family, &reply);
            assert!(keeps_entry(next));
        }
    }

    // The answer for an uncancelled family clears the entry at once.
    #[test]
    fn accepted_record_clears() {
        let family = Family::new([17u8; 32]);
        let reply = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
        let (mut operation, next) = answered(&family, &reply);
        assert_eq!(settled_entry(next, &entry(0, 0)), None);
        let done = operation.next(settled());
        assert_eq!(done, Ok(Next::Done(PublishOutcome::Cleared)));
    }

    // An entry queued again while its holders are asked, as after a new holder joined, stays.
    #[test]
    fn requeued_entry_stays() {
        let family = Family::new([19u8; 32]);
        let reply = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
        let (_, next) = answered(&family, &reply);
        let Ok(Next::Call(clear)) = next else {
            panic!("expected the outbox row change");
        };
        let queued = OutboxEntry {
            queued_at_ms: 9,
            ..entry(0, 0)
        };
        let queued = Value::from(to_bytes(&queued).expect("outbox entry").as_slice());
        let changes = child_changes(clear, |_| Some(queued.clone()));
        assert_eq!(changes, RowChanges::default());
    }

    #[test]
    fn rejects_unfit_result() {
        let family = Family::new([9u8; 32]);
        let mut operation = PublishRecordOperation::new(config(&family, vec![node(10)]));
        operation.first().expect("outbox read");
        assert!(matches!(
            operation.next(IoResult::Woke),
            Err(LifecycleError::UnexpectedEvent { .. })
        ));
    }
}
