//! Runs the placement transition steps this node owns: freeze, join, pull, verify and sign.
//! A target node never mints a genesis, since a rival genesis would split the topic forever.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::backoff::conflict_backoff;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxRecord, ShardManifest, shard_topic_id};
use aruna_core::document_apply::ApplyError;
use aruna_core::effects::ShardNetEffect;
use aruna_core::errors::StorageError;
use aruna_core::events::ShardNetEvent;
use aruna_core::git::PENDING;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, FAMILY_OUTBOX_KEYSPACE, NODE_STATE_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::fence::{
    document_fence_read, fence_read, stored_generation, write_generation,
};
use aruna_core::placement::holds_placement;
use aruna_core::placement::transition::{
    TransitionRequest, expansion_buckets, holders_in_map, plan_transition,
};
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::execution::job::family::JobRecordKey;
use aruna_core::structs::execution::job::record_keys::handover_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::{PlacementRef, shard_for_subject};
use aruna_core::structs::placement::transition::{
    DrainLimit, PlacementTransition, ProofClaim, TransitionLimits, TransitionStatus,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use tracing::{debug, warn};

use crate::document_repository::{GetConfigError, GetConfigOperation};
use crate::placement::mutation::PlacementMutationOperation;
use crate::realm::mutate_placement::{
    CONFLICT_ATTEMPTS, MutatePlacementConfig, MutatePlacementError, MutatePlacementOperation,
    RealmPlacementMutation, is_management,
};
use crate::shard::pull::PullTopicsOperation;
use crate::shard::records::ShardRecordsOperation;
use crate::shard::verify::{ConvergeOperation, forget_verification};
use crate::shard::{AssembleManifestOperation, ManifestError, shard_answer, shard_call};
use crate::sync::document_outbox::OutboxTimerOperation;
use crate::sync::outbox::record::outbox_stream_prefixes;

/// Fence close attempts before a persistent transaction conflict is reported.
const CLOSE_ATTEMPTS: usize = 4;
const OUTBOX_PAGE_SIZE: usize = 256;

type PassTurn = Result<Next<bool>, IoError>;

type CompletionTurn = Result<Next<StepPlan>, IoError>;

/// Runs every transition step the local node owns. Answers whether a step is
/// still outstanding, so the caller re-arms the placement retry.
#[derive(Debug, PartialEq)]
pub struct ProcessTransitionsOperation {
    realm_id: RealmId,
    local: NodeId,
    config: Arc<RealmConfigDocument>,
    now_ms: u64,
    stage: PassStage,
    pending: bool,
    departed: bool,
    /// Whether this node still hands over the job families of a bucket a cutover took from it.
    handing: bool,
    /// Batched, to avoid one conflict-prone realm-config transaction per bucket and node.
    steps: Vec<RealmPlacementMutation>,
    /// Reversed, so the next step pops off the end.
    work: Vec<BucketWork>,
}

#[derive(Debug, PartialEq)]
enum PassStage {
    Activations,
    Expansions,
    Work,
    Submit,
    Kick,
}

/// A bucket step that needs I/O. The pass runs them in the order of the buckets, the drains last.
#[derive(Debug, PartialEq)]
enum BucketWork {
    Drain(usize, PlacementRef),
    Barrier(usize, PlacementRef),
    Completion(usize, PlacementRef),
}

impl Operation for ProcessTransitionsOperation {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> PassTurn {
        let run = ActivationsOperation::new(self.realm_id, self.local, self.config.clone());
        Ok(Next::Call(IoCall::child(run)))
    }

    fn next(&mut self, result: IoResult) -> PassTurn {
        match self.stage {
            PassStage::Activations => {
                self.pending = result.child::<bool, IoError>()??;
                self.stage = PassStage::Expansions;
                let run = ExpansionsOperation::new(self.realm_id, self.local, self.config.clone());
                Ok(Next::Call(IoCall::child(run)))
            }
            PassStage::Expansions => {
                self.pending |= result.child::<bool, IoError>()??;
                if self.config.placement_transitions.is_empty() {
                    return Ok(Next::Done(self.pending));
                }
                self.plan_work();
                self.next_work()
            }
            PassStage::Work => {
                match result.child::<StepPlan, IoError>()?? {
                    StepPlan::Ready(mutation) => self.steps.push(mutation),
                    // A stall is diagnostics: reduce it once and keep the retry armed.
                    StepPlan::Stalled(mutation) => {
                        self.steps.push(mutation);
                        self.pending = true;
                    }
                    StepPlan::Pending => self.pending = true,
                    StepPlan::Done => {}
                }
                self.next_work()
            }
            PassStage::Submit => {
                self.pending |= result.child::<bool, IoError>()??;
                self.kick()
            }
            PassStage::Kick => {
                if let Err(error) = result.child::<(), ApplyError>()? {
                    warn!(%error, "Failed to scan document sync outbox");
                }
                if !self.handing {
                    return Ok(Next::Done(self.pending));
                }
                // The job outbox pass queues the families of the moved buckets and sends them.
                let wake = TaskEffect::ResetTimer {
                    key: TaskKey::DrainFamilyOutbox,
                    after: Duration::ZERO,
                };
                Ok(Next::Then {
                    output: self.pending,
                    calls: vec![IoCall::task(wake)],
                })
            }
        }
    }
}

impl ProcessTransitionsOperation {
    pub fn new(realm_id: RealmId, local: NodeId, config: Arc<RealmConfigDocument>) -> Self {
        Self {
            realm_id,
            local,
            config,
            now_ms: 0,
            stage: PassStage::Activations,
            pending: false,
            departed: false,
            handing: false,
            steps: Vec::new(),
            work: Vec::new(),
        }
    }

    fn plan_work(&mut self) {
        let (config, local) = (self.config.clone(), self.local);
        let mut work = Vec::new();
        for (index, transition) in config.placement_transitions.iter().enumerate() {
            if transition_stale(&config, transition) {
                // A plan whose incomplete buckets all have stale predecessors can
                // never apply; abort it so the strategy's in-flight slot frees.
                if is_management(&config, local) {
                    let id = transition.plan.transition_id;
                    self.steps.push(RealmPlacementMutation::AbortTransition(id));
                }
                continue;
            }
            // One window function decides execution and membership alike: only
            // admitted buckets run, and only their targets join topics.
            let admitted: Vec<u32> = (transition.plan.admitted_buckets(&transition.completed))
                .map(|bucket| bucket.bucket)
                .collect();
            for bucket in &transition.plan.buckets {
                let placement = PlacementRef {
                    strategy_id: transition.plan.strategy_id,
                    shard: bucket.bucket,
                };
                if let Some(completion) = transition.completion(bucket.bucket) {
                    let departing = bucket.old_holders.contains(&local)
                        && !bucket.target_holders.contains(&local);
                    self.departed |= departing;
                    self.handing |= departing
                        && placement.strategy_id == config.family_strategy_id
                        && !transition.drain_reported(bucket.bucket, local);
                    // Past the bucket's grace, a departing holder owes a drain
                    // report before its retention may end.
                    let grace = transition.plan.limits.grace_ms;
                    if departing
                        && self.now_ms >= completion.completed_at_ms.saturating_add(grace)
                        && !transition.drain_reported(bucket.bucket, local)
                    {
                        work.push(BucketWork::Drain(index, placement));
                    }
                    continue;
                }
                // An observed abort stops this node from submitting anything
                // further: the un-cut buckets simply never complete.
                if !matches!(transition.status, TransitionStatus::Active) {
                    continue;
                }
                if !admitted.contains(&bucket.bucket) {
                    self.pending = true;
                    continue;
                }
                if bucket.old_holders.contains(&local) {
                    work.push(BucketWork::Barrier(index, placement));
                }
                if bucket.target_holders.contains(&local) {
                    work.push(BucketWork::Completion(index, placement));
                }
            }
        }
        // A drain names this node's last change, so nothing slow may run between it and the report.
        work.sort_by_key(|step| matches!(step, BucketWork::Drain(..)));
        work.reverse();
        self.work = work;
    }

    fn transition(&self, index: usize) -> Result<PlacementTransition, IoError> {
        (self.config.placement_transitions.get(index).cloned()).ok_or(IoError::Unexpected {
            expected: "a placement transition",
            got: "none",
        })
    }

    fn next_work(&mut self) -> PassTurn {
        self.stage = PassStage::Work;
        let (realm_id, local) = (self.realm_id, self.local);
        match self.work.pop() {
            Some(BucketWork::Drain(index, placement)) => {
                let transition = self.transition(index)?;
                let mut step = DrainStepOperation::new(realm_id, &transition, &placement, local);
                step.families = FamilyBlockerOperation::new(&self.config, &transition, &placement);
                step.held = holds_placement(&self.config, &placement, local);
                step.present = write_generation(&self.config, &placement);
                Ok(Next::Call(IoCall::child(step)))
            }
            Some(BucketWork::Barrier(index, placement)) => {
                let transition = self.transition(index)?;
                let step = BarrierStepOperation::new(realm_id, local, &transition, &placement);
                Ok(Next::Call(IoCall::child(step)))
            }
            Some(BucketWork::Completion(index, placement)) => {
                let transition = self.transition(index)?;
                let step = CompletionStepOperation::new(realm_id, local, &transition, &placement);
                Ok(Next::Call(IoCall::child(step)))
            }
            None => self.submit(),
        }
    }

    fn submit(&mut self) -> PassTurn {
        if self.steps.is_empty() {
            return self.kick();
        }
        self.stage = PassStage::Submit;
        let steps = std::mem::take(&mut self.steps);
        let submit = SubmitStepsOperation::new(realm_actor(self.realm_id, self.local), steps);
        Ok(Next::Call(IoCall::child(submit)))
    }

    /// Flushes before grace ends so writes accepted before cutover reach the topic.
    fn kick(&mut self) -> PassTurn {
        if !self.departed {
            return Ok(Next::Done(self.pending));
        }
        self.stage = PassStage::Kick;
        Ok(Next::Call(IoCall::child(OutboxTimerOperation::new())))
    }
}

/// Durably closes `placement` through `generation`, so no later transaction is
/// admitted and every uncommitted one conflicts. Monotone and idempotent; an
/// unparseable stored value is overwritten rather than bricking the bucket.
#[derive(Debug, PartialEq)]
pub struct CloseFenceOperation {
    realm_id: RealmId,
    placement: PlacementRef,
    generation: u64,
    /// Whether it is the second fence, for changes of documents alone.
    documents: bool,
    attempts: usize,
}

impl Operation for CloseFenceOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(self.attempt())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match result.child::<(), IoError>()? {
            Err(IoError::Conflict) if self.attempts < CLOSE_ATTEMPTS => Ok(self.attempt()),
            outcome => outcome.map(Next::Done),
        }
    }
}

impl CloseFenceOperation {
    pub fn new(realm_id: RealmId, placement: PlacementRef, generation: u64) -> Self {
        Self {
            realm_id,
            placement,
            generation,
            documents: false,
            attempts: 0,
        }
    }

    /// Closes the bucket for changes of documents on a node that left it.
    fn of_documents(realm_id: RealmId, placement: PlacementRef, generation: u64) -> Self {
        Self {
            documents: true,
            ..Self::new(realm_id, placement, generation)
        }
    }

    fn attempt(&mut self) -> Next<()> {
        self.attempts += 1;
        let (key_space, key) = match self.documents {
            true => document_fence_read(&self.realm_id, &self.placement),
            false => fence_read(&self.realm_id, &self.placement),
        };
        Next::Call(IoCall::child(FenceAttemptOperation {
            key_space,
            key,
            placement: self.placement,
            generation: self.generation,
            writing: false,
        }))
    }
}

/// Closes the bucket's write fence, then reports it drained once no accepted document waits, and
/// no journalled eviction, no queued record and no job family record to hand over remains. The
/// durable close comes first: an empty scan alone proves nothing about a pre-cutover writer.
#[derive(Debug, PartialEq)]
struct DrainStepOperation {
    realm_id: RealmId,
    transition_id: ulid::Ulid,
    placement: PlacementRef,
    local: NodeId,
    closed: Option<u64>,
    /// Whether a later cutover gave the bucket back. A holder publishes what a lost chain leaves,
    /// so its topic stays open for the winning one.
    held: bool,
    /// The activation this node knows.
    present: Option<u64>,
    /// The check of a bucket that holds job families, after the one of the document outbox.
    families: Option<FamilyBlockerOperation>,
    /// The frontier this node reported as its barrier; empty if a forced cutover did without.
    barrier: irokle::ActorClock,
    stage: DrainStage,
}

#[derive(Debug, PartialEq)]
enum DrainStage {
    Close,
    Topic,
    Forget,
    Records,
    Documents,
    Blocker,
    Position,
}

impl Operation for DrainStepOperation {
    type Output = StepPlan;
    type Error = IoError;

    /// Without the mark that goes here, a shard is only compared once more.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<StepPlan>, IoError> {
        let Some(closed) = self.closed else {
            return Ok(Next::Done(StepPlan::Done));
        };
        let close = CloseFenceOperation::new(self.realm_id, self.placement, closed);
        Ok(Next::Call(IoCall::child(close)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<StepPlan>, IoError> {
        match self.stage {
            DrainStage::Close => {
                if let Err(error) = result.child::<(), IoError>()? {
                    debug!(error = %error, "Transition drain could not close the write fence");
                    return Ok(Next::Done(StepPlan::Pending));
                }
                if self.held {
                    return Ok(self.blocker());
                }
                self.stage = DrainStage::Topic;
                let topic = shard_topic_id(self.realm_id, &self.placement);
                Ok(Next::Call(shard_call(ShardNetEffect::Close(topic))))
            }
            DrainStage::Topic => {
                match shard_answer(result)? {
                    // Without a net handle this node holds no shard topic to close.
                    ShardNetEvent::Closed(Ok(false)) | ShardNetEvent::NoNetwork => {}
                    ShardNetEvent::Closed(Ok(true)) => return Ok(Next::Done(StepPlan::Pending)),
                    ShardNetEvent::Closed(Err(error)) => {
                        debug!(error = %error, "Transition drain could not close the shard topic");
                        return Ok(Next::Done(StepPlan::Pending));
                    }
                    _ => {
                        return Err(IoError::Unexpected {
                            expected: "ShardNetEvent::Closed",
                            got: "another shard answer",
                        });
                    }
                }
                // A return of the bucket compares it again, with what others wrote meanwhile.
                self.stage = DrainStage::Forget;
                let forget = forget_verification(self.realm_id, &self.placement);
                Ok(Next::Call(forget))
            }
            DrainStage::Forget => {
                result.done()?;
                // An accepted create is queued only once it is entered, so it is looked for first.
                self.stage = DrainStage::Records;
                let records =
                    ShardRecordsOperation::leaving(self.realm_id, self.placement, self.local);
                Ok(Next::Call(IoCall::child(records)))
            }
            DrainStage::Records => match result.child::<bool, IoError>()? {
                // A change that began before the cutover may read the settings after it.
                Ok(true) => {
                    self.stage = DrainStage::Documents;
                    let last = self.present.max(self.closed).unwrap_or_default();
                    let ids = (self.realm_id, self.placement);
                    let close = CloseFenceOperation::of_documents(ids.0, ids.1, last);
                    Ok(Next::Call(IoCall::child(close)))
                }
                waits => {
                    debug!(?waits, "Transition drain waits for an accepted document");
                    Ok(Next::Done(StepPlan::Pending))
                }
            },
            DrainStage::Documents => match result.child::<(), IoError>()? {
                Ok(()) => Ok(self.blocker()),
                Err(error) => {
                    debug!(%error, "Transition drain could not close the shard for documents");
                    Ok(Next::Done(StepPlan::Pending))
                }
            },
            DrainStage::Blocker => {
                let blocker = match result.child::<Option<DrainBlocker>, IoError>()? {
                    Ok(None) => {
                        if let Some(families) = self.families.take() {
                            return Ok(Next::Call(IoCall::child(families)));
                        }
                        // Read last: until here a queued change could still get a number.
                        self.stage = DrainStage::Position;
                        let topic = shard_topic_id(self.realm_id, &self.placement);
                        return Ok(Next::Call(shard_call(ShardNetEffect::OwnPosition(topic))));
                    }
                    Ok(Some(blocker)) => format!("{blocker:?}"),
                    Err(error) => error.to_string(),
                };
                debug!(
                    %blocker,
                    strategy_id = %self.placement.strategy_id,
                    bucket = self.placement.shard,
                    "Transition drain cannot report the bucket yet"
                );
                Ok(Next::Done(StepPlan::Pending))
            }
            DrainStage::Position => Ok(Next::Done(match shard_answer(result)? {
                ShardNetEvent::Position(Ok(Some(limit))) if self.is_complete(&limit) => {
                    let limit = postcard::to_allocvec(&limit);
                    self.report(Some(
                        limit.map_err(|error| IoError::Codec(error.to_string()))?,
                    ))
                }
                // A node without the topic has no history there that could end.
                ShardNetEvent::Position(Ok(None)) | ShardNetEvent::NoNetwork => self.report(None),
                answer => {
                    debug!(?answer, "Transition drain cannot name its last change yet");
                    StepPlan::Pending
                }
            })),
        }
    }
}

impl DrainStepOperation {
    fn new(
        realm_id: RealmId,
        transition: &PlacementTransition,
        placement: &PlacementRef,
        local: NodeId,
    ) -> Self {
        let bucket = transition.plan.bucket_plan(placement.shard);
        Self {
            realm_id,
            transition_id: transition.plan.transition_id,
            placement: *placement,
            local,
            closed: bucket.map(|bucket| bucket.predecessor_epoch),
            held: false,
            present: None,
            families: None,
            barrier: (transition.barriers.iter())
                .find(|barrier| barrier.bucket == placement.shard && barrier.reported_by == local)
                .and_then(|barrier| postcard::from_bytes(&barrier.frontier).ok())
                .unwrap_or_default(),
            stage: DrainStage::Close,
        }
    }

    /// Whether `limit` covers what this node said it had written before the cutover. One restored
    /// from an earlier backup lacks some of it until its peers gave it back.
    fn is_complete(&self, limit: &DrainLimit) -> bool {
        let topic = shard_topic_id(self.realm_id, &self.placement);
        let own = irokle::PeerId::from_bytes(*self.local.as_bytes());
        (self
            .barrier
            .iter()
            .filter(|(actor, _)| actor.belongs_to(topic, own)))
        .all(|(actor, number)| limit.last.get(actor) >= *number)
    }

    fn report(&self, limit: Option<Vec<u8>>) -> StepPlan {
        StepPlan::Ready(RealmPlacementMutation::ReportDrained {
            transition_id: self.transition_id,
            bucket: self.placement.shard,
            reported_by: self.local,
            limit,
            generation: self.present,
        })
    }

    fn blocker(&mut self) -> Next<StepPlan> {
        self.stage = DrainStage::Blocker;
        // What was accepted before the cutover may be queued after it, or after a second one. So every
        // queued record counts, unless this node holds the bucket again and writes all the time.
        let closed = match self.held {
            true => self.closed.unwrap_or_default(),
            false => u64::MAX,
        };
        Next::Call(IoCall::child(DrainBlockerOperation::new(
            &self.placement,
            closed,
        )))
    }
}

/// The first reason `placement` cannot be reported drained through `closed`.
/// The eviction journal comes first: a scan that already passed a stream proves
/// nothing about rows the eviction hand-off commits afterwards.
#[derive(Debug, PartialEq)]
struct DrainBlockerOperation {
    placement: PlacementRef,
    closed: u64,
    /// Reversed, so the next stream pops off the end.
    prefixes: Vec<&'static [u8]>,
    pages: Option<PrefixPages>,
}

/// Why a bucket is not drained yet. Named so the order of the checks is
/// testable: an eviction converted between them enqueues replacement rows a
/// finished scan has already passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DrainBlocker {
    Eviction,
    OutboxRow,
    /// The job family records of the bucket are not all queued for its new holders yet.
    Handover,
    /// A queued job family record still waits for one of them.
    FamilyRow,
}

impl Operation for DrainBlockerOperation {
    type Output = Option<DrainBlocker>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Option<DrainBlocker>>, IoError> {
        Ok(Next::Call(shard_call(ShardNetEffect::EvictionPending(
            self.placement,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<DrainBlocker>>, IoError> {
        let Some(pages) = self.pages.as_mut() else {
            return match shard_answer(result)? {
                ShardNetEvent::Flag(true) => Ok(Next::Done(Some(DrainBlocker::Eviction))),
                // No net handle means no eviction source, so nothing can be journalled.
                ShardNetEvent::Flag(false) | ShardNetEvent::NoNetwork => self.next_stream(),
                _ => Err(IoError::Unexpected {
                    expected: "ShardNetEvent::Flag",
                    got: "another shard answer",
                }),
            };
        };
        // An unfenced row carries generation zero and always counts.
        let blocked = pages.take(result)?.iter().any(|(_, row)| {
            postcard::from_bytes::<DocumentOutboxRecord>(row).is_ok_and(|record| {
                record.placement == self.placement && record.generation <= self.closed
            })
        });
        if blocked {
            return Ok(Next::Done(Some(DrainBlocker::OutboxRow)));
        }
        if pages.done() {
            return self.next_stream();
        }
        Ok(Next::Call(pages.call()))
    }
}

impl DrainBlockerOperation {
    fn new(placement: &PlacementRef, closed: u64) -> Self {
        let mut prefixes = outbox_stream_prefixes().to_vec();
        prefixes.reverse();
        Self {
            placement: *placement,
            closed,
            prefixes,
            pages: None,
        }
    }

    fn next_stream(&mut self) -> Result<Next<Option<DrainBlocker>>, IoError> {
        let Some(prefix) = self.prefixes.pop() else {
            return Ok(Next::Done(None));
        };
        let pages = PrefixPages::new(SYNC_OUTBOX_KEYSPACE, prefix.to_vec(), OUTBOX_PAGE_SIZE);
        let call = pages.call();
        self.pages = Some(pages);
        Ok(Next::Call(call))
    }
}

/// The first reason the job families of a moved bucket are not handed over yet. The handover row
/// comes first: it follows every queued record, so without it an empty outbox proves nothing.
#[derive(Debug, PartialEq)]
struct FamilyBlockerOperation {
    handover: Key,
    shard: u32,
    shard_count: u32,
    pages: Option<PrefixPages>,
}

impl Operation for FamilyBlockerOperation {
    type Output = Option<DrainBlocker>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Option<DrainBlocker>>, IoError> {
        Ok(Next::Call(read_row(
            NODE_STATE_KEYSPACE,
            self.handover.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<DrainBlocker>>, IoError> {
        let Some(pages) = self.pages.as_mut() else {
            if result.value()?.is_none() {
                return Ok(Next::Done(Some(DrainBlocker::Handover)));
            }
            let pages = PrefixPages::new(FAMILY_OUTBOX_KEYSPACE, Vec::new(), OUTBOX_PAGE_SIZE);
            let call = pages.call();
            self.pages = Some(pages);
            return Ok(Next::Call(call));
        };
        let waits = pages.take(result)?.iter().any(|(key, _)| {
            JobRecordKey::from_bytes(key).is_ok_and(|key| {
                let subject = &key.family.submission_id.0;
                shard_for_subject(subject, self.shard_count) == self.shard
            })
        });
        if waits {
            return Ok(Next::Done(Some(DrainBlocker::FamilyRow)));
        }
        if pages.done() {
            return Ok(Next::Done(None));
        }
        Ok(Next::Call(pages.call()))
    }
}

impl FamilyBlockerOperation {
    /// `None` for a bucket of a strategy that places no job families.
    fn new(
        config: &RealmConfigDocument,
        transition: &PlacementTransition,
        placement: &PlacementRef,
    ) -> Option<Self> {
        let strategy = (config.strategy(&config.family_strategy_id))
            .filter(|strategy| strategy.strategy_id == placement.strategy_id)?;
        Some(Self {
            handover: handover_key(transition.plan.transition_id, placement.shard),
            shard: placement.shard,
            shard_count: strategy.shard_count,
            pages: None,
        })
    }
}

/// Freezes this old holder's frontier for the bucket, once. A leaving holder first applies the
/// pushes it accepted, since no other node knows that their metadata still waits.
#[derive(Debug, PartialEq)]
struct BarrierStepOperation {
    realm_id: RealmId,
    local: NodeId,
    transition_id: ulid::Ulid,
    placement: PlacementRef,
    reported: bool,
    departing: bool,
    grace_ms: u64,
    now_ms: u64,
}

impl Operation for BarrierStepOperation {
    type Output = StepPlan;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<StepPlan>, IoError> {
        if self.reported {
            return Ok(Next::Done(StepPlan::Done));
        }
        if self.departing {
            let since_ms = self.now_ms.saturating_sub(self.grace_ms);
            let waiting = WaitingMergesOperation::new(self.placement, since_ms);
            return Ok(Next::Call(IoCall::child(waiting)));
        }
        Ok(self.assemble())
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn next(&mut self, result: IoResult) -> Result<Next<StepPlan>, IoError> {
        if std::mem::take(&mut self.departing) {
            let waits = result.child::<bool, IoError>()??;
            debug!(
                waits,
                bucket = self.placement.shard,
                "Looked for waiting Git merges"
            );
            return Ok(match waits {
                true => Next::Done(StepPlan::Pending),
                false => self.assemble(),
            });
        }
        Ok(Next::Done(
            match result.child::<ShardManifest, ManifestError>()? {
                Ok(manifest) => StepPlan::Ready(RealmPlacementMutation::ReportBarrier {
                    transition_id: self.transition_id,
                    bucket: self.placement.shard,
                    reported_by: self.local,
                    frontier: manifest.cursor,
                }),
                Err(error) => {
                    debug!(error = %error, "Cannot assemble a transition barrier frontier yet");
                    StepPlan::Pending
                }
            },
        ))
    }
}

impl BarrierStepOperation {
    fn new(
        realm_id: RealmId,
        local: NodeId,
        transition: &PlacementTransition,
        placement: &PlacementRef,
    ) -> Self {
        let reported = transition
            .barriers
            .iter()
            .any(|barrier| barrier.bucket == placement.shard && barrier.reported_by == local);
        let bucket = transition.plan.bucket_plan(placement.shard);
        Self {
            realm_id,
            local,
            transition_id: transition.plan.transition_id,
            placement: *placement,
            reported,
            departing: bucket.is_some_and(|bucket| !bucket.target_holders.contains(&local)),
            grace_ms: transition.plan.limits.grace_ms,
            now_ms: 0,
        }
    }

    fn assemble(&self) -> Next<StepPlan> {
        let assemble = AssembleManifestOperation::new(self.realm_id, self.placement);
        Next::Call(IoCall::child(assemble))
    }
}

/// Whether a push accepted here since `since_ms` still waits to change a document of `placement`.
/// An older one waits for something only a person can change, which must not hold up a move, and
/// the later pushes of its document wait behind it.
#[derive(Debug, PartialEq)]
struct WaitingMergesOperation {
    placement: PlacementRef,
    since_ms: u64,
    pages: PrefixPages,
    /// The document of the last row seen, whose oldest push is known already.
    seen: Key,
    reading: bool,
}

impl Operation for WaitingMergesOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if std::mem::take(&mut self.reading) {
            let moves = |row: &Value| {
                postcard::from_bytes::<MetadataRegistryRecord>(row)
                    .is_ok_and(|record| record.placement == self.placement)
            };
            if result.values()?.iter().flatten().any(moves) {
                return Ok(Next::Done(true));
            }
        } else {
            // A row is keyed by its document and the id that its push got when it was accepted.
            let rows = self.pages.take(result)?;
            let young = |key: &Key| {
                let accepted = <[u8; 16]>::try_from(key.get(16..32)?).ok()?;
                let accepted = ulid::Ulid::from_bytes(accepted).timestamp_ms();
                (accepted >= self.since_ms).then(|| Key::from(&key[..16]))
            };
            let mut documents = BTreeSet::new();
            for (key, _) in &rows {
                let document = key.get(..16).unwrap_or_default();
                if *document != *self.seen {
                    self.seen = Key::from(document);
                    documents.extend(young(key));
                }
            }
            if !documents.is_empty() {
                self.reading = true;
                let reads = documents
                    .into_iter()
                    .map(|key| (DOCUMENT_INDEX_KEYSPACE, key));
                return Ok(Next::Call(IoCall::Read(reads.collect())));
            }
        }
        match self.pages.done() {
            true => Ok(Next::Done(false)),
            false => Ok(Next::Call(self.pages.call())),
        }
    }
}

impl WaitingMergesOperation {
    fn new(placement: PlacementRef, since_ms: u64) -> Self {
        Self {
            placement,
            since_ms,
            pages: PrefixPages::new(PENDING, Vec::new(), OUTBOX_PAGE_SIZE),
            seen: Key::from(Vec::new()),
            reading: false,
        }
    }
}

/// Joins, pulls, verifies, and proves the bucket from the target side.
#[derive(Debug, PartialEq)]
struct CompletionStepOperation {
    realm_id: RealmId,
    local: NodeId,
    transition: PlacementTransition,
    placement: PlacementRef,
    sources: Vec<NodeId>,
    required: irokle::ActorClock,
    stage: CompletionStage,
}

#[derive(Debug, PartialEq)]
enum CompletionStage {
    Exists,
    Pull,
    Converge,
    /// The registry entries of the shard's documents, which lists and searches here rest on.
    Records,
    Root,
    Activation([u8; 32]),
    Sign,
}

impl Operation for CompletionStepOperation {
    type Output = StepPlan;
    type Error = IoError;

    fn first(&mut self) -> CompletionTurn {
        let (shard, local) = (self.placement.shard, self.local);
        let proved = self
            .transition
            .proofs_for(shard)
            .any(|proof| proof.holder == local && self.transition.proof_valid(shard, proof));
        let Some(bucket) = self.transition.plan.bucket_plan(shard).filter(|_| !proved) else {
            return Ok(Next::Done(StepPlan::Done));
        };
        // Until every old holder has fenced there is no reference frontier, so a
        // proof would attest to a moving target.
        if !self
            .transition
            .barrier_established(shard, &bucket.old_holders)
        {
            return Ok(Next::Done(StepPlan::Pending));
        }
        self.sources = (bucket.old_holders.iter().copied())
            .filter(|holder| *holder != local)
            .collect();
        if self.sources.is_empty() {
            return self.verify();
        }
        Ok(Next::Call(shard_call(ShardNetEffect::Existing(vec![
            self.topic(),
        ]))))
    }

    fn next(&mut self, result: IoResult) -> CompletionTurn {
        match std::mem::replace(&mut self.stage, CompletionStage::Sign) {
            CompletionStage::Exists => match shard_answer(result)? {
                ShardNetEvent::Existing(topics) if !topics.contains(&self.topic()) => {
                    // Join-only: this adopts an existing genesis and can never mint one.
                    self.stage = CompletionStage::Pull;
                    let pull = PullTopicsOperation::new(vec![self.topic()], self.sources.clone());
                    Ok(Next::Call(IoCall::child(pull)))
                }
                ShardNetEvent::Existing(_) => self.verify(),
                _ => Ok(Next::Done(StepPlan::Pending)),
            },
            CompletionStage::Pull => {
                drop(result.child::<bool, IoError>()?);
                self.verify()
            }
            CompletionStage::Converge => {
                match result.child::<Option<(NodeId, [u8; 32])>, IoError>()?? {
                    Some(_) => self.records(),
                    None => Ok(Next::Done(self.stalled())),
                }
            }
            CompletionStage::Records => match result.child::<bool, IoError>()?? {
                true => self.root_call(),
                false => Ok(Next::Done(StepPlan::Pending)),
            },
            CompletionStage::Root => match shard_answer(result)? {
                ShardNetEvent::Root(Ok(root)) => {
                    self.stage = CompletionStage::Activation(root);
                    let read = GetConfigOperation::new(self.realm_id);
                    Ok(Next::Call(IoCall::child(read)))
                }
                ShardNetEvent::Root(Err(error)) => {
                    debug!(error = %error, "Cannot hash the transition checkpoint frontier");
                    Ok(Next::Done(StepPlan::Pending))
                }
                _ => Ok(Next::Done(StepPlan::Pending)),
            },
            // The activation is read back, so the proof commits to the epoch the
            // reducer will compare it against.
            CompletionStage::Activation(root) => {
                match result.child::<RealmConfigDocument, GetConfigError>()? {
                    Ok(config) => self.sign(root, &config),
                    Err(error) => {
                        warn!(error = %error, "realm config unavailable");
                        Ok(Next::Done(StepPlan::Pending))
                    }
                }
            }
            CompletionStage::Sign => Ok(Next::Done(match shard_answer(result)? {
                ShardNetEvent::Proof(proof) => {
                    StepPlan::Ready(RealmPlacementMutation::SubmitCompletion {
                        transition_id: self.transition.plan.transition_id,
                        strategy_id: self.transition.plan.strategy_id,
                        proof,
                    })
                }
                _ => StepPlan::Pending,
            })),
        }
    }
}

impl CompletionStepOperation {
    fn new(
        realm_id: RealmId,
        local: NodeId,
        transition: &PlacementTransition,
        placement: &PlacementRef,
    ) -> Self {
        Self {
            realm_id,
            local,
            transition: transition.clone(),
            placement: *placement,
            sources: Vec::new(),
            required: irokle::ActorClock::default(),
            stage: CompletionStage::Exists,
        }
    }

    fn topic(&self) -> irokle::TopicId {
        shard_topic_id(self.realm_id, &self.placement)
    }

    fn records(&mut self) -> CompletionTurn {
        self.stage = CompletionStage::Records;
        let records = ShardRecordsOperation::new(self.realm_id, self.placement);
        Ok(Next::Call(IoCall::child(records)))
    }

    fn root_call(&mut self) -> CompletionTurn {
        self.stage = CompletionStage::Root;
        Ok(Next::Call(shard_call(ShardNetEffect::FrontierRoot {
            topic: self.topic(),
            frontier: self.required.clone(),
        })))
    }

    /// Joins the barriers of the old holders; an undecodable one leaves the bucket pending.
    fn join_barriers(&mut self) -> Result<bool, IoError> {
        let shard = self.placement.shard;
        let Some(bucket) = self.transition.plan.bucket_plan(shard) else {
            return Ok(false);
        };
        let barriers = (self.transition.barriers.iter())
            .filter(|barrier| barrier.bucket == shard)
            .filter(|barrier| bucket.old_holders.contains(&barrier.reported_by));
        for barrier in barriers {
            let Ok(frontier) = postcard::from_bytes::<irokle::ActorClock>(&barrier.frontier) else {
                debug!(
                    reported_by = %barrier.reported_by,
                    "Undecodable barrier frontier; leaving the bucket pending"
                );
                return Ok(false);
            };
            self.required.merge(&frontier);
        }
        Ok(true)
    }

    fn verify(&mut self) -> CompletionTurn {
        if !self.join_barriers()? {
            return Ok(Next::Done(StepPlan::Pending));
        }
        // A source-less bucket still binds its fenced frontier and topic genesis,
        // not its moving live fingerprint.
        if self.sources.is_empty() {
            return self.records();
        }
        // Proofs dominate all reported fenced frontiers, including unreachable pull sources.
        self.stage = CompletionStage::Converge;
        let converge = ConvergeOperation::new(
            self.realm_id,
            self.placement,
            &self.sources,
            Some(self.required.clone()),
        );
        Ok(Next::Call(IoCall::child(converge)))
    }

    /// Surfaces the bounded failure once per reporter; the reduced record keeps the
    /// report idempotent across retries.
    fn stalled(&self) -> StepPlan {
        let shard = self.placement.shard;
        debug!(
            strategy = %self.placement.strategy_id,
            shard,
            "No old holder served a verifiable shard copy yet"
        );
        let reported = (self.transition.stalls.iter())
            .any(|stall| stall.bucket == shard && stall.reported_by == self.local);
        if reported {
            return StepPlan::Pending;
        }
        StepPlan::Stalled(RealmPlacementMutation::ReportStall {
            transition_id: self.transition.plan.transition_id,
            bucket: shard,
            reported_by: self.local,
            reason: "no old holder served a verifiable copy".to_string(),
        })
    }

    fn sign(&mut self, root: [u8; 32], config: &RealmConfigDocument) -> CompletionTurn {
        let shard = self.placement.shard;
        let transition = &self.transition;
        let activation = config
            .activation(&self.placement.strategy_id, shard)
            .map(|activation| activation.activation_epoch);
        let predecessor =
            (transition.plan.bucket_plan(shard)).map(|bucket| bucket.predecessor_epoch);
        // Never sign a tuple the reducer will ignore: the stored activation must
        // still be the epoch this plan moves from.
        let (Some(activation), true) = (activation, activation == predecessor) else {
            return Ok(Next::Done(StepPlan::Pending));
        };
        let claim = ProofClaim {
            realm_id: self.realm_id,
            transition_id: transition.plan.transition_id,
            strategy_id: transition.plan.strategy_id,
            bucket: shard,
            old_activation_epoch: activation,
            target_map_epoch: transition.plan.target_map_epoch,
            barrier_digest: transition.barrier_digest(shard),
            checkpoint_root: root,
            holder: self.local,
        };
        self.stage = CompletionStage::Sign;
        Ok(Next::Call(shard_call(ShardNetEffect::SignProof(claim))))
    }
}

/// Commits one pass's gathered steps in a single transaction; answers whether they failed.
#[derive(Debug, PartialEq)]
struct SubmitStepsOperation {
    actor: Actor,
    steps: Vec<RealmPlacementMutation>,
    attempts: usize,
    waiting: bool,
}

impl Operation for SubmitStepsOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        Ok(self.submit())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.waiting {
            return Ok(self.submit());
        }
        match result.child::<RealmConfigDocument, MutatePlacementError>()? {
            Ok(_) => Ok(Next::Done(false)),
            Err(MutatePlacementError::StorageError(StorageError::TransactionConflict))
                if self.attempts < CONFLICT_ATTEMPTS =>
            {
                let wait = conflict_backoff(self.attempts, self.actor.node_id.as_bytes());
                self.attempts += 1;
                self.waiting = true;
                Ok(Next::Call(IoCall::Delay(wait)))
            }
            Err(error) => {
                warn!(error = %error, "Placement transition steps did not apply");
                Ok(Next::Done(true))
            }
        }
    }
}

impl SubmitStepsOperation {
    fn new(actor: Actor, steps: Vec<RealmPlacementMutation>) -> Self {
        Self {
            actor,
            steps,
            attempts: 0,
            waiting: false,
        }
    }

    fn submit(&mut self) -> Next<bool> {
        self.waiting = false;
        let batch = MutatePlacementOperation::batch(self.actor.clone(), self.steps.clone());
        Next::Call(IoCall::child(batch))
    }
}

/// Starts the successor expansion for a strategy whose activations trail the
/// newest map once its active transition is terminal. Only a management node
/// issues the plan; everyone else reports nothing and their timer keeps watching.
#[derive(Debug, PartialEq)]
struct ExpansionsOperation {
    realm_id: RealmId,
    local: NodeId,
    config: Arc<RealmConfigDocument>,
    now_ms: u64,
    pending: bool,
    /// Reversed, so the next start pops off the end.
    starts: Vec<RealmPlacementMutation>,
    ids: IdMint,
}

impl Operation for ExpansionsOperation {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        self.plan_starts();
        Ok(self.next_start())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        self.pending |= submit_failed(result)?;
        Ok(self.next_start())
    }
}

impl ExpansionsOperation {
    fn new(realm_id: RealmId, local: NodeId, config: Arc<RealmConfigDocument>) -> Self {
        Self {
            realm_id,
            local,
            config,
            now_ms: 0,
            pending: false,
            starts: Vec::new(),
            ids: IdMint::default(),
        }
    }

    fn plan_starts(&mut self) {
        let (config, local) = (self.config.clone(), self.local);
        let Some(epoch) = config.newest_map_epoch() else {
            return;
        };
        let Some(map) = config.candidate_map(epoch) else {
            return;
        };
        // Management nodes race and the predecessor gate coalesces the winner; a
        // non-management issuer would only ever be rejected by its peers.
        if !is_management(&config, local) {
            return;
        }
        let transitions = &config.placement_transitions;
        for strategy in &config.strategies {
            let strategy_id = strategy.strategy_id;
            let mut own = transitions
                .iter()
                .filter(|t| t.plan.strategy_id == strategy_id);
            // Onboarding owns the first expansion; requiring its record prevents duplicate
            // issuance. A finished one leaves only the higher epoch after its grace.
            let first = (config.placement_activations.iter())
                .filter(|activation| activation.strategy_id == strategy_id)
                .all(|activation| activation.activation_epoch <= 1);
            if own.clone().next().is_none() && first || own.any(|t| !t.is_terminal()) {
                continue;
            }
            let Ok(buckets) = expansion_buckets(&config, strategy_id, epoch) else {
                continue;
            };
            if buckets.is_empty() {
                continue;
            }
            self.pending = true;
            let placement = PlacementRef {
                strategy_id,
                shard: 0,
            };
            // A map that cannot resolve this strategy's holders cannot plan it; a
            // newer publication resolves that, so just stay pending.
            if holders_in_map(&config, strategy, &placement, map).is_none() {
                continue;
            }
            let request = TransitionRequest {
                transition_id: self.ids.mint(self.now_ms),
                strategy_id,
                buckets,
                target_map_epoch: epoch,
                // Expansion moves nothing off a holder; every bucket may run.
                limits: TransitionLimits {
                    max_incomplete_buckets: u32::MAX,
                    ..Default::default()
                },
                created_by: local,
                created_at_ms: self.now_ms,
            };
            match plan_transition(&config, request) {
                Ok(plan) => self
                    .starts
                    .push(RealmPlacementMutation::StartTransition(plan)),
                Err(error) => debug!(error = %error, "Successor expansion could not plan yet"),
            }
        }
        self.starts.reverse();
    }

    fn next_start(&mut self) -> Next<bool> {
        match self.starts.pop() {
            Some(start) => Next::Call(submit_call(self.realm_id, self.local, start)),
            None => Next::Done(self.pending),
        }
    }
}

/// Activates the newest map for a strategy that has none, publishing the
/// successor map first when that map predates the strategy. Only a management
/// node issues either; concurrent duplicates coalesce as immutable values.
#[derive(Debug, PartialEq)]
struct ActivationsOperation {
    realm_id: RealmId,
    local: NodeId,
    config: Arc<RealmConfigDocument>,
    stage: ActivationStage,
    pending: bool,
    unfrozen: bool,
    /// Reversed, so the next activation pops off the end.
    activations: Vec<RealmPlacementMutation>,
}

#[derive(Debug, PartialEq)]
enum ActivationStage {
    Activate,
    Publish,
    Reread,
    Settle,
}

impl Operation for ActivationsOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let (activations, pending, unfrozen) = plan_activations(&self.config, self.local);
        self.activations = activations;
        self.pending = pending;
        self.unfrozen = unfrozen;
        self.next_activation()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        match self.stage {
            ActivationStage::Activate => {
                self.pending |= submit_failed(result)?;
                self.next_activation()
            }
            ActivationStage::Publish => {
                if submit_failed(result)? {
                    return Ok(Next::Done(true));
                }
                // Activations resolve in this pass: the successor map is already durable.
                self.stage = ActivationStage::Reread;
                let read = GetConfigOperation::new(self.realm_id);
                Ok(Next::Call(IoCall::child(read)))
            }
            ActivationStage::Reread => {
                match result.child::<RealmConfigDocument, GetConfigError>()? {
                    Ok(config) => {
                        self.activations = plan_activations(&config, self.local).0;
                        self.stage = ActivationStage::Settle;
                        self.next_activation()
                    }
                    Err(error) => {
                        warn!(error = %error, "realm config unavailable");
                        Ok(Next::Done(true))
                    }
                }
            }
            ActivationStage::Settle => {
                submit_failed(result)?;
                self.next_activation()
            }
        }
    }
}

impl ActivationsOperation {
    fn new(realm_id: RealmId, local: NodeId, config: Arc<RealmConfigDocument>) -> Self {
        Self {
            realm_id,
            local,
            config,
            stage: ActivationStage::Activate,
            pending: false,
            unfrozen: false,
            activations: Vec::new(),
        }
    }

    fn next_activation(&mut self) -> Result<Next<bool>, IoError> {
        if let Some(activation) = self.activations.pop() {
            let submit = submit_call(self.realm_id, self.local, activation);
            return Ok(Next::Call(submit));
        }
        if self.stage == ActivationStage::Settle || !self.unfrozen {
            return Ok(Next::Done(self.pending));
        }
        self.publish()
    }

    /// Freezes a strategy the newest map predates into its successor. The epoch is
    /// derived byte-identically, so a second issuer's copy coalesces rather than
    /// conflicting; admission rejects an occupied epoch.
    fn publish(&mut self) -> Result<Next<bool>, IoError> {
        self.pending = true;
        let publisher = self.local.to_string();
        if map_publisher(&self.config) != Some(publisher.as_str()) {
            return Ok(Next::Done(true));
        }
        let epoch = self.config.newest_map_epoch().unwrap_or_default();
        self.stage = ActivationStage::Publish;
        let map = self.config.freeze_map(epoch + 1);
        let publish = RealmPlacementMutation::PublishCandidateMap(map);
        Ok(Next::Call(submit_call(self.realm_id, self.local, publish)))
    }
}

/// One close attempt in its own write transaction.
#[derive(Debug, PartialEq)]
struct FenceAttemptOperation {
    key_space: KeySpace,
    key: Key,
    placement: PlacementRef,
    generation: u64,
    writing: bool,
}

impl Operation for FenceAttemptOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(read_row(self.key_space, self.key.clone())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let current = stored_generation(result.value()?.as_ref());
        if current.is_some_and(|current| current >= self.generation) {
            return Ok(Next::Done(()));
        }
        if current.is_none() {
            // Unparseable bytes admit nothing, so leaving them would brick the
            // bucket for good while this close reported success.
            warn!(placement = ?self.placement, "Rewriting an unparseable placement write fence");
        }
        self.writing = true;
        Ok(Next::Call(IoCall::Write(vec![(
            self.key_space,
            self.key.clone(),
            self.generation.to_be_bytes().to_vec().into(),
        )])))
    }
}

/// One bucket step this node owes: a mutation ready to batch, work still
/// blocked on a precondition, a stall report worth reducing while the retry
/// stays armed, or nothing left to do.
#[derive(Debug, PartialEq)]
enum StepPlan {
    Ready(RealmPlacementMutation),
    Stalled(RealmPlacementMutation),
    Pending,
    Done,
}

fn realm_actor(realm_id: RealmId, node_id: NodeId) -> Actor {
    Actor {
        node_id,
        user_id: UserId::nil(realm_id),
        realm_id,
    }
}

/// One placement mutation of this node's own.
fn submit_call(realm_id: RealmId, local: NodeId, mutation: RealmPlacementMutation) -> IoCall {
    let config = MutatePlacementConfig {
        actor: realm_actor(realm_id, local),
        mutation,
    };
    IoCall::child(PlacementMutationOperation::new(config, None, None))
}

/// Whether a submitted mutation needs another pass.
fn submit_failed(result: IoResult) -> Result<bool, IoError> {
    Ok(
        match result.child::<RealmConfigDocument, MutatePlacementError>()? {
            Ok(_) => false,
            Err(error) => {
                warn!(error = %error, "Placement transition step did not apply");
                true
            }
        },
    )
}

/// Whether `node_id` can take a step it still owes a transition: the barrier of an old holder, the
/// proof of a target once every old holder has reported, the drain of a departed holder, or the
/// abort of a stale plan by a management node.
pub fn owes_transition(config: &RealmConfigDocument, node_id: NodeId, now_ms: u64) -> bool {
    config.placement_transitions.iter().any(|transition| {
        if transition_stale(config, transition) {
            return is_management(config, node_id);
        }
        let mut open = transition.plan.admitted_buckets(&transition.completed);
        let step = open.any(|plan| {
            let mut proofs = transition.proofs_for(plan.bucket);
            let reported =
                |holders: &[NodeId]| transition.barrier_established(plan.bucket, holders);
            let proved = proofs
                .any(|proof| proof.holder == node_id && transition.proof_valid(plan.bucket, proof));
            plan.old_holders.contains(&node_id) && !reported(&[node_id])
                || plan.target_holders.contains(&node_id) && reported(&plan.old_holders) && !proved
        });
        let drain = transition.completed.iter().any(|done| {
            now_ms >= (done.completed_at_ms).saturating_add(transition.plan.limits.grace_ms)
                && transition.departing_holders(done.bucket).contains(&node_id)
                && !transition.drain_reported(done.bucket, node_id)
        });
        step && !transition.is_terminal() || drain
    })
}

/// An active plan none of whose incomplete buckets can ever apply: every one
/// was derived from an activation epoch the bucket has since left.
fn transition_stale(config: &RealmConfigDocument, transition: &PlacementTransition) -> bool {
    if !matches!(transition.status, TransitionStatus::Active) {
        return false;
    }
    let mut incomplete = 0usize;
    let mut stale = 0usize;
    for bucket in &transition.plan.buckets {
        if transition.completion(bucket.bucket).is_some() {
            continue;
        }
        incomplete += 1;
        if config
            .activation(&transition.plan.strategy_id, bucket.bucket)
            .is_some_and(|activation| activation.activation_epoch != bucket.predecessor_epoch)
        {
            stale += 1;
        }
    }
    incomplete > 0 && stale == incomplete
}

/// The activations `config` can issue, whether work stays open, and whether some
/// strategy is missing from the newest map, which only a successor map can freeze.
fn plan_activations(
    config: &RealmConfigDocument,
    local: NodeId,
) -> (Vec<RealmPlacementMutation>, bool, bool) {
    let mut planned = (Vec::new(), false, false);
    let Some((epoch, map)) =
        (config.newest_map_epoch()).and_then(|epoch| Some((epoch, config.candidate_map(epoch)?)))
    else {
        return planned;
    };
    // The activation record is an immutable value, so concurrent management
    // issuers coalesce; a non-management issuer never lands at all.
    if !is_management(config, local) {
        return planned;
    }
    for strategy in &config.strategies {
        let strategy_id = strategy.strategy_id;
        if config.activation(&strategy_id, 0).is_some() {
            continue;
        }
        let placement = PlacementRef {
            strategy_id,
            shard: 0,
        };
        // A map without this strategy's selector cannot activate it; the
        // successor map is what freezes it.
        if holders_in_map(config, strategy, &placement, map).is_none() {
            planned.1 = true;
            planned.2 |= map.selector(&strategy_id).is_none();
            continue;
        }
        planned
            .0
            .push(RealmPlacementMutation::InitializeActivations {
                strategy_id,
                candidate_map_epoch: epoch,
            });
    }
    planned.0.reverse();
    planned
}

/// The realm's candidate-map issuer: the lowest-id Management node. Publishing
/// from every Management node risks divergent values at one epoch, which stays
/// permanently unusable. A removed issuer hands the role to the next node.
fn map_publisher(config: &RealmConfigDocument) -> Option<&str> {
    config
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.kind,
                aruna_core::structs::identity::realm::RealmNodeKind::Management
            )
        })
        .map(|node| node.node_id.as_str())
        .min()
}

#[cfg(test)]
#[path = "transition_step_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "transition_tests.rs"]
mod call_tests;
