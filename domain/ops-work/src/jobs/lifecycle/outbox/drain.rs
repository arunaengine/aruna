//! Runs one bounded pass over the job family outbox and offers each queued record to its holders.
//! The pass reports whether entries remain, so the timer re-arms instead of spinning.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::JobRecordFrame;
use aruna_core::entropy::shuffle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{FAMILY_OUTBOX_KEYSPACE, FAMILY_RECORD_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::{holds_placement, retained_departing_holder, try_resolve_holders};
use aruna_core::rows::{HeldChange, SettleRowsOperation, SettledRow};
use aruna_core::structs::execution::job::family::{
    ExpiryReason, JobFamilyRecord, JobRecordEnvelope, JobRecordKey, JobRecordKind, LogicalJobSpec,
};
use aruna_core::structs::execution::job::record_keys::{budget_key, id_key, record_key};
use aruna_core::structs::execution::job::record_rows::{OutboxEntry, from_bytes, to_bytes};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{Key, Value};
use tracing::warn;

use super::{
    OUTBOX_DRAIN_BATCH, PublishOutcome, PublishRecordConfig, PublishRecordOperation, never_offered,
};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::cancel::PublishCancelOperation;
use crate::jobs::lifecycle::fetch::PullFamilyOperation;
use crate::jobs::lifecycle::handover::QueueFamiliesOperation;
use crate::jobs::records::family::{FamilyReadError, LoadFamilyOperation};
use crate::jobs::route::JobRouteError;

const OUTBOX_CURSOR_KEY: &[u8] = b"job_family_outbox_cursor";
/// Entries one read of the search for never offered records takes.
const FRESH_SCAN_PAGE: usize = 512;
/// Reads one pass spends on that search, so a long backlog is not read whole every time; the
/// rotation still offers the records it did not reach.
const FRESH_SCAN_READS: usize = 8;

/// One drain pass: records never offered go first, then the next page of the others. A holder
/// that gives no answer is left out for the rest of the pass, so it costs one timeout.
/// A missing realm config or a failed storage call ends the pass, and the timer retries.
#[derive(Debug, PartialEq)]
pub struct DrainOutboxOperation {
    realm_id: RealmId,
    local: NodeId,
    now_ms: u64,
    entropy: u128,
    realm: Option<Box<RealmConfigDocument>>,
    /// The realm config row as it was read.
    config_row: Option<Value>,
    /// Entries never offered before this pass, with the rows as read.
    fresh: BTreeMap<Key, Value>,
    /// Reads the search for them has spent.
    searched: usize,
    /// Holders that gave no answer in this pass.
    away: BTreeSet<NodeId>,
    entries: VecDeque<Key>,
    next_cursor: Option<Key>,
    /// Records this node still has to hand over could not be queued, so the pass runs again.
    unqueued: bool,
    phase: Phase,
}

/// The call the pass waits on.
#[derive(Debug, PartialEq)]
enum Phase {
    Config,
    /// The records of the buckets a cutover took from this node are queued for the new holders.
    /// No other pass runs meanwhile, so none clears an entry queued here.
    Handover,
    Fresh,
    Cursor,
    Scan,
    Record(Key),
    Clear,
    /// An entry that could not be offered is marked, so it no longer goes first.
    Marked,
    Publish(Box<PublishRecordOperation>),
    /// The launch a queued receipt binds, then its scheduler's budget, are read to go with it.
    Launch(Box<PublishRecordConfig>),
    Budget(Box<PublishRecordConfig>),
    /// The family's specs are read, to offer the record again with the one it binds.
    Spec(Box<PublishRecordConfig>),
    /// The specs of a family whose claim was refused as stale, to cancel an own spec.
    StaleSpec(Box<JobRecordEnvelope>),
    /// The expiry cancel of a family this node started with a stale spec.
    Expiring,
    /// The spec a holder's cancel names is pulled; the next pass checks the queued cancel again.
    Pull,
    WriteCursor,
    Rescan,
}

type Step = Result<Next<bool>, LifecycleError>;

impl Operation for DrainOutboxOperation {
    type Output = bool;
    type Error = LifecycleError;

    /// Only the drain moves the cursor; an entry changes only while it is the one read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.entropy = entropy;
    }

    fn first(&mut self) -> Step {
        let config = DocumentTarget::RealmConfig {
            realm_id: self.realm_id,
        };
        let (space, key) = (config.storage_keyspace(), config.storage_key());
        Ok(Next::Call(aruna_core::rows::read_row(space, key)))
    }

    fn next(&mut self, result: IoResult) -> Step {
        match std::mem::replace(&mut self.phase, Phase::WriteCursor) {
            Phase::Config => {
                self.config_row = single(result)?;
                let realm = (self.config_row.as_deref()).map(RealmConfigDocument::from_bytes);
                match realm {
                    Some(Ok(realm)) => {
                        let queue = QueueFamiliesOperation::new(&realm, self.local, self.now_ms);
                        self.realm = Some(Box::new(realm));
                        if let Some(queue) = queue {
                            self.phase = Phase::Handover;
                            return Ok(Next::Call(IoCall::child(queue)));
                        }
                        self.phase = Phase::Fresh;
                        scan(None, FRESH_SCAN_PAGE)
                    }
                    Some(Err(error)) => {
                        warn!(error = %error, "Job family outbox realm config read failed");
                        Ok(Next::Done(true))
                    }
                    None => {
                        warn!("Job family outbox realm config is missing");
                        Ok(Next::Done(true))
                    }
                }
            }
            Phase::Handover => {
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(error = %error, "Job families of a moved bucket were not queued");
                    self.unqueued = true;
                }
                self.phase = Phase::Fresh;
                scan(None, FRESH_SCAN_PAGE)
            }
            Phase::Fresh => {
                let IoResult::Page { rows, next } = result else {
                    return Err(unfit("outbox page"));
                };
                self.pick_fresh(rows, next)
            }
            Phase::Cursor => {
                let cursor = single(result)?;
                self.phase = Phase::Scan;
                scan(cursor, OUTBOX_DRAIN_BATCH)
            }
            Phase::Scan => {
                let IoResult::Page { rows, next } = result else {
                    return Err(unfit("outbox page"));
                };
                let mut others: Vec<Key> = (rows.into_iter())
                    .map(|(key, _)| key)
                    .filter(|key| !self.fresh.contains_key(key))
                    .collect();
                // The first one may cost the others a holder, so each pass draws a new order.
                shuffle(&mut others, self.entropy);
                self.entries = self.fresh.keys().cloned().chain(others).collect();
                self.next_cursor = next;
                self.next_entry()
            }
            Phase::Record(key) => match stored_frame(single(result)?.as_deref()) {
                Some(frame) => self.offer(key, frame),
                None => self.keep_entry(key),
            },
            // With a config that changed meanwhile the entry stays for the next pass.
            Phase::Clear => {
                result.child::<bool, IoError>()??;
                self.next_entry()
            }
            Phase::Marked => {
                result.child::<(), IoError>()??;
                self.next_entry()
            }
            Phase::Publish(mut publish) => {
                let step = publish.next(result);
                self.away.extend(publish.unreached.drain(..));
                match step {
                    Ok(Next::Done(PublishOutcome::SpecNeeded)) => {
                        return self.load_spec(publish.config);
                    }
                    Ok(Next::Done(PublishOutcome::Queued)) => {
                        if let Some(pull) = self.spec_pull(&publish) {
                            self.phase = Phase::Pull;
                            return Ok(Next::Call(IoCall::child(pull)));
                        }
                    }
                    Ok(Next::Done(PublishOutcome::Stale)) => {
                        let envelope = publish.config.record.into_inner();
                        return self.expire_stale(envelope);
                    }
                    _ => {}
                }
                self.phase = Phase::Publish(publish);
                self.after_publish(step)
            }
            Phase::Launch(mut config) => {
                let Some(launch) = stored_frame(single(result)?.as_deref()) else {
                    return self.publish(*config);
                };
                let JobFamilyRecord::Launch(intent) = &launch.envelope().record else {
                    return self.publish(*config);
                };
                let budget = budget_key(&config.key.family, intent.scheduler_node_id);
                config.attached.push(launch);
                self.read_bundled(Phase::Budget(config), budget)
            }
            Phase::Budget(mut config) => {
                config
                    .attached
                    .extend(stored_frame(single(result)?.as_deref()));
                self.publish(*config)
            }
            Phase::Spec(mut config) => {
                let specs = result.child::<Vec<JobRecordEnvelope>, FamilyReadError>();
                let specs = match specs {
                    Ok(Ok(specs)) => specs,
                    Ok(Err(error)) => {
                        warn!(error = %error, "The spec of a queued record is unreadable");
                        return self.next_entry();
                    }
                    Err(_) => return Err(unfit("the specs of a family")),
                };
                match bound_spec(config.record.envelope(), specs) {
                    Some(spec) => {
                        config.attached.push(spec);
                        self.publish(*config)
                    }
                    None => self.next_entry(),
                }
            }
            Phase::StaleSpec(claim) => {
                let specs = result.child::<Vec<JobRecordEnvelope>, FamilyReadError>();
                let Ok(Ok(specs)) = specs else {
                    warn!("The spec of a stale claim is unreadable");
                    return self.next_entry();
                };
                let spec = bound_spec(&claim, specs).map(JobRecordFrame::into_inner);
                match spec.map(|envelope| envelope.record) {
                    Some(JobFamilyRecord::Spec(spec)) => self.expire(*spec),
                    _ => self.next_entry(),
                }
            }
            Phase::Expiring => {
                if let Err(error) = result.child::<(), JobRouteError>()? {
                    warn!(error = %error, "Expiry cancel of a stale spec was not published");
                }
                self.next_entry()
            }
            Phase::Pull => {
                let _ = result.child::<(), IoError>()?;
                self.next_entry()
            }
            Phase::WriteCursor => match result {
                IoResult::Done => {
                    self.phase = Phase::Rescan;
                    scan(None, 1)
                }
                _ => Err(unfit("cursor write")),
            },
            Phase::Rescan => match result {
                IoResult::Page { rows, .. } => Ok(Next::Done(!rows.is_empty() || self.unqueued)),
                _ => Err(unfit("outbox rescan")),
            },
        }
    }
}

impl DrainOutboxOperation {
    /// One pass of `local`, a node of realm `realm_id`.
    pub fn new(realm_id: RealmId, local: NodeId) -> Self {
        Self {
            realm_id,
            local,
            now_ms: 0,
            entropy: 0,
            realm: None,
            config_row: None,
            fresh: BTreeMap::new(),
            searched: 0,
            away: BTreeSet::new(),
            entries: VecDeque::new(),
            next_cursor: None,
            unqueued: false,
            phase: Phase::Config,
        }
    }

    fn cursor_key() -> Key {
        Key::from(OUTBOX_CURSOR_KEY.to_vec())
    }

    /// Takes the records never offered from one page of the outbox, until a batch is full.
    fn pick_fresh(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) -> Step {
        let fresh = |(key, value): &(Key, Value)| {
            JobRecordKey::from_bytes(key).is_ok()
                && from_bytes(value).is_ok_and(|entry| never_offered(&entry))
        };
        let room = OUTBOX_DRAIN_BATCH - self.fresh.len();
        self.fresh.extend(rows.into_iter().filter(fresh).take(room));
        self.searched += 1;
        let searching = self.searched < FRESH_SCAN_READS;
        if next.is_some() && searching && self.fresh.len() < OUTBOX_DRAIN_BATCH {
            self.phase = Phase::Fresh;
            return scan(next, FRESH_SCAN_PAGE);
        }
        self.phase = Phase::Cursor;
        let cursor = (NODE_STATE_KEYSPACE, Self::cursor_key());
        Ok(Next::Call(IoCall::Read(vec![cursor])))
    }

    /// Leaves an entry queued that cannot be offered now. One never offered is marked, so a batch
    /// of such entries does not go first in every pass.
    fn keep_entry(&mut self, key: Key) -> Step {
        let Some(seen) = self.fresh.remove(&key) else {
            return self.next_entry();
        };
        let mut entry = from_bytes::<OutboxEntry>(&seen)?;
        entry.next_holder = 1;
        let write = (
            FAMILY_OUTBOX_KEYSPACE,
            key.clone(),
            to_bytes(&entry)?.into(),
        );
        let settle = SettleRowsOperation::new(vec![SettledRow {
            space: FAMILY_OUTBOX_KEYSPACE,
            key,
            seen,
            write: Some(write),
        }]);
        self.phase = Phase::Marked;
        Ok(Next::Call(settle.into_call()))
    }

    /// Reads the record of the next entry with a valid key, or writes the cursor at the end.
    fn next_entry(&mut self) -> Step {
        while let Some(key) = self.entries.pop_front() {
            if JobRecordKey::from_bytes(&key).is_err() {
                continue;
            }
            self.phase = Phase::Record(key.clone());
            return Ok(Next::Call(IoCall::Read(vec![(
                FAMILY_RECORD_KEYSPACE,
                key,
            )])));
        }
        self.phase = Phase::WriteCursor;
        let row = (NODE_STATE_KEYSPACE, Self::cursor_key());
        Ok(Next::Call(match self.next_cursor.take() {
            Some(value) => IoCall::Write(vec![(row.0, row.1, value)]),
            None => IoCall::Delete(vec![row]),
        }))
    }

    /// Offers one stored record to the holders other than this node, or clears
    /// its entry when no other holder exists.
    fn offer(&mut self, key: Key, frame: JobRecordFrame) -> Step {
        let (Ok(record_key), Some(realm)) = (JobRecordKey::from_bytes(&key), self.realm.as_ref())
        else {
            return self.next_entry();
        };
        let placement = match realm.family_placement(record_key.family.submission_id) {
            Ok(placement) => placement,
            Err(error) => {
                warn!(error = %error, "Queued record has no derivable family placement");
                return self.keep_entry(key);
            }
        };
        // Holders that do not resolve now are unknown, so the entry waits for a readable placement.
        let resolved = match try_resolve_holders(realm, &placement) {
            Ok(resolved) => resolved,
            Err(error) => {
                warn!(error = %error, "Queued record's holders do not resolve; keeping it");
                return self.keep_entry(key);
            }
        };
        let local = self.local;
        let holders: Vec<NodeId> = resolved
            .into_iter()
            .filter(|holder| *holder != local)
            .collect();
        if holders.is_empty() {
            self.phase = Phase::Clear;
            let config = DocumentTarget::RealmConfig {
                realm_id: self.realm_id,
            };
            let (space, row) = (config.storage_keyspace(), config.storage_key());
            let change = HeldChange {
                held: vec![(space, row, self.config_row.clone())],
                deletes: vec![(FAMILY_OUTBOX_KEYSPACE, key)],
                ..HeldChange::default()
            };
            return Ok(Next::Call(change.into_call()));
        }
        let launch = launch_key(frame.envelope());
        let config = PublishRecordConfig {
            placement,
            holders,
            record: Box::new(frame),
            key: record_key,
            attached: Vec::new(),
            serving: (local, self.realm_id),
            now_ms: self.now_ms,
        };
        match launch {
            Some(key) => self.read_bundled(Phase::Launch(Box::new(config)), key),
            None => self.publish(config),
        }
    }

    /// Reads one record that goes with the queued one.
    fn read_bundled(&mut self, phase: Phase, key: JobRecordKey) -> Step {
        self.phase = phase;
        let row = (FAMILY_RECORD_KEYSPACE, record_key(&key));
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn publish(&mut self, config: PublishRecordConfig) -> Step {
        let handover = self.hands_over(&config);
        let mut publish = PublishRecordOperation::new(config)
            .without(self.away.clone())
            .handing_over(handover);
        let step = publish.first();
        self.phase = Phase::Publish(Box::new(publish));
        self.after_publish(step)
    }

    /// Whether the record goes out as a hand over: a cutover took its bucket from this node, or
    /// this holder sends a record of an older holder along.
    fn hands_over(&self, config: &PublishRecordConfig) -> bool {
        let Some(realm) = self.realm.as_deref() else {
            return false;
        };
        let older = (config.attached.iter())
            .map(|frame| frame.envelope().published_by)
            .any(|author| author != self.local && !config.holders.contains(&author));
        retained_departing_holder(realm, &config.placement, self.local)
            || (older && holds_placement(realm, &config.placement, self.local))
    }

    /// Reads the family's specs for a record a holder wants together with its spec.
    fn load_spec(&mut self, config: PublishRecordConfig) -> Step {
        let specs = LoadFamilyOperation::kind(config.key.family, JobRecordKind::Spec);
        self.phase = Phase::Spec(Box::new(config));
        Ok(Next::Call(IoCall::child(specs)))
    }

    /// The pull of a family whose cancel names a missing spec, from the holder that sent it.
    fn spec_pull(&self, publish: &PublishRecordOperation) -> Option<PullFamilyOperation> {
        let (config, sender) = (&publish.config, publish.spec_missing?);
        let family = config.key.family;
        let ids = (family.submission_id, Some(family.request_digest));
        let turn = (config.holders.iter()).position(|holder| *holder == sender)?;
        PullFamilyOperation::new(self.realm.as_ref()?, self.local, ids, self.now_ms, turn)
    }

    /// This node's own spec or claim was refused as stale, so its family never runs: the origin
    /// ends it with an expiry cancel, which also keeps its own witness from launching.
    fn expire_stale(&mut self, envelope: JobRecordEnvelope) -> Step {
        match &envelope.record {
            JobFamilyRecord::Spec(spec) => {
                let spec = spec.as_ref().clone();
                self.expire(spec)
            }
            JobFamilyRecord::Claim(_) => {
                let specs = LoadFamilyOperation::kind(envelope.family(), JobRecordKind::Spec);
                self.phase = Phase::StaleSpec(Box::new(envelope));
                Ok(Next::Call(IoCall::child(specs)))
            }
            _ => self.next_entry(),
        }
    }

    fn expire(&mut self, spec: LogicalJobSpec) -> Step {
        if spec.origin_node_id != self.local {
            return self.next_entry();
        }
        let serving = Some((self.local, self.realm_id));
        let reason = ExpiryReason::StaleSpec;
        let cancel = PublishCancelOperation::expiry(spec, reason, serving, self.now_ms);
        self.phase = Phase::Expiring;
        Ok(Next::Call(IoCall::child(cancel)))
    }

    /// Hands the publish's calls on, or moves to the next entry once it ended.
    fn after_publish(&mut self, step: Result<Next<PublishOutcome>, LifecycleError>) -> Step {
        match step {
            Ok(Next::Done(_)) => self.next_entry(),
            Ok(Next::Then { .. }) => Err(LifecycleError::UnexpectedEvent {
                state: "drain".to_string(),
                expected: "a publish outcome",
                got: "an outcome with calls after a commit",
            }),
            Ok(Next::Call(call)) => Ok(Next::Call(call)),
            Ok(Next::Wait) => Ok(Next::Wait),
            Err(error) => {
                warn!(error = %error, "Job record replication failed");
                self.next_entry()
            }
        }
    }
}

/// The page of outbox entries after `after`.
fn scan(after: Option<Key>, limit: usize) -> Step {
    Ok(Next::Call(IoCall::Page {
        space: FAMILY_OUTBOX_KEYSPACE,
        prefix: Key::from(Vec::new()),
        after,
        limit,
    }))
}

/// The key of the launch a receipt binds: a holder admits both, and the scheduler's budget, even
/// after the scheduler lost holder authority before its launch reached that holder.
fn launch_key(envelope: &JobRecordEnvelope) -> Option<JobRecordKey> {
    let JobFamilyRecord::Receipt(receipt) = &envelope.record else {
        return None;
    };
    let id = receipt.launch_id.to_bytes();
    Some(id_key(&envelope.family(), JobRecordKind::Launch, id, 0))
}

/// The stored spec `envelope` names by digest; an update or a stop names none, so it takes the
/// family's spec.
fn bound_spec(
    envelope: &JobRecordEnvelope,
    specs: Vec<JobRecordEnvelope>,
) -> Option<JobRecordFrame> {
    if matches!(envelope.record, JobFamilyRecord::Spec(_)) {
        return None;
    }
    let named = envelope.record.bound_spec_digest();
    let spec = specs.into_iter().find(|stored| match &stored.record {
        JobFamilyRecord::Spec(spec) => named.is_none_or(|digest| digest == spec.spec_digest),
        _ => false,
    })?;
    JobRecordFrame::new(spec).ok()
}

/// The stored record of one outbox entry as a frame, or `None` when it cannot be offered.
fn stored_frame(value: Option<&[u8]>) -> Option<JobRecordFrame> {
    let envelope = from_bytes::<JobRecordEnvelope>(value?).ok()?;
    JobRecordFrame::new(envelope).ok()
}

/// The single value a one-row read answered.
fn single(result: IoResult) -> Result<Option<Value>, LifecycleError> {
    match result {
        IoResult::Values(values) => Ok(values.into_iter().next().flatten()),
        _ => Err(LifecycleError::UnexpectedEvent {
            state: "drain".to_string(),
            expected: "one row",
            got: "another result",
        }),
    }
}

fn unfit(expected: &'static str) -> LifecycleError {
    LifecycleError::UnexpectedEvent {
        state: "drain".to_string(),
        expected,
        got: "another result",
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod state_machine_tests;
