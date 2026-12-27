//! Scans due materialization jobs, reports whether any remain and prunes stale job rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    MATERIALIZATION_BATCH_BYTES, MATERIALIZATION_PAGE_SIZE, MaterializationTurn,
    MetadataMaterializationError, decode_status, job_superseded, logged_event, merges,
    sidecar_read, status_read,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{
    DOCUMENT_JOB_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
};
use aruna_core::metadata::{MetadataEventRecord, MetadataMaterializationRecord};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::HeldChange;
use aruna_core::storage_entries::{
    document_job_key, logged_event_reads, logged_event_value, materialization_job_key,
};
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use std::collections::{BTreeSet, HashMap, VecDeque};
use tracing::warn;
use ulid::Ulid;

/// Due jobs, whether more are due beyond the limit, and when the next one falls due.
pub(super) type DueJobs = (ScannedJobs, bool, Option<u64>);

/// One index row seen by the scan: its key, the due time encoded in it and the
/// sidecar it points at.
pub(super) type DueCandidate = (Vec<u8>, u64, Ulid, Ulid);

pub(super) type ScannedJobs = Vec<(Vec<u8>, MetadataMaterializationRecord)>;

/// Whether a live job is queued. Dead and stale rows met on the way are deleted, so a queue
/// of only dead jobs answers `false` and is empty afterwards.
#[derive(Debug, PartialEq)]
pub struct JobsExistOperation {
    pub(super) next: Option<Key>,
    pub(super) stage: ExistStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum ExistStage {
    Page,
    Sidecar(Vec<u8>, u64),
    Live(Vec<u8>, MetadataMaterializationRecord),
    Pruned,
    Removed,
}

impl Operation for JobsExistOperation {
    type Output = bool;
    type Error = MetadataMaterializationError;

    fn first(&mut self) -> MaterializationTurn<bool> {
        self.page(None)
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<bool> {
        match std::mem::replace(&mut self.stage, ExistStage::Removed) {
            ExistStage::Page => {
                let (rows, next) = result.page()?;
                self.next = next;
                let Some((key, _value)) = rows.into_iter().next() else {
                    return Ok(Next::Done(false));
                };
                let key = key.to_vec();
                let Some((due_at_ms, document_id, event_id)) = job_key_parts(&key) else {
                    return self.remove(Vec::new(), vec![global_row(key)]);
                };
                self.stage = ExistStage::Sidecar(key, due_at_ms);
                Ok(Next::Call(IoCall::Read(vec![sidecar_read(
                    document_id,
                    event_id,
                )])))
            }
            ExistStage::Sidecar(key, due_at_ms) => {
                let value = result.value()?;
                let sidecar = job_key_target(&key).map(|(document_id, event_id)| {
                    let (space, key) = sidecar_read(document_id, event_id);
                    (space, key, value.clone())
                });
                let held = sidecar.into_iter().collect();
                let job = value
                    .map(|value| postcard::from_bytes::<MetadataMaterializationRecord>(&value));
                match job {
                    Some(Ok(job)) if job.due_at_ms == due_at_ms => {
                        let status = [status_read(job.document_id)];
                        let event = logged_event_reads(job.document_id, job.event_id);
                        self.stage = ExistStage::Live(key, job);
                        let reads = status.into_iter().chain(event).collect();
                        Ok(Next::Call(IoCall::Read(reads)))
                    }
                    Some(Err(error)) => {
                        let sidecar = job_key_target(&key).map(|(document_id, event_id)| {
                            warn!(error = %error, document_id = %document_id, event_id = %event_id, "Deleting malformed metadata materialization document job");
                            sidecar_read(document_id, event_id)
                        });
                        let deletes = sidecar.into_iter().chain([global_row(key)]).collect();
                        self.remove(held, deletes)
                    }
                    _ => self.remove(held, vec![global_row(key)]),
                }
            }
            ExistStage::Live(key, job) => {
                let mut values = result.values()?.into_iter();
                let status = values.next().flatten();
                let event = logged_event_value(job.event_id, &mut values);
                // The scan of the queue passes over such a document as well.
                let Ok(status) = decode_status(status) else {
                    return self.advance();
                };
                let live = match logged_event(job.document_id, job.event_id, event) {
                    Ok(event) => {
                        !status.is_some_and(|status| job_superseded(&status, &job, merges(&event)))
                    }
                    Err(MetadataMaterializationError::CreateEventMissing { .. }) => false,
                    Err(error) => return Err(error),
                };
                if live {
                    return Ok(Next::Done(true));
                }
                let stale = StaleJob {
                    index_key: key,
                    seen: Some(job),
                    drop_sidecar: true,
                };
                self.stage = ExistStage::Pruned;
                Ok(Next::Call(IoCall::child(PruneJobsOperation::new(vec![
                    stale,
                ]))))
            }
            ExistStage::Pruned => {
                pruned(result)?;
                self.advance()
            }
            // A job row written again meanwhile is a live job.
            ExistStage::Removed => match result.child::<bool, IoError>()?? {
                true => self.advance(),
                false => Ok(Next::Done(true)),
            },
        }
    }
}

impl JobsExistOperation {
    pub fn new() -> Self {
        Self {
            next: None,
            stage: ExistStage::Page,
        }
    }

    pub(super) fn page(&mut self, after: Option<Key>) -> MaterializationTurn<bool> {
        self.stage = ExistStage::Page;
        Ok(Next::Call(IoCall::Page {
            space: MATERIALIZATION_JOB_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: 1,
        }))
    }

    pub(super) fn advance(&mut self) -> MaterializationTurn<bool> {
        match self.next.take() {
            Some(after) => self.page(Some(after)),
            None => Ok(Next::Done(false)),
        }
    }

    /// Deletes stale rows only while the job row read for them, `held`, is unchanged.
    pub(super) fn remove(
        &mut self,
        held: Vec<(&'static str, Key, Option<Value>)>,
        deletes: Vec<(&'static str, ByteView)>,
    ) -> MaterializationTurn<bool> {
        self.stage = ExistStage::Removed;
        let change = HeldChange {
            held,
            deletes,
            ..HeldChange::default()
        };
        Ok(Next::Call(change.into_call()))
    }
}

impl Default for JobsExistOperation {
    fn default() -> Self {
        Self::new()
    }
}

// The due index is due-ordered and a row is valid only when the sidecar row matches its due
// time.
#[derive(Debug, PartialEq)]
pub(super) struct DueJobsOperation {
    pub(super) now_ms: u64,
    pub(super) limit: usize,
    /// Documents that others work on or that cannot go on now.
    pub(super) skipped: BTreeSet<Ulid>,
    pub(super) jobs: ScannedJobs,
    /// The bytes of the events the jobs materialize.
    pub(super) bytes: usize,
    pub(super) candidates: VecDeque<DueCandidate>,
    pub(super) stale: Vec<StaleJob>,
    pub(super) next_due_ms: Option<u64>,
    pub(super) next: Option<Key>,
    pub(super) stage: ScanStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum ScanStage {
    Page,
    Sidecars(Vec<DueCandidate>),
    Live(ScannedJobs),
    Prune(bool),
}

impl Operation for DueJobsOperation {
    type Output = DueJobs;
    type Error = MetadataMaterializationError;

    fn first(&mut self) -> MaterializationTurn<DueJobs> {
        self.page(None)
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<DueJobs> {
        match std::mem::replace(&mut self.stage, ScanStage::Page) {
            ScanStage::Page => {
                let (rows, next) = result.page()?;
                self.next = next;
                self.scanned(rows)
            }
            ScanStage::Sidecars(slice) => self.sidecars(slice, result.values()?),
            ScanStage::Live(due) => self.live(due, result.values()?),
            ScanStage::Prune(full) => {
                pruned(result)?;
                self.after_prune(full)
            }
        }
    }
}

impl DueJobsOperation {
    pub(super) fn new(now_ms: u64, limit: usize) -> Self {
        Self {
            now_ms,
            limit,
            skipped: BTreeSet::new(),
            jobs: Vec::new(),
            bytes: 0,
            candidates: VecDeque::new(),
            stale: Vec::new(),
            next_due_ms: None,
            next: None,
            stage: ScanStage::Page,
        }
    }

    pub(super) fn skipping(mut self, documents: BTreeSet<Ulid>) -> Self {
        self.skipped = documents;
        self
    }

    pub(super) fn page(&mut self, after: Option<Key>) -> MaterializationTurn<DueJobs> {
        self.stage = ScanStage::Page;
        Ok(Next::Call(IoCall::Page {
            space: MATERIALIZATION_JOB_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: MATERIALIZATION_PAGE_SIZE,
        }))
    }

    pub(super) fn scanned(&mut self, rows: Vec<(Key, Value)>) -> MaterializationTurn<DueJobs> {
        for (key, _value) in rows {
            let key = key.to_vec();
            let Some((due_at_ms, document_id, event_id)) = job_key_parts(&key) else {
                warn!(key = ?key, "Deleting malformed metadata materialization index row");
                self.stale.push(StaleJob {
                    index_key: key,
                    seen: None,
                    drop_sidecar: false,
                });
                continue;
            };
            if due_at_ms > self.now_ms {
                self.next_due_ms = Some(due_at_ms);
                break;
            }
            if !self.skipped.contains(&document_id) {
                (self.candidates).push_back((key, due_at_ms, document_id, event_id));
            }
        }
        self.resolve()
    }

    // Resolved in slices of the outstanding limit so a probe for a single
    // due job does not read a whole page of sidecars, events and statuses.
    pub(super) fn resolve(&mut self) -> MaterializationTurn<DueJobs> {
        if self.candidates.is_empty() {
            return self.prune(false);
        }
        let remaining = self.limit.saturating_sub(self.jobs.len()).max(1);
        let end = self.candidates.len().min(remaining);
        let slice: Vec<DueCandidate> = self.candidates.drain(..end).collect();
        let reads = (slice.iter())
            .map(|(_, _, document_id, event_id)| sidecar_read(*document_id, *event_id))
            .collect();
        self.stage = ScanStage::Sidecars(slice);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    pub(super) fn sidecars(
        &mut self,
        slice: Vec<DueCandidate>,
        sidecars: Vec<Option<Value>>,
    ) -> MaterializationTurn<DueJobs> {
        let mut due = Vec::with_capacity(slice.len());
        for ((key, due_at_ms, _, _), sidecar) in slice.into_iter().zip(sidecars) {
            let sidecar = sidecar.and_then(|value| {
                postcard::from_bytes::<MetadataMaterializationRecord>(&value).ok()
            });
            match sidecar {
                Some(job) if job.due_at_ms == due_at_ms => due.push((key, job)),
                // The sidecar is authoritative: an index row it does not match is
                // stale. A missing or malformed sidecar is dropped with it.
                sidecar => self.stale.push(StaleJob {
                    index_key: key,
                    drop_sidecar: sidecar.is_none(),
                    seen: sidecar,
                }),
            }
        }
        if due.is_empty() {
            return self.resolve();
        }
        let documents: BTreeSet<Ulid> = due.iter().map(|(_, job)| job.document_id).collect();
        let statuses = documents
            .iter()
            .map(|document_id| status_read(*document_id));
        let events =
            (due.iter()).flat_map(|(_, job)| logged_event_reads(job.document_id, job.event_id));
        let reads = statuses.chain(events).collect();
        self.stage = ScanStage::Live(due);
        Ok(Next::Call(IoCall::Read(reads)))
    }

    // Live means the create event still exists and no status has advanced past the
    // job. Dead jobs are pruned with both of their rows.
    pub(super) fn live(
        &mut self,
        due: ScannedJobs,
        values: Vec<Option<Value>>,
    ) -> MaterializationTurn<DueJobs> {
        let documents: BTreeSet<Ulid> = due.iter().map(|(_, job)| job.document_id).collect();
        let mut values = values.into_iter();
        let mut statuses = HashMap::new();
        for (document_id, value) in documents.into_iter().zip(values.by_ref()) {
            match decode_status(value) {
                Ok(status) => statuses.extend(status.map(|status| (document_id, status))),
                Err(error) => {
                    warn!(%document_id, %error, "Passing over a document with an unreadable status");
                    self.skipped.insert(document_id);
                }
            }
        }
        let mut live = Vec::with_capacity(due.len());
        for (key, job) in due {
            let event = logged_event_value(job.event_id, &mut values);
            if self.skipped.contains(&job.document_id) {
                continue;
            }
            let merge = (event.as_ref())
                .and_then(|event| postcard::from_bytes::<MetadataEventRecord>(event).ok())
                .is_some_and(|event| merges(&event));
            let advanced = (statuses.get(&job.document_id))
                .is_some_and(|status| job_superseded(status, &job, merge));
            if event.is_none() || advanced {
                self.stale.push(StaleJob {
                    index_key: key,
                    seen: Some(job),
                    drop_sidecar: true,
                });
            } else {
                live.push((job, event.map_or(0, |event| event.len())));
            }
        }
        for (job, bytes) in live {
            self.jobs
                .push((materialization_job_key(&job).to_vec(), job));
            self.bytes = self.bytes.saturating_add(bytes);
            if self.jobs.len() >= self.limit || self.bytes >= MATERIALIZATION_BATCH_BYTES {
                return self.prune(true);
            }
        }
        self.resolve()
    }

    pub(super) fn prune(&mut self, full: bool) -> MaterializationTurn<DueJobs> {
        let stale = std::mem::take(&mut self.stale);
        if stale.is_empty() {
            return self.after_prune(full);
        }
        self.stage = ScanStage::Prune(full);
        Ok(Next::Call(IoCall::child(PruneJobsOperation::new(stale))))
    }

    pub(super) fn after_prune(&mut self, full: bool) -> MaterializationTurn<DueJobs> {
        if full {
            return Ok(Next::Done((std::mem::take(&mut self.jobs), true, None)));
        }
        if let Some(due_at_ms) = self.next_due_ms {
            let jobs = std::mem::take(&mut self.jobs);
            return Ok(Next::Done((jobs, false, Some(due_at_ms))));
        }
        match self.next.take() {
            Some(after) => self.page(Some(after)),
            None => Ok(Next::Done((std::mem::take(&mut self.jobs), false, None))),
        }
    }
}

/// An index row a scan found stale or dead, the sidecar it read for it and whether that
/// sidecar, with its capture mark, goes too.
#[derive(Debug, PartialEq)]
pub(super) struct StaleJob {
    pub(super) index_key: Vec<u8>,
    pub(super) seen: Option<MetadataMaterializationRecord>,
    pub(super) drop_sidecar: bool,
}

/// Deletes stale job rows after reading their sidecars again in one transaction. A sidecar a
/// newer retry rewrote keeps its rows and capture mark; a conflict leaves all to the next scan.
#[derive(Debug, PartialEq)]
pub(super) struct PruneJobsOperation {
    pub(super) stale: Vec<StaleJob>,
    pub(super) stage: PruneStage,
}

#[derive(Debug, PartialEq)]
pub(super) enum PruneStage {
    Read,
    Delete,
}

impl Operation for PruneJobsOperation {
    type Output = ();
    type Error = MetadataMaterializationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> MaterializationTurn<()> {
        let reads: Vec<_> = (self.stale.iter())
            .filter_map(|row| job_key_parts(&row.index_key))
            .map(|(_, document_id, event_id)| sidecar_read(document_id, event_id))
            .collect();
        if reads.is_empty() {
            return self.delete(Vec::new());
        }
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<()> {
        match self.stage {
            PruneStage::Read => self.delete(result.values()?),
            PruneStage::Delete => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl PruneJobsOperation {
    pub(super) fn new(stale: Vec<StaleJob>) -> Self {
        Self {
            stale,
            stage: PruneStage::Read,
        }
    }

    pub(super) fn delete(&mut self, sidecars: Vec<Option<Value>>) -> MaterializationTurn<()> {
        let mut sidecars = sidecars.into_iter();
        let mut deletes = Vec::new();
        for row in std::mem::take(&mut self.stale) {
            let target = job_key_parts(&row.index_key);
            let index = global_row(row.index_key);
            let Some((due_at_ms, document_id, event_id)) = target else {
                deletes.push(index);
                continue;
            };
            let current = (sidecars.next().flatten()).and_then(|value| {
                postcard::from_bytes::<MetadataMaterializationRecord>(&value).ok()
            });
            let changed = current != row.seen;
            // A retry that rewrote the sidecar onto this very index row keeps it.
            if !(changed && current.is_some_and(|job| job.due_at_ms == due_at_ms)) {
                deletes.push(index);
            }
            if row.drop_sidecar && !changed {
                let key = document_job_key(document_id, event_id);
                deletes.push((DOCUMENT_JOB_KEYSPACE, key.clone()));
                deletes.push((MATERIALIZATION_CAPTURE_KEYSPACE, key));
            }
        }
        if deletes.is_empty() {
            return Ok(Next::Done(()));
        }
        self.stage = PruneStage::Delete;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }
}

pub(super) fn global_row(key: Vec<u8>) -> (&'static str, ByteView) {
    (MATERIALIZATION_JOB_KEYSPACE, ByteView::from(key))
}

/// A prune's answer; one that lost its transaction leaves the rows to the next scan.
pub(super) fn pruned(result: IoResult) -> Result<(), MetadataMaterializationError> {
    match result.child::<(), MetadataMaterializationError>()? {
        Ok(()) | Err(MetadataMaterializationError::Storage(StorageError::TransactionConflict)) => {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

pub(super) fn job_key_target(key: &[u8]) -> Option<(Ulid, Ulid)> {
    job_key_parts(key).map(|(_, document_id, event_id)| (document_id, event_id))
}

pub(super) fn job_key_parts(key: &[u8]) -> Option<(u64, Ulid, Ulid)> {
    if key.len() != 40 {
        return None;
    }
    let mut due_at_ms = [0u8; 8];
    due_at_ms.copy_from_slice(&key[..8]);
    let mut document_id = [0u8; 16];
    document_id.copy_from_slice(&key[8..24]);
    let mut event_id = [0u8; 16];
    event_id.copy_from_slice(&key[24..40]);
    Some((
        u64::from_be_bytes(due_at_ms),
        Ulid::from_bytes(document_id),
        Ulid::from_bytes(event_id),
    ))
}
