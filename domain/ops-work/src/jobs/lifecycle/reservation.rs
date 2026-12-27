//! Holds exact local capacity for one accepted execution and releases it again.
//! Reservation, receipt and record commit together, so concurrent offers cannot oversubscribe.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::ResourceEnvelope;
use aruna_core::compute::quota::JobReservationRecord;
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, JobRecordFrame, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    FAMILY_OUTBOX_KEYSPACE, FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    JOB_RESERVATION_KEYSPACE, RUN_LINK_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{self, values};
use aruna_core::structs::execution::job::family::{
    EffectiveResources, JobFamilyRecord, JobRecordEnvelope, LaunchIntent, RecordVerdict,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobRecord, RunLink, run_crate_key};
use aruna_core::structs::execution::job::record_keys::{family_prefix, prune_rows, record_key};
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, ProjectionCache, from_bytes, to_bytes,
};
use aruna_core::structs::execution::job::rows::job_insert_entries;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, Value};

use tracing::{debug, warn};
use ulid::Ulid;

use super::launch_admit::already_running;
use super::{LifecycleError, stored_view};
use crate::jobs::records::verify::{Evidence, FamilyView};
use crate::jobs::records::{MAX_PROJECTION_RECORDS, RECORD_PAGE_SIZE, RecordStoreError};
use aruna_core::install_work::{Found, WorkLookup, WorkState};
use aruna_core::install_work::{TaskRow, task_place};

/// Reservations one capacity decision reads. A node cannot run more concurrent
/// executions than this without its backend ceiling stopping it first.
pub const MAX_RESERVATION_SCAN: usize = 512;

pub fn reservation_key(execution_id: Ulid) -> Key {
    Key::from(execution_id.to_bytes().as_slice())
}

/// Whether one more execution fits the static ceilings of backend `backend`, counting only its
/// own reservations. An unmeasured ceiling never filters, and a zero concurrency ceiling admits
/// nothing.
pub fn fits(
    held: &[JobReservationRecord],
    backend: &str,
    request: &EffectiveResources,
    envelope: &ResourceEnvelope,
) -> bool {
    let held: Vec<&JobReservationRecord> =
        (held.iter()).filter(|row| row.backend == backend).collect();
    let cpu: u64 = held
        .iter()
        .map(|row| u64::from(row.resources.cpu_cores))
        .sum::<u64>()
        + u64::from(request.cpu_cores);
    let ram: u64 = held
        .iter()
        .map(|row| row.resources.ram_bytes)
        .sum::<u64>()
        .saturating_add(request.ram_bytes);
    let disk: u64 = held
        .iter()
        .map(|row| row.resources.disk_bytes)
        .sum::<u64>()
        .saturating_add(request.disk_bytes);
    let concurrent = held.len() as u64 + 1;
    envelope
        .max_cpu_cores
        .is_none_or(|max| cpu <= u64::from(max))
        && envelope.max_ram_bytes.is_none_or(|max| ram <= max)
        && envelope.max_disk_bytes.is_none_or(|max| disk <= max)
        && envelope
            .max_concurrent
            .is_none_or(|max| concurrent <= u64::from(max))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReserveExecutionConfig {
    pub realm_id: RealmId,
    pub local_node_id: NodeId,
    pub envelope: ResourceEnvelope,
    /// The receipt this node signed for the exact launch it is accepting.
    pub receipt: JobRecordFrame,
    pub launch: Box<LaunchIntent>,
    pub job_id: JobId,
    pub logical_job_id: JobId,
    pub execution_id: Ulid,
    pub resources: EffectiveResources,
    /// Execution site the receipt stored, kept so the local attempt can fence
    /// itself against a subject this node no longer advertises.
    pub subject_generation: u64,
    pub subject_digest: [u8; 32],
    /// Backend config the receipt was accepted under, fenced again at the start.
    pub config_generation: u64,
    pub config_digest: [u8; 32],
    pub record: Box<JobRecord>,
    pub now_ms: u64,
    /// A plugin task's install and work on this node, read in the transaction with its task
    /// row: the work must be dispatched with this launch's family, and ending it conflicts.
    pub fence: Option<(Ulid, Ulid)>,
}

/// Reserves exact capacity and makes the signed receipt durable in the same
/// transaction, or admits nothing at all. The realm view is read outside it.
#[derive(Debug, PartialEq)]
pub struct ReserveExecutionOperation {
    config: ReserveExecutionConfig,
    view: Option<FamilyView>,
    held: Vec<JobReservationRecord>,
    cache: Option<ProjectionCache>,
    /// The fenced work row's lookup, while it is read.
    work: Option<WorkLookup>,
    records: Vec<JobRecordEnvelope>,
    /// Whether the family holds a cancel record, read in the transaction.
    cancelled: bool,
    state: ReserveState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReserveState {
    ReadConfig,
    Scan,
    ReadWork,
    ReadTask,
    ReadCache,
    ReadFamily,
    Write,
}

type Step<T> = Result<Next<T>, LifecycleError>;

impl Operation for ReserveExecutionOperation {
    type Output = Ulid;
    type Error = LifecycleError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            LifecycleError::Capacity
                | LifecycleError::AlreadyRunning
                | LifecycleError::NotHolder
                | LifecycleError::RealmConfigMissing
        )
    }

    fn first(&mut self) -> Step<Ulid> {
        let target = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(
            StorageEffect::Read {
                key_space: target.storage_keyspace(),
                key: target.storage_key(),
                txn_id: None,
            },
        )))))
    }

    fn next(&mut self, result: IoResult) -> Step<Ulid> {
        match (self.state, result) {
            (ReserveState::ReadConfig, IoResult::Event(event)) => match *event {
                Event::Storage(StorageEvent::ReadResult { value, .. }) => {
                    self.view = stored_view(value, self.config.realm_id, self.family())?;
                    self.scan(None)
                }
                Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
                other => Err(self.unexpected("realm config read", other.label())),
            },
            (ReserveState::Scan, IoResult::Page { rows, next }) => {
                for (_, value) in rows {
                    self.held.push(from_bytes::<JobReservationRecord>(&value)?);
                }
                match next {
                    Some(after) => self.scan(Some(after)),
                    None => self.decide(),
                }
            }
            (ReserveState::ReadWork, result) => self.read_work(result),
            (ReserveState::ReadTask, result) => self.read_task(result),
            (ReserveState::ReadCache, result) => {
                let [value] = values::<1>(result)?;
                self.cache = value
                    .as_ref()
                    .and_then(|value| ProjectionCache::decode(value));
                if value.is_some() && self.cache.is_none() {
                    warn!("Job projection cache is unreadable");
                }
                self.scan_family(None)
            }
            (ReserveState::ReadFamily, result) => self.read_family(result),
            (ReserveState::Write, IoResult::Done) => {
                debug!(execution_id = %self.config.execution_id, "Execution capacity reserved");
                Ok(Next::Done(self.config.execution_id))
            }
            (state, other) => Err(LifecycleError::unexpected(
                &state,
                "a result of this step",
                other.label(),
            )),
        }
    }
}

impl ReserveExecutionOperation {
    pub fn new(config: ReserveExecutionConfig) -> Self {
        Self {
            config,
            view: None,
            held: Vec::new(),
            cache: None,
            work: None,
            records: Vec::new(),
            cancelled: false,
            state: ReserveState::ReadConfig,
        }
    }

    fn family(&self) -> aruna_core::structs::execution::job::family::JobFamilyId {
        self.config.receipt.envelope().family()
    }

    fn scan(&mut self, after: Option<Key>) -> Step<Ulid> {
        self.state = ReserveState::Scan;
        Ok(Next::Call(IoCall::Page {
            space: JOB_RESERVATION_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: MAX_RESERVATION_SCAN,
        }))
    }

    fn decide(&mut self) -> Step<Ulid> {
        // The same execution replaying its own reservation is not a second one.
        let replay = self
            .held
            .iter()
            .any(|row| row.execution_id == self.config.execution_id);
        let backend = &self.config.launch.target.backend;
        let config = &self.config;
        if !replay && !fits(&self.held, backend, &config.resources, &config.envelope) {
            return Err(LifecycleError::Capacity);
        }
        if let Some((install_id, work_id)) = self.config.fence {
            let lookup = WorkLookup::new(install_id, work_id);
            let ask = lookup.ask();
            self.work = Some(lookup);
            self.state = ReserveState::ReadWork;
            return Ok(Next::Call(ask));
        }
        self.read_cache()
    }

    /// The fenced work row: it must still be dispatched, then its task row is read.
    fn read_work(&mut self, result: IoResult) -> Step<Ulid> {
        let lookup = self.work.as_mut().ok_or(IoError::Unfinished)?;
        let row = match lookup.take(result)? {
            Found::Ask(ask) => return Ok(Next::Call(ask)),
            Found::Row(row) => row.map(|(_, row)| row),
        };
        self.work = None;
        let dispatched = row.filter(|row| row.state == WorkState::Dispatched);
        let (Some(row), Some((install_id, _))) = (dispatched, self.config.fence) else {
            return Err(LifecycleError::TaskEnded);
        };
        self.state = ReserveState::ReadTask;
        let (space, key) = task_place(install_id, row.work_id);
        Ok(Next::Call(IoCall::Read(vec![(
            space,
            Key::from(key.as_slice()),
        )])))
    }

    /// The task row names the family the receiver adopted; holders that admitted the same
    /// request under other aliases are one family.
    fn read_task(&mut self, result: IoResult) -> Step<Ulid> {
        let [value] = values::<1>(result)?;
        let task = value.and_then(|value| rows::decode::<TaskRow>(&value).ok());
        match task.and_then(|task| task.family) == Some(self.family()) {
            true => self.read_cache(),
            false => Err(LifecycleError::TaskEnded),
        }
    }

    fn read_cache(&mut self) -> Step<Ulid> {
        self.state = ReserveState::ReadCache;
        Ok(Next::Call(IoCall::Read(vec![(
            FAMILY_PROJECTION_KEYSPACE,
            family_prefix(&self.family()),
        )])))
    }

    fn scan_family(&mut self, after: Option<Key>) -> Step<Ulid> {
        self.state = ReserveState::ReadFamily;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_RECORD_KEYSPACE,
            prefix: family_prefix(&self.family()),
            after,
            limit: RECORD_PAGE_SIZE,
        }))
    }

    /// Reads the family inside the transaction so concurrent offers cannot double-run or miss a
    /// cancel recorded before this launch's row exists.
    fn read_family(&mut self, result: IoResult) -> Step<Ulid> {
        let (rows, next) = result.page()?;
        for (_, value) in rows {
            self.records.push(from_bytes::<JobRecordEnvelope>(&value)?);
        }
        match next {
            Some(_) if self.records.len() >= MAX_PROJECTION_RECORDS => {
                Err(RecordStoreError::EvidenceIncomplete.into())
            }
            Some(after) => self.scan_family(Some(after)),
            None => self.check_family(),
        }
    }

    fn check_family(&mut self) -> Step<Ulid> {
        let (mine, launch_id) = (self.config.execution_id, self.config.launch.launch_id);
        let local = self.config.local_node_id;
        let mut own = Vec::new();
        for envelope in &self.records {
            match &envelope.record {
                JobFamilyRecord::Cancel(_) => self.cancelled = true,
                JobFamilyRecord::Receipt(receipt) if receipt.execution_id != mine => {
                    if receipt.launch_id == launch_id {
                        return Err(StorageError::TransactionConflict.into());
                    }
                    if receipt.executor_node_id == local {
                        own.push(receipt.execution_id);
                    }
                }
                _ => {}
            }
        }
        let active = own
            .iter()
            .any(|id| self.held.iter().any(|row| row.execution_id == *id));
        if !own.is_empty() && (active || already_running(self.family(), &self.records, local)) {
            return Err(LifecycleError::AlreadyRunning);
        }
        self.state = ReserveState::Write;
        Ok(Next::Call(IoCall::Write(self.batch_writes()?)))
    }

    fn batch_writes(&self) -> Result<Vec<(&'static str, Key, Value)>, LifecycleError> {
        let Some(view) = self.view.as_ref() else {
            return Err(LifecycleError::NotHolder);
        };
        let receipt = self.config.receipt.envelope();
        let evidence = Evidence {
            launch: Some(self.config.launch.as_ref()),
            ..Evidence::default()
        };
        if receipt.verify(&view.context(evidence, None))? != RecordVerdict::Authentic {
            return Err(LifecycleError::NotHolder);
        }
        let JobFamilyRecord::Receipt(signed) = &receipt.record else {
            return Err(LifecycleError::NotHolder);
        };
        if self.config.record.job_id != self.config.job_id {
            return Err(LifecycleError::NotHolder);
        }
        let key = record_key(&receipt.key());
        let mut writes = vec![
            (
                JOB_RESERVATION_KEYSPACE,
                reservation_key(self.config.execution_id),
                Value::from(
                    to_bytes(&JobReservationRecord {
                        execution_id: self.config.execution_id,
                        job_id: self.config.job_id,
                        logical_job_id: self.config.logical_job_id,
                        resources: self.config.resources,
                        created_at_ms: self.config.now_ms,
                        subject_generation: self.config.subject_generation,
                        subject_digest: self.config.subject_digest,
                        config_clock: signed.config_clock.clone(),
                        backend: self.config.launch.target.backend.clone(),
                        config_generation: self.config.config_generation,
                        config_digest: self.config.config_digest,
                    })?
                    .as_slice(),
                ),
            ),
            (
                FAMILY_RECORD_KEYSPACE,
                key.clone(),
                Value::from(to_bytes(receipt)?.as_slice()),
            ),
            (
                FAMILY_OUTBOX_KEYSPACE,
                key,
                Value::from(
                    to_bytes(&OutboxEntry {
                        queued_at_ms: self.config.now_ms,
                        delivered: Vec::new(),
                        next_holder: 0,
                        rejections: 0,
                    })?
                    .as_slice(),
                ),
            ),
            (
                FAMILY_PROJECTION_KEYSPACE,
                family_prefix(&self.family()),
                Value::from(
                    to_bytes(&ProjectionCache::invalidated(self.cache.as_ref()))?.as_slice(),
                ),
            ),
        ];
        writes.extend(prune_rows(&self.family(), self.config.now_ms));
        if let JobPayload::Execution(spec) = &self.config.record.payload {
            let link = RunLink {
                family: Some(self.family()),
                logical_job_id: Some(self.config.logical_job_id),
                group_id: spec.group_id,
                created_by: self.config.record.created_by,
                run_crate: None,
            };
            writes.push((
                RUN_LINK_KEYSPACE,
                run_crate_key(self.config.job_id),
                Value::from(link.to_bytes()?.as_slice()),
            ));
        }
        let mut record = self.config.record.as_ref().clone();
        record.cancel_requested |= self.cancelled;
        writes.extend(
            job_insert_entries(&record)?
                .into_iter()
                .filter(|(key_space, _, _)| {
                    *key_space != aruna_core::keyspaces::JOB_INDEX_KEYSPACE
                }),
        );
        Ok(writes)
    }

    fn unexpected(&self, expected: &'static str, got: &'static str) -> LifecycleError {
        LifecycleError::unexpected(&self.state, expected, got)
    }
}

/// Releases one execution's capacity once it is terminal. The read and the
/// delete share a transaction, so a still-running execution keeps its hold.
#[derive(Debug, PartialEq)]
pub struct ReleaseExecutionOperation {
    execution_id: Ulid,
    deleting: bool,
}

impl Operation for ReleaseExecutionOperation {
    type Output = bool;
    type Error = LifecycleError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Step<bool> {
        Ok(Next::Call(IoCall::Read(vec![self.row()])))
    }

    fn next(&mut self, result: IoResult) -> Step<bool> {
        if self.deleting {
            return match result {
                IoResult::Done => Ok(Next::Done(true)),
                other => Err(LifecycleError::unexpected(
                    &"Delete",
                    "reservation delete result",
                    other.label(),
                )),
            };
        }
        let [value] = values::<1>(result)?;
        if value.is_none() {
            return Ok(Next::Done(false));
        }
        self.deleting = true;
        Ok(Next::Call(IoCall::Delete(vec![self.row()])))
    }
}

impl ReleaseExecutionOperation {
    pub fn new(execution_id: Ulid) -> Self {
        Self {
            execution_id,
            deleting: false,
        }
    }

    fn row(&self) -> (&'static str, Key) {
        (JOB_RESERVATION_KEYSPACE, reservation_key(self.execution_id))
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn release_deletes_held() {
        let mut operation = ReleaseExecutionOperation::new(Ulid::from_parts(1, 1));
        assert_eq!(
            operation.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 1
        ));
        let held = IoResult::Values(vec![Some(Value::from(&[1u8][..]))]);
        assert!(matches!(
            operation.next(held),
            Ok(Next::Call(IoCall::Delete(deletes))) if deletes.len() == 1
        ));
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(true)));
    }

    #[test]
    fn release_skips_missing() {
        let mut operation = ReleaseExecutionOperation::new(Ulid::from_parts(2, 2));
        operation.first().expect("reservation read");
        assert_eq!(
            operation.next(IoResult::Values(vec![None])),
            Ok(Next::Done(false))
        );
    }

    #[test]
    fn release_rejects_result() {
        // A result this step cannot accept fails the release; the runner then
        // closes its transaction.
        let mut operation = ReleaseExecutionOperation::new(Ulid::from_parts(3, 3));
        operation.first().expect("reservation read");
        assert!(matches!(
            operation.next(IoResult::Done),
            Err(LifecycleError::UnexpectedEvent { .. })
        ));
    }
}
