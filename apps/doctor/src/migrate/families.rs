//! Finds job family specs and launches stored in the alpha.134 layout, or that cannot be told
//! apart from it, and every row of their families and local runs, which the migration deletes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::compute;
use super::jobs::LegacyInput;
use super::prune_index::family_of;
use super::session_refs;
use super::tombstones::{Remains, Stated};
use super::{Rewrites, decode_error, existing, rewritten};
use crate::explorer::ExplorerError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DEDUP_INDEX_KEYSPACE, FAMILY_ALIAS_KEYSPACE, FAMILY_CONFLICT_KEYSPACE, FAMILY_PENDING_KEYSPACE,
    FAMILY_RECORD_KEYSPACE, JOB_ENTRY_KEYSPACE, JOB_KEYSPACE, JOB_RESERVATION_KEYSPACE,
    RUN_CRATE_KEYSPACE,
};
use aruna_core::structs::execution::job::family::{
    EffectiveResources, JobAdmissionRecord, JobFamilyId, JobFamilyRecord, JobRecordEnvelope,
    JobRetryPolicy, SubmissionClaim, SubmissionId, WitnessBudgetRecord,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{
    JobRecord, RunCrateStatus, cleanup_job_id, job_entry_prefix, parse_dedup_value,
};
use aruna_core::structs::execution::job::record_rows::{
    ConflictRecord, PendingNeed, PendingRecord,
};
use aruna_core::structs::execution::job::rows::{dedup_index_key, prune_delete_entries};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

/// Where a stored envelope names its record variant: after the 32 bytes of the realm id.
const VARIANT_AT: usize = 32;
/// Variant indexes of `JobFamilyRecord::Spec`, `JobFamilyRecord::Launch` and the receipt.
const SPEC: u8 = 0;
const LAUNCH: u8 = 3;
const RECEIPT: u8 = 4;

/// A row of a family keyspace: an envelope first, then fields alpha.134 stored the same way.
/// `Legacy` is the row's shape before the bounded result tails of updates.
pub(super) trait Held: Serialize + DeserializeOwned {
    type Tail: Serialize + DeserializeOwned;
    type Legacy: Serialize + DeserializeOwned;
    fn envelope(&self) -> &JobRecordEnvelope;
}

impl Held for JobRecordEnvelope {
    type Tail = ();
    type Legacy = super::LegacyEnvelope;
    fn envelope(&self) -> &JobRecordEnvelope {
        self
    }
}

impl Held for PendingRecord {
    type Tail = (PendingNeed, u64, u32);
    type Legacy = super::LegacyPending;
    fn envelope(&self) -> &JobRecordEnvelope {
        &self.envelope
    }
}

impl Held for ConflictRecord {
    type Tail = ([u8; 32], u64, Option<NodeId>);
    type Legacy = super::LegacyConflict;
    fn envelope(&self) -> &JobRecordEnvelope {
        &self.envelope
    }
}

/// Spec digests that current specs and budgets bind by submission, and launch and spec digests
/// that receipts bind by launch.
#[derive(Default)]
pub(super) struct Evidence {
    specs: BTreeSet<(SubmissionId, [u8; 32])>,
    receipts: BTreeSet<(Ulid, [u8; 32], [u8; 32])>,
}

/// A spec, launch or receipt row: its envelope when it reads back unchanged in the current
/// layout or in the alpha.134 layout, and its ids when it reads as alpha.206 stored it.
pub(super) struct Candidate {
    key: Vec<u8>,
    current: Option<JobRecordEnvelope>,
    historical: Option<OldEnvelope>,
    unnamed: Option<(SubmissionId, [u8; 32], JobId)>,
}

/// What the migration deletes: the families of old specs and launches, with their local runs.
#[derive(Default)]
pub(super) struct Removal {
    families: BTreeSet<[u8; 64]>,
    jobs: BTreeSet<JobId>,
    executions: BTreeSet<Ulid>,
    /// The submitted job of each physical job a receipt names.
    submitted: BTreeMap<JobId, JobId>,
    /// What each removed family with records leaves, as a finished prune leaves it.
    remains: BTreeMap<[u8; 64], Remains>,
    /// Stored keys to delete, by keyspace.
    pub(super) rows: BTreeMap<String, BTreeSet<Vec<u8>>>,
    /// Run crate documents of deleted jobs, which stay.
    pub(super) run_crates: usize,
}

/// The spec and launch rows of family keyspace `name`; every current row adds its evidence.
pub(super) fn scan<T: Held>(
    db: &OptimisticTxDatabase,
    name: &str,
    evidence: &mut Evidence,
) -> Result<Vec<Candidate>, ExplorerError> {
    let mut candidates = Vec::new();
    let Some(keyspace) = existing(db, name)? else {
        return Ok(candidates);
    };
    for entry in db.read_tx().iter(&keyspace) {
        let (key, value) = entry.into_inner()?;
        let current = exact::<T>(&value).map(|held| held.envelope().clone());
        if let Some(envelope) = &current {
            evidence.add(envelope);
        }
        if matches!(value.get(VARIANT_AT), Some(&SPEC | &LAUNCH | &RECEIPT)) {
            let historical = old_envelope::<(OldEnvelope, T::Tail)>(&value).map(|(old, _)| old);
            candidates.push(Candidate {
                key: key.to_vec(),
                current,
                historical,
                unnamed: compute::family_ids::<T::Tail>(&value),
            });
        }
    }
    Ok(candidates)
}

/// The families of old specs and launches. Stops the migration before any write while one reads
/// in neither the current nor the alpha.134 layout, since then its family is unknown.
pub(super) fn old_families(
    keyspaces: &[(&str, Vec<Candidate>)],
    evidence: &Evidence,
) -> Result<Removal, ExplorerError> {
    let mut removal = Removal::default();
    let mut unread = Vec::new();
    for (name, rows) in keyspaces {
        let mut count = 0;
        for row in rows.iter().filter(|row| row.old(evidence)) {
            let Some((family, job_id)) = row.ids() else {
                count += 1;
                continue;
            };
            removal.families.insert(family.to_bytes());
            removal.jobs.insert(job_id);
            removal.add(name, &row.key);
        }
        if count > 0 {
            unread.push((*name, count));
        }
    }
    if unread.is_empty() {
        return Ok(removal);
    }
    let total: usize = unread.iter().map(|(_, count)| count).sum();
    let found: Vec<String> = unread
        .iter()
        .map(|(name, count)| format!("{name}: {count}"))
        .collect();
    Err(ExplorerError::Refused(format!(
        "{total} job family specs or launches read in neither the current nor the alpha.134 \
         layout ({}). Nothing was changed.",
        found.join(", ")
    )))
}

/// The tombstone and the two prune index rows of one removed family, as keyspace, key and value.
pub(super) type TombstoneRows = [(&'static str, Key, Value); 3];

impl Removal {
    pub(super) fn is_empty(&self) -> bool {
        self.families.is_empty()
    }

    /// Rows whose key names a removed family at `offset`. Records and aliases also name the
    /// family's jobs and executions; records must go first, so aliases find their tombstone.
    pub(super) fn family_rows(
        &mut self,
        db: &OptimisticTxDatabase,
        name: &str,
        offset: usize,
    ) -> Result<(), ExplorerError> {
        if self.is_empty() {
            return Ok(());
        }
        let Some(keyspace) = existing(db, name)? else {
            return Ok(());
        };
        for entry in db.read_tx().iter(&keyspace) {
            let (key, value) = entry.into_inner()?;
            let family = key.get(offset..offset + 64);
            let family = family.and_then(|bytes| <[u8; 64]>::try_from(bytes).ok());
            let Some(family) = family.filter(|family| self.families.contains(family)) else {
                continue;
            };
            // A row is deleted only once it reads in a known shape, as every other row is.
            if !removable(name, &value) {
                return Err(decode_error(name, &key, "matches no known shape"));
            }
            match name {
                FAMILY_ALIAS_KEYSPACE if self.alias_job(&key, &family) => continue,
                FAMILY_RECORD_KEYSPACE => {
                    self.record_jobs(&value);
                    self.remains.entry(family).or_default().record(&value);
                }
                _ => {}
            }
            self.add(name, &key);
        }
        Ok(())
    }

    /// Local job rows of removed jobs and of their cleanup and run crate jobs, as a prune deletes
    /// them. Run crate status rows stay with their documents. `rewrites` are the upgraded rows.
    pub(super) fn job_rows(
        &mut self,
        db: &OptimisticTxDatabase,
        keyspace: &OptimisticTxKeyspace,
        rewrites: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), ExplorerError> {
        // An alpha.206 job record is always among the rewrites.
        if self.is_empty() && rewrites.is_empty() {
            return Ok(());
        }
        let rewrites: BTreeMap<&[u8], &[u8]> = rewrites
            .iter()
            .map(|(key, value)| (key.as_slice(), value.as_slice()))
            .collect();
        let cleanups: BTreeSet<JobId> = self.jobs.iter().map(|job| cleanup_job_id(*job)).collect();
        let mut records = Vec::new();
        for entry in db.read_tx().iter(keyspace) {
            let (key, stored) = entry.into_inner()?;
            let value = rewrites.get(key.as_ref()).copied().unwrap_or(&stored);
            let record = JobRecord::from_bytes(value)
                .map_err(|error| decode_error(JOB_KEYSPACE, &key, error))?;
            let parent = match &record.payload {
                JobPayload::WriteRunCrate { for_job } => self.jobs.contains(for_job),
                _ => false,
            };
            // An execution of that release goes with its family, which cannot be re-signed;
            // any other job only gains the fields it lacks and stays.
            let execution = matches!(record.payload, JobPayload::Execution(_));
            let unnamed = execution && compute::old_job(&stored).is_some();
            if unnamed
                || parent
                || self.jobs.contains(&record.job_id)
                || cleanups.contains(&record.job_id)
            {
                records.push(record);
            }
        }
        for record in records {
            for (name, key) in prune_delete_entries(&record) {
                if name == RUN_CRATE_KEYSPACE {
                    self.run_crates += usize::from(written_crate(db, &key)?);
                } else {
                    self.add_stored(db, name, &key)?;
                }
            }
            self.add_dedup(db, &record)?;
            let entries = db.keyspace(JOB_ENTRY_KEYSPACE, KeyspaceCreateOptions::default)?;
            for entry in db
                .read_tx()
                .prefix(&entries, job_entry_prefix(record.job_id))
            {
                self.add(JOB_ENTRY_KEYSPACE, &entry.into_inner()?.0);
            }
        }
        for execution in self.executions.clone() {
            self.add_stored(db, JOB_RESERVATION_KEYSPACE, &execution.to_bytes())?;
        }
        Ok(())
    }

    /// Rows of a family keyspace in an older shape, except the ones this removal deletes.
    pub(super) fn rewrites<Current, Legacy>(
        &self,
        db: &OptimisticTxDatabase,
        keyspace: &OptimisticTxKeyspace,
        name: &str,
    ) -> Result<Rewrites, ExplorerError>
    where
        Current: Serialize + for<'a> Deserialize<'a> + From<Legacy>,
        Legacy: for<'a> Deserialize<'a>,
    {
        let removed = self.rows.get(name);
        let mut scanned = 0;
        let mut rows = Vec::new();
        for entry in db.read_tx().iter(keyspace) {
            let (key, value) = entry.into_inner()?;
            scanned += 1;
            if removed.is_some_and(|keys| keys.contains(key.as_ref())) {
                continue;
            }
            match rewritten::<Current, Legacy>(&value) {
                Ok(Some(bytes)) => rows.push((key.to_vec(), bytes)),
                Ok(None) => {}
                Err(error) => return Err(decode_error(name, &key, error)),
            }
        }
        Ok(Rewrites { scanned, rows })
    }

    /// Whether this removal deletes `key` from `name`.
    pub(super) fn holds(&self, name: &str, key: &[u8]) -> bool {
        self.rows.get(name).is_some_and(|keys| keys.contains(key))
    }

    /// Whether this removal deletes job `job_id`, as a job of a removed family.
    pub(super) fn deletes(&self, job_id: JobId) -> bool {
        self.jobs.contains(&job_id)
    }

    /// The job that physical job `job_id` was submitted as, when a removed receipt names it.
    pub(super) fn submitted(&self, job_id: JobId) -> Option<JobId> {
        self.submitted.get(&job_id).copied()
    }

    /// Deleted rows by keyspace.
    pub(super) fn counts(&self) -> BTreeMap<String, usize> {
        self.rows
            .iter()
            .map(|(name, keys)| (name.clone(), keys.len()))
            .collect()
    }

    pub(super) fn family_count(&self) -> usize {
        self.families.len()
    }

    fn add(&mut self, name: &str, key: &[u8]) {
        self.rows
            .entry(name.to_string())
            .or_default()
            .insert(key.to_vec());
    }

    /// Adds `key` when `name` stores it, so the counts name only real rows.
    fn add_stored(
        &mut self,
        db: &OptimisticTxDatabase,
        name: &str,
        key: &[u8],
    ) -> Result<(), ExplorerError> {
        let keyspace = db.keyspace(name, KeyspaceCreateOptions::default)?;
        if db.read_tx().get(&keyspace, key)?.is_some() {
            self.add(name, key);
        }
        Ok(())
    }

    /// Adds the dedup row of `record` while it still names that job. A finished job gave it up
    /// already, an unfinished cleanup or run crate job still holds it.
    fn add_dedup(
        &mut self,
        db: &OptimisticTxDatabase,
        record: &JobRecord,
    ) -> Result<(), ExplorerError> {
        let Some(dedup_key) = &record.dedup_key else {
            return Ok(());
        };
        let key = dedup_index_key(record.created_by, dedup_key);
        let keyspace = db.keyspace(DEDUP_INDEX_KEYSPACE, KeyspaceCreateOptions::default)?;
        let Some(value) = db.read_tx().get(&keyspace, key.as_ref())? else {
            return Ok(());
        };
        if parse_dedup_value(&value).is_ok_and(|(job_id, _)| job_id == record.job_id) {
            self.add(DEDUP_INDEX_KEYSPACE, &key);
        }
        Ok(())
    }

    /// The rows a finished prune at `now_ms` leaves of each removed family with records.
    pub(super) fn tombstones(&self, now_ms: u64) -> Result<Vec<TombstoneRows>, ExplorerError> {
        (self.remains.iter())
            .map(|(family, remains)| remains.rows(&family_of(*family), now_ms))
            .collect()
    }

    /// An alias key starts with the job id it binds. Answers whether the alias stays, as the
    /// tombstone of a family with records keeps answering it until both expire.
    fn alias_job(&mut self, key: &[u8], family: &[u8; 64]) -> bool {
        let Some(Ok(id)) = key.get(..16).map(<[u8; 16]>::try_from) else {
            return false;
        };
        let job_id = JobId::from_bytes(id);
        self.jobs.insert(job_id);
        let Some(remains) = self.remains.get_mut(family) else {
            return false;
        };
        remains.alias(job_id);
        true
    }

    /// Claims name a logical job; receipts name the physical job and execution on this node.
    fn record_jobs(&mut self, value: &[u8]) {
        if let Some((physical_job_id, execution_id, job_id)) = compute::receipt_jobs(value) {
            self.jobs.insert(physical_job_id);
            self.executions.insert(execution_id);
            self.submitted.insert(physical_job_id, job_id);
            return;
        }
        let Ok(envelope) = postcard::from_bytes::<JobRecordEnvelope>(value) else {
            return;
        };
        match envelope.record {
            JobFamilyRecord::Claim(claim) => {
                self.jobs.insert(claim.job_id);
            }
            JobFamilyRecord::Receipt(receipt) => {
                self.jobs.insert(receipt.physical_job_id);
                self.executions.insert(receipt.execution_id);
                self.submitted
                    .insert(receipt.physical_job_id, receipt.job_id);
            }
            _ => {}
        }
    }
}

/// Whether a row of family keyspace `name` reads in a layout this migration knows: the current
/// one, the legacy one it rewrites, or one whose families it deletes. Other keyspaces hold no
/// record envelope.
fn removable(name: &str, value: &[u8]) -> bool {
    match name {
        FAMILY_RECORD_KEYSPACE => known::<JobRecordEnvelope>(value),
        FAMILY_PENDING_KEYSPACE => known::<PendingRecord>(value),
        FAMILY_CONFLICT_KEYSPACE => known::<ConflictRecord>(value),
        _ => true,
    }
}

fn known<T: Held>(value: &[u8]) -> bool {
    exact::<T>(value).is_some()
        || exact::<T::Legacy>(value).is_some()
        || compute::known_record::<T::Tail>(value)
        || old_envelope::<(OldEnvelope, T::Tail)>(value).is_some()
}

/// Whether a run crate status names a crate document that was or may have been written.
fn written_crate(db: &OptimisticTxDatabase, key: &[u8]) -> Result<bool, ExplorerError> {
    let keyspace = db.keyspace(RUN_CRATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let Some(value) = db.read_tx().get(&keyspace, key)? else {
        return Ok(false);
    };
    Ok(matches!(
        RunCrateStatus::from_bytes(&value),
        Ok(RunCrateStatus::Written { .. } | RunCrateStatus::Minted { .. })
    ))
}

impl Evidence {
    fn add(&mut self, envelope: &JobRecordEnvelope) {
        match &envelope.record {
            JobFamilyRecord::Spec(spec) if spec.verify_digest().is_ok() => {
                self.specs.insert((spec.submission_id, spec.spec_digest));
            }
            JobFamilyRecord::Budget(budget) => {
                self.specs
                    .insert((budget.submission_id, budget.source_spec_digest));
            }
            JobFamilyRecord::Receipt(receipt) => {
                let bound = (
                    receipt.launch_id,
                    receipt.launch_digest,
                    receipt.spec_digest,
                );
                self.receipts.insert(bound);
            }
            _ => {}
        }
    }
}

impl Candidate {
    /// A spec must reproduce its own digest. A launch that also reads as alpha.134 must match a
    /// current spec, budget or receipt, since shifted fields would not.
    fn old(&self, evidence: &Evidence) -> bool {
        let Some(envelope) = &self.current else {
            return true;
        };
        match &envelope.record {
            JobFamilyRecord::Spec(spec) => spec.verify_digest().is_err(),
            JobFamilyRecord::Launch(launch) if self.historical.is_some() => {
                let spec = (launch.submission_id, launch.spec_digest);
                let receipt = envelope.record.digest().is_ok_and(|digest| {
                    let bound = (launch.launch_id, digest, launch.spec_digest);
                    evidence.receipts.contains(&bound)
                });
                !evidence.specs.contains(&spec) && !receipt
            }
            _ => false,
        }
    }

    /// Family and job of the row, read as alpha.134 first. Both layouts store them before the
    /// fields they differ in.
    fn ids(&self) -> Option<(JobFamilyId, JobId)> {
        let old = self.historical.as_ref().and_then(|old| match &old.record {
            OldRecord::Spec(spec) => Some((spec.submission_id, spec.request_digest, spec.job_id)),
            OldRecord::Launch(launch) => {
                Some((launch.submission_id, launch.request_digest, launch.job_id))
            }
            OldRecord::Claim(_) | OldRecord::Budget(_) => None,
        });
        let current = || {
            self.current
                .as_ref()
                .and_then(|envelope| match &envelope.record {
                    JobFamilyRecord::Spec(spec) => {
                        Some((spec.submission_id, spec.request_digest, spec.job_id))
                    }
                    JobFamilyRecord::Launch(launch) => {
                        Some((launch.submission_id, launch.request_digest, launch.job_id))
                    }
                    _ => None,
                })
        };
        let (submission_id, request_digest, job_id) = old.or(self.unnamed).or_else(current)?;
        let family = JobFamilyId {
            submission_id,
            request_digest,
        };
        Some((family, job_id))
    }
}

/// `T` read from `value` when it encodes back to the same bytes.
pub(super) fn exact<T: Serialize + DeserializeOwned>(value: &[u8]) -> Option<T> {
    let decoded = postcard::from_bytes::<T>(value).ok()?;
    let bytes = postcard::to_allocvec(&decoded).ok()?;
    (bytes == value).then_some(decoded)
}

/// `PlannedInput` as alpha.134 stored it, before the content identity.
#[derive(Serialize, Deserialize)]
struct OldPlanned {
    destination_key: String,
    version_id: Ulid,
    blake3: [u8; 32],
    bytes: u64,
    policies: Vec<PlacementPolicyRef>,
    source_node_id: Option<NodeId>,
    transfer_ms: u64,
    known_link: bool,
}

/// `LaunchIntent` as alpha.134 stored it, before input pages.
#[derive(Serialize, Deserialize)]
struct OldLaunch {
    launch_id: Ulid,
    submission_id: SubmissionId,
    request_digest: [u8; 32],
    job_id: JobId,
    scheduler_node_id: NodeId,
    scheduler_seq: u32,
    witness_placement: PlacementRef,
    holder_generation: u64,
    target: compute::Target,
    inputs: Vec<OldPlanned>,
    output_policies: Vec<PlacementPolicyRef>,
    plan_digest: [u8; 32],
    spec_digest: [u8; 32],
    created_at_ms: u64,
}

/// `LogicalJobSpec` as alpha.134 stored it, before input pages and the input content identity.
#[derive(Serialize, Deserialize)]
struct OldSpec {
    submission_id: SubmissionId,
    job_id: JobId,
    origin_node_id: NodeId,
    ingress_node_id: NodeId,
    realm_id: RealmId,
    group_id: GroupId,
    created_by: UserId,
    created_at_ms: u64,
    payload: ExecutionSpec,
    request_digest: [u8; 32],
    spec_digest: [u8; 32],
    resources: EffectiveResources,
    retention_ms: u64,
    retry: JobRetryPolicy,
    admission: JobAdmissionRecord,
    captured_inputs: Vec<LegacyInput>,
    output_policies: Vec<PlacementPolicyRef>,
    placement: PlacementRef,
}

/// `JobFamilyRecord` up to its launch; only specs and launches are read in this layout.
#[derive(Serialize, Deserialize)]
enum OldRecord {
    Spec(Box<OldSpec>),
    Claim(SubmissionClaim),
    Budget(WitnessBudgetRecord),
    Launch(Box<OldLaunch>),
}

#[derive(Serialize, Deserialize)]
struct OldEnvelope {
    realm_id: RealmId,
    record: OldRecord,
    published_by: NodeId,
    signature: iroh::Signature,
}

/// The time an alpha.134 spec, claim or launch states, and a spec's submitter.
pub(super) fn old_stated(value: &[u8]) -> Option<Stated> {
    Some(match old_envelope::<OldEnvelope>(value)?.record {
        OldRecord::Spec(spec) => (Some(spec.created_at_ms), Some(spec.created_by)),
        OldRecord::Claim(claim) => (Some(claim.accepted_at_ms), None),
        OldRecord::Budget(_) => (None, None),
        OldRecord::Launch(launch) => (Some(launch.created_at_ms), None),
    })
}

/// An alpha.134 envelope: its job payload has no backend name yet, so `ExecutionSpec` is read
/// with the fields alpha.134 stored.
fn old_envelope<T: Serialize + DeserializeOwned>(value: &[u8]) -> Option<T> {
    exact::<T>(value)
        .or_else(|| session_refs::decode::<T>(value, compute::UNNAMED).ok())
        .or_else(|| session_refs::decode::<T>(value, compute::UNNAMED_PRE_GPU).ok())
}

#[cfg(test)]
#[path = "families_tests.rs"]
pub(super) mod tests;
