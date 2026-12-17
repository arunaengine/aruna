//! Builds the node report, one section per subject, from a stopped node's database.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::compute::quota::JobReservationRecord;
use aruna_core::install_work::{WORK_ROW, WorkRow, WorkState, index_key};
use aruna_core::keyspaces::{
    ACTIVE_USER_KEYSPACE, ARTIFACT_TOMBSTONE_KEYSPACE, ATTEMPT_CONTROL_KEYSPACE,
    COMPUTE_DEPARTURE_KEYSPACE, DEADLINE_INDEX_KEYSPACE, DEDUP_INDEX_KEYSPACE,
    DISTRIBUTION_KEYSPACE, FAMILY_ALIAS_KEYSPACE, FAMILY_CONFLICT_KEYSPACE, FAMILY_OUTBOX_KEYSPACE,
    FAMILY_PENDING_KEYSPACE, FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    INPUT_PAGE_KEYSPACE, JOB_CLAIM_KEYSPACE, JOB_ENTRY_KEYSPACE, JOB_INDEX_KEYSPACE, JOB_KEYSPACE,
    JOB_RESERVATION_KEYSPACE, JOB_STATE_KEYSPACE, LAUNCH_RECORD_KEYSPACE, OUTPUT_RECORD_KEYSPACE,
    PLAN_EXPLAIN_KEYSPACE, PLUGIN_RUNS_KEYSPACE, PLUGIN_WORK_KEYSPACE, RANGE_ACCOUNT_KEYSPACE,
    RUN_CRATE_KEYSPACE, RUN_LINK_KEYSPACE, SCHEDULE_INDEX_KEYSPACE, STAGING_MANIFEST_KEYSPACE,
    STAGING_QUEUE_KEYSPACE, STAGING_STATE_KEYSPACE, WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::node::state::{DISCARD_KEY, LAST_CONTACT_KEY};
use aruna_core::plugin_runs::{PluginRun, RUN_ROW};
use aruna_core::structs::execution::job::family::JobRecordKey;
use aruna_core::structs::execution::job::identity::{
    DUE_INDEX_PREFIX, JobId, LEASE_INDEX_PREFIX, PRUNE_INDEX_PREFIX,
};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{
    JobRecord, cleanup_job_id, job_record_key, parse_schedule_key,
};
use aruna_core::structs::execution::job::record_rows::{
    OutboxEntry, PendingRecord, ProjectionCache,
};
use aruna_core::structs::storage::distribution::accounting::{Charge, RangeAccount};
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_ops_data::distribution::rebuild::decode;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;
use ulid::Ulid;

/// Every keyspace whose rows the report counts.
const COUNTED_KEYSPACES: &[&str] = &[
    JOB_KEYSPACE,
    SCHEDULE_INDEX_KEYSPACE,
    JOB_INDEX_KEYSPACE,
    ACTIVE_USER_KEYSPACE,
    DEDUP_INDEX_KEYSPACE,
    JOB_CLAIM_KEYSPACE,
    ATTEMPT_CONTROL_KEYSPACE,
    LAUNCH_RECORD_KEYSPACE,
    OUTPUT_RECORD_KEYSPACE,
    JOB_ENTRY_KEYSPACE,
    RUN_CRATE_KEYSPACE,
    RUN_LINK_KEYSPACE,
    ARTIFACT_TOMBSTONE_KEYSPACE,
    JOB_STATE_KEYSPACE,
    STAGING_STATE_KEYSPACE,
    STAGING_QUEUE_KEYSPACE,
    STAGING_MANIFEST_KEYSPACE,
    FAMILY_RECORD_KEYSPACE,
    INPUT_PAGE_KEYSPACE,
    FAMILY_PENDING_KEYSPACE,
    FAMILY_CONFLICT_KEYSPACE,
    FAMILY_ALIAS_KEYSPACE,
    FAMILY_PROJECTION_KEYSPACE,
    FAMILY_OUTBOX_KEYSPACE,
    JOB_RESERVATION_KEYSPACE,
    WITNESS_DEADLINE_KEYSPACE,
    DEADLINE_INDEX_KEYSPACE,
    PLAN_EXPLAIN_KEYSPACE,
    PLUGIN_WORK_KEYSPACE,
    PLUGIN_RUNS_KEYSPACE,
];

const HOUR_MS: u64 = 3_600_000;
const DAY_MS: u64 = 24 * HOUR_MS;
const WEEK_MS: u64 = 7 * DAY_MS;

/// The node report: where and when it was read, and one section per subject.
#[derive(Debug, Serialize)]
pub struct Report {
    pub database_path: String,
    pub now_ms: u64,
    pub sections: Vec<Section>,
}

/// One part of the report under its heading.
#[derive(Debug, Serialize)]
pub struct Section {
    pub heading: &'static str,
    pub content: serde_json::Value,
}

impl Report {
    /// Adds `content` as the section `heading`, in the order the sections are built.
    fn add(&mut self, heading: &'static str, content: &impl Serialize) -> Result<(), CliError> {
        let content = serde_json::to_value(content)?;
        self.sections.push(Section { heading, content });
        Ok(())
    }
}

/// The "Job records" section: job, family and plugin rows, overdue rows and held rows.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct JobRecords {
    /// Rows per counted keyspace that exists on this node.
    pub rows: BTreeMap<String, u64>,
    /// Local job records by payload kind, then by state.
    pub jobs: BTreeMap<String, BTreeMap<String, u64>>,
    pub schedule: ScheduleRows,
    pub families: FamilyRows,
    pub outbox: OutboxRows,
    pub plugins: PluginRows,
    /// Overdue prune rows that the prune pass keeps, by hold reason.
    pub held: BTreeMap<String, u64>,
    pub discard: DiscardRows,
}

/// The discard state of this node and the reservations no job record holds.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DiscardRows {
    /// An unfinished discard left its marker.
    pub marker: bool,
    /// When this node last caught up; absent when the row is missing or unreadable.
    pub last_contact_ms: Option<u64>,
    pub orphan_reservations: u64,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScheduleRows {
    pub due: u64,
    pub lease: u64,
    pub prune: u64,
    /// Prune rows whose time has passed.
    pub overdue: u64,
    pub oldest_overdue_ms: Option<u64>,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FamilyRows {
    /// Accepted records by record kind.
    pub records: BTreeMap<String, u64>,
    /// Cached projections by logical state.
    pub projections: BTreeMap<String, u64>,
    pub pending: u64,
    pub oldest_pending_ms: Option<u64>,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OutboxRows {
    pub entries: u64,
    pub oldest_queued_ms: Option<u64>,
    /// Entries by age: under an hour, a day, a week, or older.
    pub ages: BTreeMap<String, u64>,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PluginRows {
    /// Work rows by state.
    pub work: BTreeMap<String, u64>,
    /// Work rows whose end was not delivered yet.
    pub not_notified: u64,
    /// Runs by state.
    pub runs: BTreeMap<String, u64>,
}

/// The "Range accounts" section: every range account of a distributed bucket whose counters are
/// not settled here, with the state it is in, so a range that keeps waiting shows why.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RangeAccounts {
    pub accounts: u64,
    pub unsettled: Vec<UnsettledRange>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct UnsettledRange {
    pub set_id: String,
    pub range_id: String,
    pub state: String,
}

pub async fn print_report(database_path: String) -> Result<(), CliError> {
    let now_ms = aruna_clock::unix_timestamp_millis();
    let output = tokio::task::spawn_blocking(move || build_report(&database_path, now_ms))
        .await
        .map_err(std::io::Error::other)??;

    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

/// Reads the database at `database_path` at `now_ms` and adds every section in turn.
pub(crate) fn build_report(database_path: &str, now_ms: u64) -> Result<Report, CliError> {
    let database = Database::open(database_path)?;
    let mut report = Report {
        database_path: database_path.to_string(),
        now_ms,
        sections: Vec::new(),
    };
    job_records(&database, &mut report)?;
    range_accounts(&database, &mut report)?;
    Ok(report)
}

/// The file Fjall writes when it creates a database and checks before it recovers one
/// (`fjall::file::VERSION_MARKER`, which Fjall keeps private).
const FJALL_MARKER: &str = "version";

/// A stopped node's database, opened the way `explore` and `export` open it. The report writes no
/// records and opens only keyspaces that exist, so it creates none.
struct Database {
    db: OptimisticTxDatabase,
    existing: HashSet<String>,
}

impl Database {
    /// Refuses a path without a Fjall database, which Fjall would otherwise create empty.
    fn open(database_path: &str) -> Result<Self, ExplorerError> {
        if !Path::new(database_path).join(FJALL_MARKER).is_file() {
            return Err(ExplorerError::MissingDatabase(database_path.to_string()));
        }
        let db = OptimisticTxDatabase::builder(Path::new(database_path)).open()?;
        let existing = (db.list_keyspace_names().iter())
            .map(|name| name.as_ref().to_string())
            .collect();
        Ok(Self { db, existing })
    }

    fn keyspace(&self, name: &str) -> Result<Option<OptimisticTxKeyspace>, ExplorerError> {
        match self.existing.contains(name) {
            true => Ok(Some(
                self.db.keyspace(name, KeyspaceCreateOptions::default)?,
            )),
            false => Ok(None),
        }
    }
}

/// Adds the "Job records" section.
fn job_records(database: &Database, report: &mut Report) -> Result<(), CliError> {
    let now_ms = report.now_ms;
    let snapshot = database.db.read_tx();
    let mut records = JobRecords::default();

    for name in COUNTED_KEYSPACES {
        if let Some(keyspace) = database.keyspace(name)? {
            records
                .rows
                .insert(name.to_string(), snapshot.len(&keyspace)? as u64);
        }
    }
    let jobs = database.keyspace(JOB_KEYSPACE)?;
    let work = database.keyspace(PLUGIN_WORK_KEYSPACE)?;
    if let Some(keyspace) = &jobs {
        count_jobs(&snapshot, keyspace, &mut records)?;
    }
    if let Some(keyspace) = database.keyspace(COMPUTE_DEPARTURE_KEYSPACE)? {
        records.discard.marker = snapshot.get(&keyspace, DISCARD_KEY)?.is_some();
        let contact = snapshot.get(&keyspace, LAST_CONTACT_KEY)?;
        records.discard.last_contact_ms = contact
            .and_then(|value| <[u8; 8]>::try_from(value.as_ref()).ok())
            .map(u64::from_be_bytes);
    }
    let mut reserved = BTreeSet::new();
    if let Some(keyspace) = database.keyspace(JOB_RESERVATION_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let value = entry.value()?;
            let Ok(row) = postcard::from_bytes::<JobReservationRecord>(value.as_ref()) else {
                continue;
            };
            let key = job_record_key(row.job_id);
            let held = match &jobs {
                Some(jobs) => snapshot.get(jobs, key.as_ref())?.is_some(),
                None => false,
            };
            records.discard.orphan_reservations += u64::from(!held);
            reserved.insert(row.job_id);
        }
    }
    if let Some(keyspace) = database.keyspace(SCHEDULE_INDEX_KEYSPACE)? {
        let holds = Holds {
            jobs: jobs.as_ref(),
            work: work.as_ref(),
            reserved: &reserved,
        };
        count_schedule(&snapshot, &keyspace, &holds, now_ms, &mut records)?;
    }
    if let Some(keyspace) = database.keyspace(FAMILY_RECORD_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let key = entry.key()?;
            let kind = JobRecordKey::from_bytes(key.as_ref())
                .map_or("unreadable".to_string(), |key| {
                    format!("{:?}", key.kind).to_lowercase()
                });
            bump(&mut records.families.records, kind);
        }
    }
    if let Some(keyspace) = database.keyspace(FAMILY_PROJECTION_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let value = entry.value()?;
            let state = match ProjectionCache::decode(value.as_ref()) {
                Some(cache) => cache
                    .projection
                    .map_or("empty", |projection| projection.state.name()),
                None => "unreadable",
            };
            bump(&mut records.families.projections, state.to_string());
        }
    }
    if let Some(keyspace) = database.keyspace(FAMILY_PENDING_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let value = entry.value()?;
            records.families.pending += 1;
            if let Ok(row) = postcard::from_bytes::<PendingRecord>(value.as_ref()) {
                fold_oldest(&mut records.families.oldest_pending_ms, row.first_seen_ms);
            }
        }
    }
    if let Some(keyspace) = database.keyspace(FAMILY_OUTBOX_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let value = entry.value()?;
            records.outbox.entries += 1;
            if let Ok(row) = postcard::from_bytes::<OutboxEntry>(value.as_ref()) {
                fold_oldest(&mut records.outbox.oldest_queued_ms, row.queued_at_ms);
                let age = now_ms.saturating_sub(row.queued_at_ms);
                bump(&mut records.outbox.ages, age_bucket(age).to_string());
            }
        }
    }
    if let Some(keyspace) = &work {
        for entry in snapshot.prefix(keyspace, [WORK_ROW]) {
            let value = entry.value()?;
            let Ok(row) = postcard::from_bytes::<WorkRow>(value.as_ref()) else {
                bump(&mut records.plugins.work, "unreadable".to_string());
                continue;
            };
            bump(&mut records.plugins.work, work_state(row.state).to_string());
            records.plugins.not_notified += u64::from(!row.notified);
        }
    }
    if let Some(keyspace) = database.keyspace(PLUGIN_RUNS_KEYSPACE)? {
        for entry in snapshot.prefix(&keyspace, [RUN_ROW]) {
            let value = entry.value()?;
            let state = postcard::from_bytes::<PluginRun>(value.as_ref())
                .map_or("unreadable", |run| run.state.as_str());
            bump(&mut records.plugins.runs, state.to_string());
        }
    }
    report.add("Job records", &records)
}

/// Adds the "Range accounts" section; each set's record is read once, for the splits it names.
fn range_accounts(database: &Database, report: &mut Report) -> Result<(), CliError> {
    let snapshot = database.db.read_tx();
    let mut section = RangeAccounts::default();
    let records = database.keyspace(DISTRIBUTION_KEYSPACE)?;
    let mut splits: BTreeMap<Ulid, BTreeSet<Ulid>> = BTreeMap::new();
    if let Some(keyspace) = database.keyspace(RANGE_ACCOUNT_KEYSPACE)? {
        for entry in snapshot.iter(&keyspace) {
            let (key, value) = (entry.key()?, entry.value()?);
            section.accounts += 1;
            let Some((set_id, range_id, account)) = decode(key.as_ref(), value.as_ref()) else {
                section.unsettled.push(UnsettledRange {
                    set_id: hex::encode(key.get(..16).unwrap_or_default()),
                    range_id: hex::encode(key.get(16..).unwrap_or_default()),
                    state: "unreadable account row".to_string(),
                });
                continue;
            };
            if !splits.contains_key(&set_id) {
                let retired = split_ranges(&snapshot, records.as_ref(), set_id)?;
                splits.insert(set_id, retired);
            }
            let split = splits
                .get(&set_id)
                .is_some_and(|ids| ids.contains(&range_id));
            if let Some(state) = unsettled(&account, split) {
                section.unsettled.push(UnsettledRange {
                    set_id: set_id.to_string(),
                    range_id: range_id.to_string(),
                    state: state.to_string(),
                });
            }
        }
    }
    report.add("Range accounts", &section)
}

/// Why a range account's counters are not exact here, or `None` when they are.
fn unsettled(account: &RangeAccount, split: bool) -> Option<&'static str> {
    match (&account.charge, &account.rebuild) {
        (Charge::Active(_), None) if split => Some("split in the record, not split here yet"),
        (Charge::Active(_), None) => None,
        (Charge::Active(_), Some(_)) => Some("counters being rebuilt"),
        (Charge::Child { .. }, Some(_)) => Some("split child counting until its handoff"),
        (Charge::Child { .. }, None) => Some("split child whose rebuild starts again"),
        (Charge::Retired { .. }, _) => Some("split parent until its children hand off"),
    }
}

/// The ranges the set's record names as split; none without a readable record.
fn split_ranges(
    snapshot: &impl Readable,
    records: Option<&OptimisticTxKeyspace>,
    set_id: Ulid,
) -> Result<BTreeSet<Ulid>, CliError> {
    let Some(records) = records else {
        return Ok(BTreeSet::new());
    };
    let stored = snapshot.get(records, set_id.to_bytes())?;
    let view = stored.and_then(|value| DistributionView::from_bytes(value.as_ref()).ok());
    let retired = view
        .map(|view| view.head.snapshot.retired)
        .unwrap_or_default();
    Ok(retired.iter().map(|range| range.range_id).collect())
}

/// The keyspaces the local prune holds read.
struct Holds<'a> {
    jobs: Option<&'a OptimisticTxKeyspace>,
    work: Option<&'a OptimisticTxKeyspace>,
    /// Jobs whose reservation is not released yet.
    reserved: &'a BTreeSet<JobId>,
}

fn count_jobs(
    snapshot: &impl Readable,
    jobs: &OptimisticTxKeyspace,
    records: &mut JobRecords,
) -> Result<(), ExplorerError> {
    for entry in snapshot.iter(jobs) {
        let value = entry.value()?;
        let (kind, state) = match JobRecord::from_bytes(value.as_ref()) {
            Ok(record) => (record.payload.kind(), record.state.name()),
            Err(_) => ("unreadable", "unreadable"),
        };
        let states = records.jobs.entry(kind.to_string()).or_default();
        bump(states, state.to_string());
    }
    Ok(())
}

fn count_schedule(
    snapshot: &impl Readable,
    schedule: &OptimisticTxKeyspace,
    holds: &Holds<'_>,
    now_ms: u64,
    records: &mut JobRecords,
) -> Result<(), ExplorerError> {
    records.schedule.due = snapshot.prefix(schedule, DUE_INDEX_PREFIX).count() as u64;
    records.schedule.lease = snapshot.prefix(schedule, LEASE_INDEX_PREFIX).count() as u64;
    for entry in snapshot.prefix(schedule, PRUNE_INDEX_PREFIX) {
        let key = entry.key()?;
        records.schedule.prune += 1;
        let Ok((expiry_ms, job_id)) = parse_schedule_key(key.as_ref()) else {
            continue;
        };
        if expiry_ms > now_ms {
            continue;
        }
        records.schedule.overdue += 1;
        fold_oldest(&mut records.schedule.oldest_overdue_ms, expiry_ms);
        let Some(jobs) = holds.jobs else {
            continue;
        };
        let Some(record) = read_job(snapshot, jobs, job_record_key(job_id).as_ref())? else {
            continue;
        };
        if let Some(reason) = hold_reason(snapshot, holds, &record)? {
            bump(&mut records.held, reason.to_string());
        }
    }
    Ok(())
}

/// The hold the local prune pass applies to `record`, read the way the pass reads it.
fn hold_reason(
    snapshot: &impl Readable,
    holds: &Holds<'_>,
    record: &JobRecord,
) -> Result<Option<&'static str>, ExplorerError> {
    match &record.payload {
        JobPayload::Execution(_) => {
            let Some(jobs) = holds.jobs else {
                return Ok(None);
            };
            let key = job_record_key(cleanup_job_id(record.job_id));
            let cleanup = read_job(snapshot, jobs, key.as_ref())?;
            if cleanup.is_some_and(|cleanup| !cleanup.state.is_terminal()) {
                return Ok(Some("cleanup_pending"));
            }
            Ok(holds
                .reserved
                .contains(&record.job_id)
                .then_some("reserved"))
        }
        JobPayload::PluginWork(spec) => {
            let Some(work) = holds.work else {
                return Ok(None);
            };
            let Some(row_key) = snapshot.get(work, index_key(spec.install_id, spec.work_id))?
            else {
                return Ok(None);
            };
            let row = snapshot
                .get(work, row_key)?
                .and_then(|bytes| postcard::from_bytes::<WorkRow>(bytes.as_ref()).ok());
            Ok(row
                .is_some_and(|row| row.work_id == spec.work_id && row.state != WorkState::Settled)
                .then_some("plugin_work"))
        }
        _ => Ok(None),
    }
}

fn read_job(
    snapshot: &impl Readable,
    jobs: &OptimisticTxKeyspace,
    key: &[u8],
) -> Result<Option<JobRecord>, ExplorerError> {
    Ok(snapshot
        .get(jobs, key)?
        .and_then(|bytes| JobRecord::from_bytes(bytes.as_ref()).ok()))
}

fn work_state(state: WorkState) -> &'static str {
    match state {
        WorkState::Reserved => "reserved",
        WorkState::Dispatched => "dispatched",
        WorkState::Settled => "settled",
    }
}

fn age_bucket(age_ms: u64) -> &'static str {
    match age_ms {
        age if age < HOUR_MS => "hour",
        age if age < DAY_MS => "day",
        age if age < WEEK_MS => "week",
        _ => "older",
    }
}

fn bump(counts: &mut BTreeMap<String, u64>, name: String) {
    *counts.entry(name).or_default() += 1;
}

fn fold_oldest(oldest: &mut Option<u64>, time_ms: u64) {
    *oldest = Some(oldest.map_or(time_ms, |current| current.min(time_ms)));
}

#[cfg(test)]
#[path = "report_tests.rs"]
mod tests;
