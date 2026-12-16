//! Re-encodes job records and RO-Crate checkpoints from before repository transfers, job pauses,
//! input content or the submitter's session, and job records whose sessions predate linked logins.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::staging::{self, LegacyStaging};
use super::{Rewrites, decode_error, session_refs};
use crate::explorer::ExplorerError;
use aruna_core::id::NodeId;
use aruna_core::repository::link::LinkFailure;
use aruna_core::repository::{ExportIdentity, RepositoryRecord};
use aruna_core::structs::execution::harvest::HarvestJobSpec;
use aruna_core::structs::execution::job::identity::{JobExecutionClass, JobId, JobState};
use aruna_core::structs::execution::job::input::{
    ArtifactRef, CapturedInput, CopyJobSpec, ExecutionSpec, ExportOmissionCounts,
    ExportRoCrateResult, ExportRoCrateSpec, ImportRoCrateResult, ImportRoCrateSpec, InputContent,
    JobPayload, RoCrateLimits,
};
use aruna_core::structs::execution::job::local::{
    AttemptIntent, JobClaim, JobError, JobProgress, JobRecord, JobResultPayload, OutputObject,
    WorkspaceMode, encode_dedup_value, parse_dedup_value,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::persistent_id::MintPersistentSpec;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::secondary_id::{RegisterIdentifiersSpec, SecondaryIdentifier};
use aruna_core::structs::storage::backend_import::BackendImportSpec;
use aruna_core::structs::storage::blob::BucketIdentity;
use aruna_core::structs::storage::storage_purge::{StoragePurgeResult, StoragePurgeSpec};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_work::jobs::export::ExportCheckpoint;
use aruna_ops_work::jobs::import::ImportCheckpoint;
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ulid::Ulid;

/// Job records in an older layout. A record rewritten for its session references or its staging
/// spec gets the plan digest of its rewritten payload, so a retry with the same idempotency key
/// still matches. A staging spec stored before layout 1 takes the identity of its local bucket.
pub(super) fn job_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    name: &str,
    buckets: &BTreeMap<String, BucketIdentity>,
) -> Result<Rewrites, ExplorerError> {
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        if round_trips::<JobRecord>(&value) {
            continue;
        }
        // Layout 1 is the shape of every job a layout 1 database holds, so it is read first.
        let record = match session_refs::decode::<JobRecord>(&value, session_refs::LAYOUT_ONE) {
            Ok(record) => record,
            Err(_) => {
                let mut record =
                    upgraded(&value).ok_or_else(|| decode_error(name, &key, "unknown shape"))?;
                if let JobPayload::Staging(spec) = &mut record.payload {
                    staging::bucket_identity(spec, buckets);
                    record.plan_digest = record.plan_digest.map(|_| record.payload.plan_digest());
                }
                record
            }
        };
        let bytes = record
            .to_bytes()
            .map_err(|error| decode_error(name, &key, error))?;
        rows.push((key.to_vec(), bytes));
    }
    Ok(Rewrites { scanned, rows })
}

/// A record in the current shape except for its staging spec.
type StagingJob = LegacyJob<ExportRoCrateSpec, ExportRoCrateResult>;

/// A record of alpha.134: a staging job, progress and captured inputs in their older shapes.
type InputJob = LegacyJob<ExportRoCrateSpec, ExportRoCrateResult, LegacyProgress, LegacyInput>;

/// A stored job record read into the current shape from any layout this step rewrites.
pub(super) fn any_record(value: &[u8]) -> Option<JobRecord> {
    if round_trips::<JobRecord>(value) {
        return JobRecord::from_bytes(value).ok();
    }
    session_refs::decode::<JobRecord>(value, session_refs::LAYOUT_ONE)
        .ok()
        .or_else(|| upgraded(value))
}

/// The current record of an older row; every byte of the row must be used.
fn upgraded(value: &[u8]) -> Option<JobRecord> {
    if let Some(record) = super::compute::old_job(value) {
        return Some(record);
    }
    // The round trip keeps a row of another shape from reading as one of alpha.134.
    if let Ok(old) = postcard::from_bytes::<InputJob>(value)
        && postcard::to_allocvec(&old).is_ok_and(|bytes| bytes == value)
    {
        return Some(input_record(old));
    }
    // An alpha.134 execution job stored its spec before the backend name.
    if let Ok(old) = session_refs::decode::<InputJob>(value, super::compute::UNNAMED)
        .or_else(|_| session_refs::decode::<InputJob>(value, super::compute::UNNAMED_PRE_GPU))
    {
        return Some(input_record(old));
    }
    if let Ok(legacy) = session_refs::decode::<LegacyJob>(value, session_refs::LAYOUT_ONE) {
        return Some(legacy.into());
    }
    if let Ok(staging) = session_refs::decode::<StagingJob>(value, session_refs::LAYOUT_ONE) {
        return Some(staging.into());
    }
    for layout in [
        super::compute::LOGIN_JOBS,
        super::compute::NAME_JOBS,
        super::compute::LOGIN_JOBS_PREGPU,
        super::compute::NAME_JOBS_PREGPU,
    ] {
        let record = session_refs::decode::<JobRecord>(value, layout)
            .or_else(|_| session_refs::decode::<StagingJob>(value, layout).map(Into::into))
            .or_else(|_| session_refs::decode::<LegacyJob>(value, layout).map(Into::into));
        if let Ok(mut record) = record {
            record.plan_digest = record.plan_digest.map(|_| record.payload.plan_digest());
            return Some(record);
        }
    }
    None
}

/// The inputs of an alpha.134 execution take the group it runs in as their source group.
fn input_record(old: InputJob) -> JobRecord {
    let mut record = JobRecord::from(old);
    if let JobPayload::Execution(spec) = &record.payload {
        for input in &mut record.captured_inputs {
            input.source_group_id = spec.group_id;
        }
    }
    record
}

/// Dedup rows that name a rewritten job with another plan digest than the job now has.
pub(super) fn dedup_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    jobs: &[(Vec<u8>, Vec<u8>)],
    name: &str,
) -> Result<Rewrites, ExplorerError> {
    let mut digests = BTreeMap::new();
    for (key, value) in jobs {
        let record =
            JobRecord::from_bytes(value).map_err(|error| decode_error(name, key, error))?;
        if let Some(digest) = record.plan_digest {
            digests.insert(record.job_id, digest);
        }
    }
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        let (job_id, stored) =
            parse_dedup_value(&value).map_err(|error| decode_error(name, &key, error))?;
        match digests.get(&job_id) {
            Some(digest) if *digest != stored => {
                rows.push((key.to_vec(), encode_dedup_value(job_id, *digest)));
            }
            _ => {}
        }
    }
    Ok(Rewrites { scanned, rows })
}

/// Which checkpoint shape a job keeps under its id.
#[derive(Clone, Copy)]
pub(super) enum Checkpoint {
    Export,
    Import,
}

/// The checkpoint shape of every RO-Crate job, read from the records after their rewrite.
pub(super) fn checkpoint_kinds(
    db: &OptimisticTxDatabase,
    records: &OptimisticTxKeyspace,
    rewrites: &[(Vec<u8>, Vec<u8>)],
    name: &str,
) -> Result<BTreeMap<Vec<u8>, Checkpoint>, ExplorerError> {
    let rewrites: BTreeMap<&[u8], &[u8]> = rewrites
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let mut kinds = BTreeMap::new();
    for entry in db.read_tx().iter(records) {
        let (key, stored) = entry.into_inner()?;
        let value = rewrites.get(key.as_ref()).copied().unwrap_or(&stored);
        let record =
            JobRecord::from_bytes(value).map_err(|error| decode_error(name, &key, error))?;
        let kind = match record.payload {
            JobPayload::ExportRoCrate(_) => Checkpoint::Export,
            JobPayload::ImportRoCrate(_) => Checkpoint::Import,
            _ => continue,
        };
        kinds.insert(record.job_id.to_bytes().to_vec(), kind);
    }
    Ok(kinds)
}

/// Export checkpoints gained leading repository fields and import checkpoints trailing
/// ones. Their types are private, so the defaults are spliced in and checked by decoding.
pub(super) fn checkpoint_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    kinds: &BTreeMap<Vec<u8>, Checkpoint>,
    name: &str,
) -> Result<Rewrites, ExplorerError> {
    let export_prefix = postcard::to_allocvec(&(
        false,
        false,
        None::<[u8; 32]>,
        None::<RepositoryRecord>,
        None::<String>,
        None::<LinkFailure>,
        Vec::<String>::new(),
        ExportIdentity::default(),
    ))
    .map_err(|error| ExplorerError::Decode(error.to_string()))?;
    // Empty identifiers and no pull progress.
    let import_suffix = postcard::to_allocvec(&(Vec::<SecondaryIdentifier>::new(), None::<()>))
        .map_err(|error| ExplorerError::Decode(error.to_string()))?;
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        let Some(kind) = kinds.get(key.as_ref()) else {
            continue;
        };
        scanned += 1;
        let (current, candidate) = match kind {
            Checkpoint::Export => (
                round_trips::<ExportCheckpoint>(&value),
                [export_prefix.as_slice(), &value].concat(),
            ),
            Checkpoint::Import => (
                round_trips::<ImportCheckpoint>(&value),
                [value.as_ref(), &import_suffix].concat(),
            ),
        };
        if current {
            continue;
        }
        let upgraded = match kind {
            Checkpoint::Export => round_trips::<ExportCheckpoint>(&candidate),
            Checkpoint::Import => round_trips::<ImportCheckpoint>(&candidate),
        };
        if !upgraded {
            return Err(decode_error(name, &key, "unknown checkpoint shape"));
        }
        rows.push((key.to_vec(), candidate));
    }
    Ok(Rewrites { scanned, rows })
}

fn round_trips<T: Serialize + for<'a> Deserialize<'a>>(value: &[u8]) -> bool {
    postcard::from_bytes::<T>(value)
        .ok()
        .and_then(|decoded| postcard::to_allocvec(&decoded).ok())
        .is_some_and(|bytes| bytes == value)
}

/// Previous shape of `ExportRoCrateSpec`, before the repository destination.
#[derive(Serialize, Deserialize)]
pub(super) struct LegacyExportSpec {
    pub(super) auth_context: AuthContext,
    pub(super) document_id: Ulid,
    pub(super) limits: RoCrateLimits,
}

/// Previous shape of `ExportRoCrateResult`, before the repository record.
#[derive(Serialize, Deserialize)]
pub(super) struct LegacyExportResult {
    pub(super) artifact: Option<ArtifactRef>,
    pub(super) included: u64,
    pub(super) omitted: ExportOmissionCounts,
    pub(super) report_digest: [u8; 32],
}

/// Previous shape of `JobPayload`: the staging and export variants differ.
#[expect(
    clippy::large_enum_variant,
    reason = "mirrors the stored shape of the previous `JobPayload`"
)]
#[derive(Serialize, Deserialize)]
pub(super) enum LegacyPayload<E> {
    Probe {
        steps: u32,
        step_sleep_ms: u64,
        fail_at: Option<u32>,
        panic_at: Option<u32>,
        cleanup_marker: Option<String>,
    },
    Execution(ExecutionSpec),
    WriteRunCrate {
        for_job: JobId,
    },
    TerminalCleanup {
        for_job: JobId,
        attempt: Option<AttemptIntent>,
        access_key: String,
    },
    Staging(LegacyStaging),
    ImportRoCrate(ImportRoCrateSpec),
    ExportRoCrate(E),
    Harvest(HarvestJobSpec),
    MintPersistentId(MintPersistentSpec),
    StoragePurge(StoragePurgeSpec),
    CopyObject(CopyJobSpec),
    RegisterIdentifiers(RegisterIdentifiersSpec),
    BackendImport(BackendImportSpec),
    StoragePurgeFiles(StoragePurgeSpec),
}

/// Previous shape of `JobResultPayload`: only the export variant differs.
#[derive(Serialize, Deserialize)]
pub(super) enum LegacyResult<R> {
    Probe {
        completed_steps: u32,
    },
    Execution {
        exit_code: Option<i32>,
        workspace_bucket: Option<String>,
        outputs: Vec<OutputObject>,
        stdout: String,
        stderr: String,
        output_digest: Option<[u8; 32]>,
    },
    RunCrate {
        resource: String,
    },
    Cleanup,
    Staging {
        completed_items: u64,
        failed_items: u64,
    },
    ImportRoCrate(ImportRoCrateResult),
    ExportRoCrate(R),
    Harvest {
        minted: u64,
        updated: u64,
        tombstoned: u64,
        skipped: u64,
    },
    PersistentId {
        pid: String,
        newly_minted: bool,
    },
    StoragePurge(StoragePurgeResult),
    CopyObject {
        version_id: String,
        bytes: u64,
        blake3: String,
    },
    Identifiers {
        changed: bool,
    },
    BackendImport {
        imported: u64,
        skipped: u64,
        failed: u64,
    },
}

/// Previous shape of `JobProgress`, before pauses.
#[derive(Serialize, Deserialize)]
struct LegacyProgress {
    current: u64,
    total: Option<u64>,
    unit: String,
}

/// Previous shape of `CapturedInput`, before the content identity and the source details.
#[derive(Serialize, Deserialize)]
pub(super) struct LegacyInput {
    destination_key: String,
    source_node_id: NodeId,
    version_id: Ulid,
    blake3: [u8; 32],
    bytes: u64,
    policies: Vec<PlacementPolicyRef>,
}

/// Previous shape of `JobRecord`; with the current export shapes, the one before the staging
/// bucket identity.
#[derive(Serialize, Deserialize)]
pub(super) struct LegacyJob<
    E = LegacyExportSpec,
    R = LegacyExportResult,
    P = JobProgress,
    I = CapturedInput,
> {
    pub(super) job_id: JobId,
    pub(super) payload: LegacyPayload<E>,
    pub(super) state: JobState,
    pub(super) created_by: UserId,
    pub(super) owner_node_id: NodeId,
    pub(super) created_at_ms: u64,
    pub(super) started_at_ms: Option<u64>,
    pub(super) updated_at_ms: u64,
    pub(super) due_at_ms: u64,
    pub(super) finished_at_ms: Option<u64>,
    pub(super) attempts: u32,
    pub(super) next_attempt_epoch: u64,
    pub(super) has_run: bool,
    pub(super) last_error: Option<JobError>,
    pub(super) progress: P,
    pub(super) cancel_requested: bool,
    pub(super) claim: Option<JobClaim>,
    pub(super) dedup_key: Option<Vec<u8>>,
    pub(super) result: Option<LegacyResult<R>>,
    pub(super) execution_class: JobExecutionClass,
    pub(super) plan_digest: Option<[u8; 32]>,
    pub(super) attempt_intent: Option<AttemptIntent>,
    pub(super) workspace_bucket: Option<String>,
    pub(super) workspace_mode: WorkspaceMode,
    pub(super) captured_inputs: Vec<I>,
    pub(super) report_digest: Option<[u8; 32]>,
    pub(super) retention_ms: u64,
    pub(super) locally_exhausted: bool,
}

impl From<LegacyProgress> for JobProgress {
    fn from(old: LegacyProgress) -> Self {
        Self {
            current: old.current,
            total: old.total,
            unit: old.unit,
            paused_until: None,
        }
    }
}

/// The source group is unknown here; `input_record` sets it.
impl From<LegacyInput> for CapturedInput {
    fn from(old: LegacyInput) -> Self {
        Self {
            destination_key: old.destination_key,
            source_node_id: old.source_node_id,
            version_id: old.version_id,
            content: InputContent::Blake3(old.blake3),
            bytes: old.bytes,
            policies: old.policies,
            source_group_id: GroupId::default(),
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
        }
    }
}

impl From<LegacyExportSpec> for ExportRoCrateSpec {
    fn from(legacy: LegacyExportSpec) -> Self {
        Self {
            destination: None,
            auth_context: legacy.auth_context,
            document_id: legacy.document_id,
            limits: legacy.limits,
            selection: None,
        }
    }
}

impl From<LegacyExportResult> for ExportRoCrateResult {
    fn from(legacy: LegacyExportResult) -> Self {
        Self {
            repository: None,
            artifact: legacy.artifact,
            included: legacy.included,
            omitted: legacy.omitted,
            report_digest: legacy.report_digest,
        }
    }
}

impl<E: Into<ExportRoCrateSpec>> From<LegacyPayload<E>> for JobPayload {
    fn from(legacy: LegacyPayload<E>) -> Self {
        match legacy {
            LegacyPayload::Probe {
                steps,
                step_sleep_ms,
                fail_at,
                panic_at,
                cleanup_marker,
            } => Self::Probe {
                steps,
                step_sleep_ms,
                fail_at,
                panic_at,
                cleanup_marker,
            },
            LegacyPayload::Execution(spec) => Self::Execution(spec),
            LegacyPayload::WriteRunCrate { for_job } => Self::WriteRunCrate { for_job },
            LegacyPayload::TerminalCleanup {
                for_job,
                attempt,
                access_key,
            } => Self::TerminalCleanup {
                for_job,
                attempt,
                access_key,
            },
            LegacyPayload::Staging(spec) => Self::Staging(spec.into()),
            LegacyPayload::ImportRoCrate(spec) => Self::ImportRoCrate(spec),
            LegacyPayload::ExportRoCrate(spec) => Self::ExportRoCrate(spec.into()),
            LegacyPayload::Harvest(spec) => Self::Harvest(spec),
            LegacyPayload::MintPersistentId(spec) => Self::MintPersistentId(spec),
            LegacyPayload::StoragePurge(spec) => Self::StoragePurge(spec),
            LegacyPayload::CopyObject(spec) => Self::CopyObject(spec),
            LegacyPayload::RegisterIdentifiers(spec) => Self::RegisterIdentifiers(spec),
            LegacyPayload::BackendImport(spec) => Self::BackendImport(spec),
            LegacyPayload::StoragePurgeFiles(spec) => Self::StoragePurgeFiles(spec),
        }
    }
}

impl<R: Into<ExportRoCrateResult>> From<LegacyResult<R>> for JobResultPayload {
    fn from(legacy: LegacyResult<R>) -> Self {
        match legacy {
            LegacyResult::Probe { completed_steps } => Self::Probe { completed_steps },
            LegacyResult::Execution {
                exit_code,
                workspace_bucket,
                outputs,
                stdout,
                stderr,
                output_digest,
            } => Self::Execution {
                exit_code,
                workspace_bucket,
                outputs,
                stdout,
                stderr,
                output_digest,
            },
            LegacyResult::RunCrate { resource } => Self::RunCrate { resource },
            LegacyResult::Cleanup => Self::Cleanup,
            LegacyResult::Staging {
                completed_items,
                failed_items,
            } => Self::Staging {
                completed_items,
                failed_items,
            },
            LegacyResult::ImportRoCrate(result) => Self::ImportRoCrate(result),
            LegacyResult::ExportRoCrate(result) => Self::ExportRoCrate(result.into()),
            LegacyResult::Harvest {
                minted,
                updated,
                tombstoned,
                skipped,
            } => Self::Harvest {
                minted,
                updated,
                tombstoned,
                skipped,
            },
            LegacyResult::PersistentId { pid, newly_minted } => {
                Self::PersistentId { pid, newly_minted }
            }
            LegacyResult::StoragePurge(result) => Self::StoragePurge(result),
            LegacyResult::CopyObject {
                version_id,
                bytes,
                blake3,
            } => Self::CopyObject {
                version_id,
                bytes,
                blake3,
            },
            LegacyResult::Identifiers { changed } => Self::Identifiers { changed },
            LegacyResult::BackendImport {
                imported,
                skipped,
                failed,
            } => Self::BackendImport {
                imported,
                skipped,
                failed,
            },
        }
    }
}

impl<E, R, P, I> From<LegacyJob<E, R, P, I>> for JobRecord
where
    E: Into<ExportRoCrateSpec>,
    R: Into<ExportRoCrateResult>,
    P: Into<JobProgress>,
    I: Into<CapturedInput>,
{
    fn from(legacy: LegacyJob<E, R, P, I>) -> Self {
        Self {
            job_id: legacy.job_id,
            payload: legacy.payload.into(),
            state: legacy.state,
            created_by: legacy.created_by,
            owner_node_id: legacy.owner_node_id,
            created_at_ms: legacy.created_at_ms,
            started_at_ms: legacy.started_at_ms,
            updated_at_ms: legacy.updated_at_ms,
            due_at_ms: legacy.due_at_ms,
            finished_at_ms: legacy.finished_at_ms,
            attempts: legacy.attempts,
            next_attempt_epoch: legacy.next_attempt_epoch,
            has_run: legacy.has_run,
            last_error: legacy.last_error,
            progress: legacy.progress.into(),
            cancel_requested: legacy.cancel_requested,
            claim: legacy.claim,
            dedup_key: legacy.dedup_key,
            result: legacy.result.map(Into::into),
            execution_class: legacy.execution_class,
            plan_digest: legacy.plan_digest,
            attempt_intent: legacy.attempt_intent,
            workspace_bucket: legacy.workspace_bucket,
            workspace_mode: legacy.workspace_mode,
            captured_inputs: legacy.captured_inputs.into_iter().map(Into::into).collect(),
            report_digest: legacy.report_digest,
            retention_ms: legacy.retention_ms,
            locally_exhausted: legacy.locally_exhausted,
            local_admission: None,
            session: None,
        }
    }
}

#[cfg(test)]
#[path = "jobs_tests.rs"]
mod tests;
