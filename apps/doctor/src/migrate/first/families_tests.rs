//! Tests that old job families are deleted, launches never alias and unreadable specs are refused.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::explorer::ExplorerError;
use crate::migrate::first::tests::{read, write};
use crate::migrate::first::{MigrateOutput, migrate_output};
use aruna::tasks::runner::recover_stale_jobs;
use aruna_core::compute::ExecutionTargetId;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    ACTIVE_USER_KEYSPACE, FAMILY_ALIAS_KEYSPACE, FAMILY_OUTBOX_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    JOB_INDEX_KEYSPACE, JOB_KEYSPACE, JOB_RESERVATION_KEYSPACE, RUN_CRATE_KEYSPACE,
    SCHEDULE_INDEX_KEYSPACE, WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::structs::execution::job::family::{
    EffectiveResources, ExecutionReceipt, JobAdmissionRecord, JobFamilyId, JobFamilyRecord,
    JobRecordEnvelope, JobRecordKey, JobRecordKind, JobRetryPolicy, LaunchIntent, SubmissionClaim,
    SubmissionId,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{
    AttemptIntent, JobRecord, RunCrateStatus, cleanup_job_id,
};
use aruna_core::structs::execution::job::pages::PageManifest;
use aruna_core::structs::execution::job::rows::job_insert_entries;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_work::jobs::store::list_jobs::ListJobsOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_storage::storage::worker::FjallStorage;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::Path;
use tempfile::tempdir;
use ulid::Ulid;

const REALM: RealmId = RealmId([4u8; 32]);
/// The family of every alpha.134 row below.
const OLD: JobFamilyId = JobFamilyId {
    submission_id: SubmissionId([2u8; 32]),
    request_digest: [3u8; 32],
};
/// A current family that shares no row with the old one.
const KEPT: JobFamilyId = JobFamilyId {
    submission_id: SubmissionId([12u8; 32]),
    request_digest: [13u8; 32],
};

/// `PlannedInput` as alpha.134 stored it.
#[derive(Serialize)]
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
#[derive(Serialize)]
struct OldLaunch {
    launch_id: Ulid,
    submission_id: SubmissionId,
    request_digest: [u8; 32],
    job_id: JobId,
    scheduler_node_id: NodeId,
    scheduler_seq: u32,
    witness_placement: PlacementRef,
    holder_generation: u64,
    target: OldTarget,
    inputs: Vec<OldPlanned>,
    output_policies: Vec<PlacementPolicyRef>,
    plan_digest: [u8; 32],
    spec_digest: [u8; 32],
    created_at_ms: u64,
}

/// `ExecutionTargetId` as alpha.134 stored it, before the backend name.
#[derive(Serialize)]
struct OldTarget {
    node_id: NodeId,
    executor_kind: String,
}

/// `ExecutionSpec` as alpha.134 stored it: the current fields up to `collision_policy`.
struct OldExecution(ExecutionSpec);

impl Serialize for OldExecution {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let spec = &self.0;
        let mut state = serializer.serialize_struct("ExecutionSpec", 16)?;
        state.serialize_field("group_id", &spec.group_id)?;
        state.serialize_field("name", &spec.name)?;
        state.serialize_field("description", &spec.description)?;
        state.serialize_field("tags", &spec.tags)?;
        state.serialize_field("image", &spec.image)?;
        state.serialize_field("entrypoint", &spec.entrypoint)?;
        state.serialize_field("command", &spec.command)?;
        state.serialize_field("workdir", &spec.workdir)?;
        state.serialize_field("env", &spec.env)?;
        state.serialize_field("resources", &spec.resources)?;
        state.serialize_field("executor_constraint", &spec.executor_constraint)?;
        state.serialize_field("inputs", &spec.inputs)?;
        state.serialize_field("file_outputs", &spec.file_outputs)?;
        state.serialize_field("workspace_outputs", &spec.workspace_outputs)?;
        state.serialize_field("output_prefixes", &spec.output_prefixes)?;
        state.serialize_field("collision_policy", &spec.collision_policy)?;
        state.end()
    }
}

/// `CapturedInput` as alpha.134 stored it.
#[derive(Serialize)]
struct OldInput {
    destination_key: String,
    source_node_id: NodeId,
    version_id: Ulid,
    blake3: [u8; 32],
    bytes: u64,
    policies: Vec<PlacementPolicyRef>,
}

/// `LogicalJobSpec` as alpha.134 stored it, before input pages.
#[derive(Serialize)]
struct OldSpec {
    submission_id: SubmissionId,
    job_id: JobId,
    origin_node_id: NodeId,
    ingress_node_id: NodeId,
    realm_id: RealmId,
    group_id: GroupId,
    created_by: UserId,
    created_at_ms: u64,
    payload: OldExecution,
    request_digest: [u8; 32],
    spec_digest: [u8; 32],
    resources: EffectiveResources,
    retention_ms: u64,
    retry: JobRetryPolicy,
    admission: JobAdmissionRecord,
    captured_inputs: Vec<OldInput>,
    output_policies: Vec<PlacementPolicyRef>,
    placement: PlacementRef,
}

/// `JobFamilyRecord` up to its launch variant; claims and budgets are never written here.
#[derive(Serialize)]
#[allow(dead_code)]
enum OldRecord {
    Spec(Box<OldSpec>),
    Claim(()),
    Budget(()),
    Launch(Box<OldLaunch>),
}

#[derive(Serialize)]
struct OldEnvelope {
    realm_id: RealmId,
    record: OldRecord,
    published_by: NodeId,
    signature: iroh::Signature,
}

fn secret() -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[7u8; 32])
}

fn user() -> UserId {
    UserId::new(Ulid::from_bytes([11u8; 16]), REALM)
}

fn target() -> ExecutionTargetId {
    ExecutionTargetId {
        node_id: secret().public(),
        backend: "kubernetes".to_string(),
        executor_kind: "kubernetes".to_string(),
    }
}

fn execution() -> ExecutionSpec {
    ExecutionSpec {
        group_id: Ulid::from_bytes([14u8; 16]),
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine".to_string(),
        entrypoint: None,
        command: vec!["true".to_string()],
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        backend: None,
        target_node_id: None,
        table_job: None,
    }
}

fn old_launch(seed: u8) -> OldLaunch {
    OldLaunch {
        launch_id: Ulid::from_bytes([seed; 16]),
        submission_id: OLD.submission_id,
        request_digest: OLD.request_digest,
        job_id: JobId::from_bytes([5u8; 16]),
        scheduler_node_id: secret().public(),
        scheduler_seq: 1,
        witness_placement: PlacementRef::NIL,
        holder_generation: 1,
        target: OldTarget {
            node_id: secret().public(),
            executor_kind: "kubernetes".to_string(),
        },
        inputs: vec![OldPlanned {
            destination_key: "inputs/table.csv".to_string(),
            version_id: Ulid::from_bytes([6u8; 16]),
            blake3: [7u8; 32],
            bytes: 42,
            policies: Vec::new(),
            source_node_id: None,
            transfer_ms: 0,
            known_link: false,
        }],
        output_policies: Vec::new(),
        plan_digest: [8u8; 32],
        spec_digest: [9u8; 32],
        created_at_ms: 1_000,
    }
}

fn old_spec() -> OldSpec {
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1024,
        disk_bytes: 0,
        max_walltime_ms: 60_000,
        preemptible: false,
        gpus: 0,
    };
    let group_id = Ulid::from_bytes([14u8; 16]);
    let job_id = JobId::from_bytes([5u8; 16]);
    OldSpec {
        submission_id: OLD.submission_id,
        job_id,
        origin_node_id: secret().public(),
        ingress_node_id: secret().public(),
        realm_id: REALM,
        group_id,
        created_by: user(),
        created_at_ms: 1_000,
        payload: OldExecution(execution()),
        request_digest: OLD.request_digest,
        spec_digest: [9u8; 32],
        resources,
        retention_ms: 60_000,
        retry: JobRetryPolicy {
            launches_per_witness: 1,
        },
        admission: JobAdmissionRecord {
            submission_id: OLD.submission_id,
            request_digest: OLD.request_digest,
            job_id,
            group_id,
            admitting_node_id: secret().public(),
            membership_generation: 1,
            resources,
            admitted_at_ms: 1_000,
        },
        captured_inputs: vec![OldInput {
            destination_key: "inputs/table.csv".to_string(),
            source_node_id: secret().public(),
            version_id: Ulid::from_bytes([6u8; 16]),
            blake3: [7u8; 32],
            bytes: 42,
            policies: Vec::new(),
        }],
        output_policies: Vec::new(),
        placement: PlacementRef::NIL,
    }
}

fn old_envelope(record: OldRecord) -> OldEnvelope {
    OldEnvelope {
        realm_id: REALM,
        record,
        published_by: secret().public(),
        signature: secret().sign(b"old"),
    }
}

fn old_bytes(record: OldRecord) -> Vec<u8> {
    postcard::to_allocvec(&old_envelope(record)).unwrap()
}

/// A launch in the current shape, which reads back unchanged.
fn current_launch(spec_digest: [u8; 32], created_at_ms: u64) -> Vec<u8> {
    let launch = LaunchIntent {
        launch_id: Ulid::from_bytes([1u8; 16]),
        submission_id: OLD.submission_id,
        request_digest: OLD.request_digest,
        job_id: JobId::from_bytes([5u8; 16]),
        scheduler_node_id: secret().public(),
        scheduler_seq: 1,
        witness_placement: PlacementRef::NIL,
        holder_generation: 1,
        target: target(),
        inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        plan_digest: [8u8; 32],
        spec_digest,
        created_at_ms,
        config_clock: Default::default(),
    };
    signed(JobFamilyRecord::Launch(Box::new(launch)))
}

fn signed(record: JobFamilyRecord) -> Vec<u8> {
    let envelope = JobRecordEnvelope::sign(REALM, record, &secret()).unwrap();
    postcard::to_allocvec(&envelope).unwrap()
}

fn claim(family: JobFamilyId, job_id: JobId) -> Vec<u8> {
    signed(JobFamilyRecord::Claim(SubmissionClaim {
        submission_id: family.submission_id,
        job_id,
        request_digest: family.request_digest,
        spec_digest: [9u8; 32],
        committing_node_id: secret().public(),
        accepted_at_ms: 2_000,
    }))
}

fn receipt(physical_job_id: JobId, execution_id: Ulid, launch_digest: [u8; 32]) -> Vec<u8> {
    let receipt = ExecutionReceipt {
        execution_id,
        physical_job_id,
        launch_id: Ulid::from_bytes([1u8; 16]),
        launch_digest,
        submission_id: OLD.submission_id,
        request_digest: OLD.request_digest,
        job_id: JobId::from_bytes([5u8; 16]),
        executor_node_id: secret().public(),
        target: target(),
        spec_digest: [9u8; 32],
        membership_generation: 1,
        subject_generation: 1,
        subject_digest: [12u8; 32],
        accepted_at_ms: 3_000,
        config_clock: Default::default(),
        config_generation: 0,
        config_digest: [0u8; 32],
    };
    signed(JobFamilyRecord::Receipt(Box::new(receipt)))
}

/// The storage key of a record of `kind` in `family`.
pub(crate) fn key(family: JobFamilyId, kind: JobRecordKind, seed: u8) -> Vec<u8> {
    let key = JobRecordKey {
        family,
        kind,
        subject: [seed; 32],
        sequence: 0,
    };
    key.to_bytes().to_vec()
}

/// Stores a queued execution job with its index rows, as the node writes them.
fn store_job(path: &Path, job_id: JobId) {
    let record = JobRecord::new(
        job_id,
        JobPayload::Execution(execution()),
        user(),
        secret().public(),
        1_000,
        1_000,
        None,
    );
    for (keyspace, key, value) in job_insert_entries(&record).unwrap() {
        write(path, keyspace, vec![(key.as_ref(), value.to_vec())]);
    }
}

/// Every keyspace an old family or its runs may hold rows in.
const TOUCHED: [&str; 9] = [
    FAMILY_RECORD_KEYSPACE,
    FAMILY_ALIAS_KEYSPACE,
    FAMILY_OUTBOX_KEYSPACE,
    WITNESS_DEADLINE_KEYSPACE,
    JOB_KEYSPACE,
    JOB_INDEX_KEYSPACE,
    SCHEDULE_INDEX_KEYSPACE,
    ACTIVE_USER_KEYSPACE,
    JOB_RESERVATION_KEYSPACE,
];

fn snapshot(path: &Path) -> BTreeMap<&'static str, BTreeMap<Vec<u8>, Vec<u8>>> {
    TOUCHED
        .iter()
        .map(|name| (*name, read(path, name)))
        .collect()
}

fn deleted(output: &MigrateOutput, keyspace: &str) -> usize {
    output.old_runs_deleted.get(keyspace).copied().unwrap_or(0)
}

#[tokio::test]
async fn deletes_old_families() {
    // An alpha.134 spec and launch take their family, local jobs and execution; the alias
    // stays with the tombstone. A current family, its job and the run crate stay, the node
    // lists and recovers jobs from what is left, and a second run changes nothing.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let kept_job = JobId::from_bytes([21u8; 16]);
    let kept_claim = key(KEPT, JobRecordKind::Claim, 21);
    write(
        &path,
        FAMILY_RECORD_KEYSPACE,
        vec![(&kept_claim, claim(KEPT, kept_job))],
    );
    let alias = [kept_job.to_bytes().as_slice(), &KEPT.to_bytes()].concat();
    write(&path, FAMILY_ALIAS_KEYSPACE, vec![(&alias, vec![1])]);
    store_job(&path, kept_job);
    let (logical, physical) = (JobId::from_bytes([5u8; 16]), JobId::from_bytes([22u8; 16]));
    let alias = [logical.to_bytes().as_slice(), &OLD.to_bytes()].concat();
    write(&path, FAMILY_ALIAS_KEYSPACE, vec![(&alias, vec![1])]);
    let kept = snapshot(&path);

    let execution = Ulid::from_bytes([23u8; 16]);
    let rows = [
        (
            key(OLD, JobRecordKind::Spec, 5),
            old_bytes(OldRecord::Spec(Box::new(old_spec()))),
        ),
        (
            key(OLD, JobRecordKind::Launch, 1),
            old_bytes(OldRecord::Launch(Box::new(old_launch(1)))),
        ),
        (key(OLD, JobRecordKind::Claim, 5), claim(OLD, logical)),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            receipt(physical, execution, [10u8; 32]),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let outbox = key(OLD, JobRecordKind::Claim, 5);
    write(&path, FAMILY_OUTBOX_KEYSPACE, vec![(&outbox, vec![1])]);
    let deadline = [7u64.to_be_bytes().as_slice(), &OLD.to_bytes()].concat();
    write(&path, WITNESS_DEADLINE_KEYSPACE, vec![(&deadline, vec![1])]);
    write(
        &path,
        JOB_RESERVATION_KEYSPACE,
        vec![(&execution.to_bytes(), vec![1])],
    );
    let written = RunCrateStatus::Written {
        resource: "crate".to_string(),
    };
    let crate_key = physical.to_bytes();
    let crates = vec![(&crate_key[..], written.to_bytes().unwrap())];
    write(&path, RUN_CRATE_KEYSPACE, crates);
    store_job(&path, logical);
    store_job(&path, physical);
    let run_crate = read(&path, RUN_CRATE_KEYSPACE);

    let output = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(
        (output.old_families_deleted, output.run_crates_kept),
        (1, 1)
    );
    assert_eq!(output.families_tombstoned, 1);
    assert_eq!(deleted(&output, FAMILY_RECORD_KEYSPACE), 4);
    assert_eq!(deleted(&output, FAMILY_ALIAS_KEYSPACE), 0);
    assert_eq!(deleted(&output, JOB_KEYSPACE), 2);
    assert_eq!(deleted(&output, JOB_RESERVATION_KEYSPACE), 1);
    assert_eq!(snapshot(&path), kept);
    assert_eq!(read(&path, RUN_CRATE_KEYSPACE), run_crate);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(
        (again.old_families_deleted, again.families_tombstoned),
        (0, 0)
    );
    assert!(again.old_runs_deleted.is_empty());
    assert_eq!(snapshot(&path), kept);

    let context = DriverContext {
        storage_handle: FjallStorage::open(path.to_str().unwrap()).unwrap(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let (jobs, _) = drive(ListJobsOperation::new(user(), None, 10, |_| true), &context)
        .await
        .unwrap();
    let listed: Vec<JobId> = jobs.iter().map(|job| job.job_id).collect();
    assert_eq!(listed, [kept_job]);
    let recovered = recover_stale_jobs(&JobsRuntime::new(), &context).await;
    assert_eq!(recovered, Ok(0), "startup recovery reads what is left");
}

#[test]
fn launches_never_alias() {
    // Launches cite their scheduler's realm config clock, so an alpha.134 launch no longer
    // reads as a current one, and a current launch no longer reads as alpha.134.
    let mut launch = old_launch(1);
    launch.inputs.clear();
    launch.plan_digest[0] = 0;
    let old = OldRecord::Launch(Box::new(launch));
    let bytes = postcard::to_allocvec(&old_envelope(old)).unwrap();
    assert!(super::exact::<JobRecordEnvelope>(&bytes).is_none());

    let launch = current_launch([0x99u8; 32], 1_730_000_000_000);
    assert!(super::exact::<(super::OldEnvelope, ())>(&launch).is_none());
}

#[test]
fn refuses_unreadable_specs() {
    // A spec row that reads in neither layout names no family, so the migration refuses
    // before any write, also on a second run.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let value = [[4u8; 32].as_slice(), &[0u8, 0xff, 0xff, 0xff]].concat();
    let row = key(OLD, JobRecordKind::Spec, 1);
    write(&path, FAMILY_RECORD_KEYSPACE, vec![(&row, value)]);
    let rows = read(&path, FAMILY_RECORD_KEYSPACE);
    for _ in 0..2 {
        let error = migrate_output(path.to_str().unwrap()).unwrap_err();
        let ExplorerError::Refused(text) = error else {
            panic!("the migration refuses: {error}");
        };
        let message = "1 job family specs or launches read in neither";
        assert!(text.starts_with(message), "{text}");
        assert!(text.contains("job_family_records: 1"), "{text}");
        assert_eq!(read(&path, FAMILY_RECORD_KEYSPACE), rows);
    }
}

#[test]
fn deletes_sessionless_families() {
    // A spec of layout 1 lacks the session and cannot be signed again: it takes its family, its
    // local jobs and its execution, and leaves the tombstone and the alias. A family without a
    // spec here stays, another execution job gains an empty session, and a rerun changes nothing.
    use aruna_core::keyspaces::FAMILY_TOMBSTONE_KEYSPACE;
    use aruna_core::structs::execution::job::local::job_record_key;
    use aruna_core::structs::execution::job::prune::FamilyTombstone;
    use aruna_core::structs::execution::job::record_keys::family_prefix;
    use aruna_core::structs::execution::job::record_rows::from_bytes;
    use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout_one(&path);
    // Layout 1 stored no session, the job record's last field.
    let store = |job_id: JobId| {
        let payload = JobPayload::Execution(execution());
        let record = JobRecord::new(
            job_id,
            payload,
            user(),
            secret().public(),
            1_000,
            1_000,
            None,
        );
        for (keyspace, key, value) in job_insert_entries(&record).unwrap() {
            let value = match keyspace == JOB_KEYSPACE {
                true => value[..value.len() - 1].to_vec(),
                false => value.to_vec(),
            };
            write(&path, keyspace, vec![(key.as_ref(), value)]);
        }
        record
    };
    let (logical, physical) = (JobId::from_bytes([5u8; 16]), JobId::from_bytes([22u8; 16]));
    let kept_job = JobId::from_bytes([21u8; 16]);
    let execution_id = Ulid::from_bytes([23u8; 16]);
    let spec_row = layout_one_spec(logical, None);
    let kept_claim = key(KEPT, JobRecordKind::Claim, 21);
    let rows = [
        (key(OLD, JobRecordKind::Spec, 5), spec_row),
        (key(OLD, JobRecordKind::Claim, 5), claim(OLD, logical)),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            receipt(physical, execution_id, [10u8; 32]),
        ),
        (kept_claim.clone(), claim(KEPT, kept_job)),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let alias = [logical.to_bytes().as_slice(), &OLD.to_bytes()].concat();
    write(&path, FAMILY_ALIAS_KEYSPACE, vec![(&alias, vec![1])]);
    write(
        &path,
        JOB_RESERVATION_KEYSPACE,
        vec![(&execution_id.to_bytes(), vec![1])],
    );
    store(logical);
    store(physical);
    let kept = store(kept_job);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(
        (output.old_families_deleted, output.families_tombstoned),
        (1, 1)
    );
    assert_eq!(deleted(&output, FAMILY_RECORD_KEYSPACE), 3);
    assert_eq!(deleted(&output, FAMILY_ALIAS_KEYSPACE), 0);
    assert_eq!(deleted(&output, JOB_KEYSPACE), 2);
    assert_eq!(deleted(&output, JOB_RESERVATION_KEYSPACE), 1);
    assert_eq!(
        (output.layout_before, output.layout_after),
        (Some(1), Some(LAYOUT_NUMBER))
    );
    let records = read(&path, FAMILY_RECORD_KEYSPACE);
    assert_eq!(records.into_keys().collect::<Vec<_>>(), [kept_claim]);
    let tombstones = read(&path, FAMILY_TOMBSTONE_KEYSPACE);
    let row = &tombstones[family_prefix(&OLD).as_ref()];
    let tombstone: FamilyTombstone = from_bytes(row).unwrap();
    assert_eq!(tombstone.created_by, Some(user()));
    assert_eq!(tombstone.aliases, [logical]);
    assert_eq!(read(&path, FAMILY_ALIAS_KEYSPACE).len(), 1);
    let jobs = read(&path, JOB_KEYSPACE);
    assert_eq!(jobs.len(), 1);
    let migrated = JobRecord::from_bytes(&jobs[job_record_key(kept_job).as_ref()]).unwrap();
    assert_eq!(migrated, kept);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!((again.old_families_deleted, again.jobs_rewritten), (0, 0));
    assert!(again.old_runs_deleted.is_empty());
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
    assert_eq!(read(&path, FAMILY_RECORD_KEYSPACE).len(), 1);
}

/// Marks the database at `path` with layout 1.
fn layout_one(path: &Path) {
    use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
    use aruna_core::structs::identity::node_layout::{LAYOUT_ROW, encode_layout};

    write(
        path,
        NODE_STATE_KEYSPACE,
        vec![(LAYOUT_ROW, encode_layout(1).to_vec())],
    );
}

/// The spec of job `job_id` of the old family as layout 1 stored it, without the session.
fn layout_one_spec(job_id: JobId, input_pages: Option<PageManifest>) -> Vec<u8> {
    use crate::migrate::first::tests::strip;
    use aruna_core::structs::execution::job::family::LogicalJobSpec;

    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1024,
        disk_bytes: 0,
        max_walltime_ms: 60_000,
        preemptible: false,
        gpus: 0,
    };
    let group_id = execution().group_id;
    let spec = LogicalJobSpec {
        submission_id: OLD.submission_id,
        job_id,
        origin_node_id: secret().public(),
        ingress_node_id: secret().public(),
        realm_id: REALM,
        group_id,
        created_by: user(),
        created_at_ms: 1_000,
        payload: execution(),
        request_digest: OLD.request_digest,
        spec_digest: [0u8; 32],
        resources,
        retention_ms: 60_000,
        retry: JobRetryPolicy {
            launches_per_witness: 1,
        },
        admission: JobAdmissionRecord {
            submission_id: OLD.submission_id,
            request_digest: OLD.request_digest,
            job_id,
            group_id,
            admitting_node_id: secret().public(),
            membership_generation: 1,
            resources,
            admitted_at_ms: 1_000,
        },
        captured_inputs: Vec::new(),
        input_pages,
        output_policies: Vec::new(),
        placement: PlacementRef::NIL,
        session: None,
    }
    .store_digest()
    .unwrap();
    let sessionless = postcard::to_allocvec(&spec).unwrap();
    strip(
        &signed(JobFamilyRecord::Spec(Box::new(spec))),
        &sessionless,
        1,
    )
}

/// A spec page of one granted input as layout 1 stored it, before the session of the grant, and
/// the digest of those bytes.
fn granted_page(index: u32, next: Option<[u8; 32]>) -> (Vec<u8>, [u8; 32]) {
    use crate::migrate::first::tests::strip;
    use aruna_core::structs::execution::job::input::{
        CapturedInput, InputContent, InputMode, InputSelection, InputSource,
    };
    use aruna_core::structs::execution::job::pages::{InputPage, PageEntries, encoded_digest};
    use aruna_core::structs::storage::read_grant::{GrantScope, READ_OPERATION, ReadGrant};
    use aruna_core::structs::storage::replication::VersionedObjectArn;

    let holder = iroh::SecretKey::from_bytes(&[9u8; 32]);
    let version = Ulid::from_parts(u64::from(index), 1);
    let key = format!("inputs/{index}.csv");
    let grant = ReadGrant {
        realm_id: REALM,
        issuer: holder.public(),
        submission_id: OLD.submission_id,
        user_id: user(),
        restrictions: None,
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id: REALM,
            node_id: holder.public(),
            bucket: "data".to_string(),
            key: key.clone(),
            version,
        }),
        operations: vec![READ_OPERATION.to_string()],
        expires_at: 99,
        session: None,
    };
    let input = CapturedInput {
        destination_key: key.clone(),
        source_node_id: holder.public(),
        version_id: version,
        content: InputContent::Blake3([7u8; 32]),
        bytes: 42,
        policies: Vec::new(),
        source_group_id: execution().group_id,
        public: false,
        link: None,
        source_pin: None,
        served_by: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: Some(grant.clone().sign(&holder).unwrap()),
    };
    let selection = InputSelection {
        source: InputSource::S3 {
            bucket: "data".to_string(),
            key: key.clone(),
            version_id: Some(version.to_string()),
        },
        source_node_id: Some(holder.public()),
        dest_key: key,
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let page = InputPage {
        index,
        entries: PageEntries::Spec(vec![(selection, input)]),
        next,
    };
    let current = postcard::to_allocvec(&page).unwrap();
    let bytes = strip(&current, &postcard::to_allocvec(&grant).unwrap(), 1);
    let digest = encoded_digest(&bytes);
    (bytes, digest)
}

#[test]
fn deletes_granted_pages() {
    // Layout 1 pages hold read grants without the session, which this release cannot read. The
    // removed family's chain goes with it, and so does a layout 1 page no family here names, as
    // an ingress keeps one. A current page stays, and a page of no known shape is only noted.
    use aruna_core::keyspaces::INPUT_PAGE_KEYSPACE;
    use aruna_core::structs::execution::job::pages::{InputPage, PageEntries};
    use aruna_ops_work::jobs::records::pages::page_key;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout_one(&path);
    let (tail, tail_digest) = granted_page(1, None);
    let (head, head_digest) = granted_page(0, Some(tail_digest));
    let manifest = PageManifest {
        count: 2,
        pages: 2,
        first: head_digest,
    };
    let spec = layout_one_spec(JobId::from_bytes([5u8; 16]), Some(manifest));
    let spec_key = key(OLD, JobRecordKind::Spec, 5);
    write(&path, FAMILY_RECORD_KEYSPACE, vec![(&spec_key, spec)]);
    let (sent, sent_digest) = granted_page(3, None);
    let launch = InputPage {
        index: 0,
        entries: PageEntries::Launch(Vec::new()),
        next: None,
    };
    let current = postcard::to_allocvec(&launch).unwrap();
    let current_key = page_key(&KEPT.submission_id, &launch.digest().unwrap()).to_vec();
    let broken_key = page_key(&KEPT.submission_id, &[0xee; 32]).to_vec();
    let pages = [
        (page_key(&OLD.submission_id, &head_digest).to_vec(), head),
        (page_key(&OLD.submission_id, &tail_digest).to_vec(), tail),
        (page_key(&KEPT.submission_id, &sent_digest).to_vec(), sent),
        (current_key.clone(), current.clone()),
        (broken_key.clone(), vec![0xff; 3]),
    ];
    let pages = pages
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, INPUT_PAGE_KEYSPACE, pages.collect());

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.old_families_deleted, 1);
    assert_eq!(deleted(&output, INPUT_PAGE_KEYSPACE), 3);
    assert_eq!(output.unknown_rows.len(), 1, "{:?}", output.unknown_rows);
    assert_eq!(
        output.layout_after,
        Some(1),
        "an unknown page keeps the old number"
    );
    let left = BTreeMap::from([(current_key, current), (broken_key, vec![0xff; 3])]);
    assert_eq!(read(&path, INPUT_PAGE_KEYSPACE), left);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.old_runs_deleted.is_empty());
    assert_eq!(read(&path, INPUT_PAGE_KEYSPACE), left);
}

#[test]
fn notes_longer_pages() {
    // A page with one byte more than its shape is noted and kept, current or layout 1, under the
    // digest of its bytes without that byte (the digest check) and of all its bytes (the decoder).
    use aruna_core::keyspaces::INPUT_PAGE_KEYSPACE;
    use aruna_core::structs::execution::job::pages::{InputPage, PageEntries, encoded_digest};
    use aruna_ops_work::jobs::records::pages::page_key;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout_one(&path);
    let launch = InputPage {
        index: 0,
        entries: PageEntries::Launch(Vec::new()),
        next: None,
    };
    let current = postcard::to_allocvec(&launch).unwrap();
    let (old, old_digest) = granted_page(3, None);
    let key_of = |digest: &[u8; 32]| page_key(&KEPT.submission_id, digest).to_vec();
    let mut left = BTreeMap::new();
    for (bytes, digest) in [(current, launch.digest().unwrap()), (old, old_digest)] {
        // An option tag no shape accepts, so the extra byte never reads as a field.
        let longer = [bytes, vec![0xff]].concat();
        let whole = key_of(&encoded_digest(&longer));
        left.insert(key_of(&digest), longer.clone());
        left.insert(whole, longer);
    }
    let pages = left
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, INPUT_PAGE_KEYSPACE, pages.collect());

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.unknown_rows.len(), 4, "{:?}", output.unknown_rows);
    assert_eq!(output.layout_after, Some(1));
    assert_eq!(read(&path, INPUT_PAGE_KEYSPACE), left);
}

#[test]
fn refuses_broken_siblings() {
    // A row of a removed family is deleted only once it reads in a known shape. A truncated
    // claim beside a layout 1 spec stops the run before any write, also on a second run.
    use aruna_core::keyspaces::NODE_STATE_KEYSPACE;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout_one(&path);
    let logical = JobId::from_bytes([5u8; 16]);
    let claimed = claim(OLD, logical);
    let rows = [
        (
            key(OLD, JobRecordKind::Spec, 5),
            layout_one_spec(logical, None),
        ),
        (
            key(OLD, JobRecordKind::Claim, 5),
            claimed[..claimed.len() - 4].to_vec(),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let records = read(&path, FAMILY_RECORD_KEYSPACE);
    let state = read(&path, NODE_STATE_KEYSPACE);
    for _ in 0..2 {
        let error = migrate_output(path.to_str().unwrap()).unwrap_err();
        let ExplorerError::Decode(text) = error else {
            panic!("the migration stops: {error}");
        };
        assert!(text.ends_with("matches no known shape"), "{text}");
        assert_eq!(read(&path, FAMILY_RECORD_KEYSPACE), records);
        assert_eq!(
            read(&path, NODE_STATE_KEYSPACE),
            state,
            "the layout number stays"
        );
    }
}

#[test]
fn deletes_stale_dedup() {
    // An unfinished run crate job of a removed run still holds its dedup row, which goes with the
    // job. The dedup row of a job that stays is kept.
    use aruna_core::keyspaces::DEDUP_INDEX_KEYSPACE;
    use aruna_core::structs::execution::job::rows::dedup_index_key;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout_one(&path);
    let (logical, physical) = (JobId::from_bytes([5u8; 16]), JobId::from_bytes([22u8; 16]));
    let rows = [
        (
            key(OLD, JobRecordKind::Spec, 5),
            layout_one_spec(logical, None),
        ),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            receipt(physical, Ulid::from_bytes([23u8; 16]), [10u8; 32]),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let child = |job: u8, for_job: JobId, dedup: &[u8]| {
        let payload = JobPayload::WriteRunCrate { for_job };
        let job_id = JobId::from_bytes([job; 16]);
        let node = secret().public();
        let dedup = Some(dedup.to_vec());
        JobRecord::new(job_id, payload, user(), node, 1_000, 1_000, dedup)
    };
    let removed = child(40, physical, b"internal/run-crate/removed");
    let other = JobId::from_bytes([42u8; 16]);
    let kept = child(41, other, b"internal/run-crate/kept");
    for record in [&removed, &kept] {
        for (keyspace, key, value) in job_insert_entries(record).unwrap() {
            write(&path, keyspace, vec![(key.as_ref(), value.to_vec())]);
        }
    }

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(deleted(&output, JOB_KEYSPACE), 1);
    assert_eq!(deleted(&output, DEDUP_INDEX_KEYSPACE), 1);
    let kept_key = dedup_index_key(user(), b"internal/run-crate/kept").to_vec();
    let dedup = read(&path, DEDUP_INDEX_KEYSPACE);
    assert_eq!(dedup.into_keys().collect::<Vec<_>>(), [kept_key]);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.old_runs_deleted.is_empty());
}

/// An attempt of `kind` through backend `lab` at epoch 1.
fn intent(kind: &str) -> AttemptIntent {
    AttemptIntent {
        attempt_no: 1,
        external_name: format!("{kind}-attempt"),
        executor_kind: kind.to_string(),
        pinned_image: "alpine@sha256:digest".to_string(),
        attempt_epoch: 1,
        backend: "lab".to_string(),
        config_generation: 0,
        home_digest: [0u8; 32],
    }
}

/// Stores `record` with its index rows as layout 1 stored it, without the session.
fn store_sessionless(path: &Path, record: &JobRecord) {
    for (keyspace, key, value) in job_insert_entries(record).unwrap() {
        let value = match keyspace == JOB_KEYSPACE {
            true => value[..value.len() - 1].to_vec(),
            false => value.to_vec(),
        };
        write(path, keyspace, vec![(key.as_ref(), value)]);
    }
}

/// The old family of layout 1 with a claim of its logical job and a receipt of its physical
/// job, which is in `state` with a Slurm attempt, and a cleanup of the logical job's Docker
/// attempt, if `owed`, still to run. Returns the logical and the physical job.
fn attempt_family(path: &Path, state: JobState, owed: bool) -> (JobId, JobId) {
    let (logical, physical) = (JobId::from_bytes([5u8; 16]), JobId::from_bytes([22u8; 16]));
    layout_one(path);
    let rows = [
        (
            key(OLD, JobRecordKind::Spec, 5),
            layout_one_spec(logical, None),
        ),
        (key(OLD, JobRecordKind::Claim, 5), claim(OLD, logical)),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            receipt(physical, Ulid::from_bytes([23u8; 16]), [10u8; 32]),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let node = secret().public();
    let payload = JobPayload::Execution(execution());
    let mut record = JobRecord::new(physical, payload, user(), node, 1_000, 1_000, None);
    (record.state, record.attempt_intent) = (state, Some(intent("slurm")));
    store_sessionless(path, &record);
    let cleanup = JobPayload::TerminalCleanup {
        for_job: logical,
        attempt: owed.then(|| intent("docker")),
        access_key: "workspace-key".to_string(),
    };
    let cleanup_id = cleanup_job_id(logical);
    let record = JobRecord::new(cleanup_id, cleanup, user(), node, 1_000, 1_000, None);
    store_sessionless(path, &record);
    (logical, physical)
}

#[test]
fn refuses_left_attempts() {
    // A running attempt on an outside executor and a cleanup still owed of a removed family stop
    // the run before it changes anything, also no empty keyspace; the refusal lists both.
    use crate::migrate::first::migrate_checked;
    use crate::migrate::first::node_layout::tests::keyspace_names;
    use aruna_core::keyspaces::NODE_STATE_KEYSPACE;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (logical, physical) = attempt_family(&path, JobState::Running, true);
    let before = snapshot(&path);
    let records = read(&path, FAMILY_RECORD_KEYSPACE);
    let state = read(&path, NODE_STATE_KEYSPACE);
    let names = keyspace_names(&path);

    let error = migrate_checked(path.to_str().unwrap()).unwrap_err();

    assert_eq!(keyspace_names(&path), names);

    let ExplorerError::Refused(text) = error else {
        panic!("the migration refuses: {error}");
    };
    let running = format!(
        "job {physical} (running), submitted as job {logical}: slurm executor of backend lab, \
         handle slurm-attempt, attempt epoch 1, Slurm job name slurm-attempt-e1, workspace \
         attempts/slurm-attempt/workspace and staging folders \
         attempts/slurm-attempt.<generation>.tmp below the backend's state root"
    );
    let owed = format!(
        "job {logical} (cleanup owed): docker executor of backend lab, handle docker-attempt, \
         attempt epoch 1\n"
    );
    assert!(
        text.starts_with("2 job attempts on outside executors"),
        "{text}"
    );
    assert!(text.contains(&running) && text.contains(&owed), "{text}");
    assert!(text.contains("--abandon-attempts"), "{text}");
    assert_eq!(snapshot(&path), before);
    assert_eq!(read(&path, FAMILY_RECORD_KEYSPACE), records);
    assert_eq!(read(&path, NODE_STATE_KEYSPACE), state);
}

#[test]
fn abandons_left_attempts() {
    // With the switch the run goes on as before and lists the attempts it left behind.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    attempt_family(&path, JobState::Running, true);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.abandoned_attempts.len(), 2);
    assert_eq!(output.old_families_deleted, 1);
    assert_eq!(deleted(&output, JOB_KEYSPACE), 2);
    assert!(read(&path, JOB_KEYSPACE).is_empty());
}

#[test]
fn passes_finished_attempts() {
    // A finished attempt and a cleanup that owes no outside executor anything leave nothing
    // behind, so the run goes on without the switch.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    attempt_family(&path, JobState::Succeeded, false);

    let output = migrate_checked(path.to_str().unwrap()).unwrap();

    assert!(output.abandoned_attempts.is_empty());
    assert_eq!(output.old_families_deleted, 1);
    assert!(read(&path, JOB_KEYSPACE).is_empty());
}

/// Stores the cleanup in `state` that the settled job `physical` owes for its attempt of `kind`.
fn store_cleanup(path: &Path, physical: JobId, state: JobState, kind: &str) {
    let cleanup = JobPayload::TerminalCleanup {
        for_job: physical,
        attempt: Some(intent(kind)),
        access_key: "workspace-key".to_string(),
    };
    let node = secret().public();
    let id = cleanup_job_id(physical);
    let mut record = JobRecord::new(id, cleanup, user(), node, 1_000, 1_000, None);
    record.state = state;
    store_sessionless(path, &record);
}

/// The old family of [`attempt_family`] with a failed execution whose cleanup of its Slurm attempt
/// failed too, as when the executor refused the removal. Returns the logical and physical job.
fn failed_cleanup(path: &Path) -> (JobId, JobId) {
    let (logical, physical) = attempt_family(path, JobState::Failed, false);
    store_cleanup(path, physical, JobState::Failed, "slurm");
    (logical, physical)
}

#[test]
fn refuses_failed_cleanup() {
    // A failed cleanup is not run again, so its attempt stops the run like a running one, even
    // though its execution and the cleanup job both ended.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (logical, physical) = failed_cleanup(&path);
    let before = snapshot(&path);

    let error = migrate_checked(path.to_str().unwrap()).unwrap_err();

    let ExplorerError::Refused(text) = error else {
        panic!("the migration refuses: {error}");
    };
    let failed = format!(
        "job {physical} (cleanup failed), submitted as job {logical}: slurm executor of backend \
         lab, handle slurm-attempt, attempt epoch 1, Slurm job name slurm-attempt-e1"
    );
    assert!(text.starts_with("1 job attempts"), "{text}");
    assert!(text.contains(&failed), "{text}");
    assert_eq!(snapshot(&path), before);
}

#[test]
fn abandons_failed_cleanup() {
    // With the switch the run deletes the family with both jobs and lists the attempt.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    failed_cleanup(&path);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.abandoned_attempts.len(), 1);
    assert_eq!(output.old_families_deleted, 1);
    assert!(read(&path, JOB_KEYSPACE).is_empty());
}

/// Stores the tombstone of the attempt of `physical` at epoch 1 in its attempt control row.
fn store_tombstone(path: &Path, physical: JobId) {
    use aruna_core::keyspaces::ATTEMPT_CONTROL_KEYSPACE;
    use aruna_core::structs::execution::job::local::{AttemptControl, attempt_control_key};

    let control = AttemptControl {
        attempt_epoch: 1,
        execution_id: Ulid::from_bytes([23u8; 16]),
        controller_generation: 2,
        bound_token: None,
        tombstone_ref: Some("attempt-tombstone".to_string()),
        output_commits: Vec::new(),
        output_record: None,
    };
    let key = attempt_control_key(physical, 1);
    let rows = vec![(key.as_slice(), control.to_bytes().unwrap())];
    write(path, ATTEMPT_CONTROL_KEYSPACE, rows);
}

#[test]
fn passes_tombstoned_cleanup() {
    // A Docker tombstone is stored only after the container was removed, so a failed cleanup
    // beside it leaves nothing behind and the run goes on without the switch.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    tombstoned_cleanup(&path, "docker", JobState::Failed);

    let output = migrate_checked(path.to_str().unwrap()).unwrap();

    assert!(output.abandoned_attempts.is_empty());
    assert_eq!(output.old_families_deleted, 1);
}

#[test]
fn refuses_staged_attempts() {
    // An Apptainer or Slurm tombstone removes the attempt folder but not the staging folders of
    // a start that failed, so a failed cleanup beside it still stops the run.
    use crate::migrate::first::migrate_checked;

    for kind in ["apptainer", "slurm"] {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let (_, physical) = tombstoned_cleanup(&path, kind, JobState::Failed);
        let before = snapshot(&path);

        let error = migrate_checked(path.to_str().unwrap()).unwrap_err();

        let ExplorerError::Refused(text) = error else {
            panic!("the migration refuses: {error}");
        };
        let head = format!("job {physical} (cleanup failed)");
        let staging = format!("staging folders attempts/{kind}-attempt.<generation>.tmp");
        assert!(text.contains(&head), "{text}");
        assert!(text.contains(&staging), "{text}");
        assert_eq!(snapshot(&path), before);
    }
}

#[test]
fn abandons_staged_attempts() {
    // With the switch the run goes on and lists the attempt with its staging folders.
    for kind in ["apptainer", "slurm"] {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let (_, physical) = tombstoned_cleanup(&path, kind, JobState::Failed);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        let [line] = output.abandoned_attempts.as_slice() else {
            panic!("one attempt is listed: {:?}", output.abandoned_attempts);
        };
        let head = format!("job {physical} (cleanup failed)");
        assert!(line.starts_with(&head), "{line}");
        assert!(line.contains(".<generation>.tmp"), "{line}");
        assert_eq!(output.old_families_deleted, 1);
    }
}

/// The old family of [`attempt_family`] with an execution that spent its local attempts on its
/// Slurm attempt, and the cleanup in `cleanup` that the exhaustion queued. Returns both jobs.
fn exhausted(path: &Path, cleanup: JobState) -> (JobId, JobId) {
    let (logical, physical) = attempt_family(path, JobState::Indeterminate, false);
    let payload = JobPayload::Execution(execution());
    let node = secret().public();
    let mut record = JobRecord::new(physical, payload, user(), node, 1_000, 1_000, None);
    (record.state, record.attempt_intent) = (JobState::Indeterminate, Some(intent("slurm")));
    record.locally_exhausted = true;
    store_sessionless(path, &record);
    store_cleanup(path, physical, cleanup, "slurm");
    (logical, physical)
}

#[test]
fn refuses_exhausted_attempt() {
    // An execution that spent its local attempts is settled: its pending cleanup stops the run,
    // and the attempt is listed once, not again for the execution.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (logical, physical) = exhausted(&path, JobState::Queued);

    let error = migrate_checked(path.to_str().unwrap()).unwrap_err();

    let ExplorerError::Refused(text) = error else {
        panic!("the migration refuses: {error}");
    };
    assert!(text.starts_with("1 job attempts"), "{text}");
    let owed = format!("job {physical} (cleanup owed), submitted as job {logical}: slurm");
    assert!(text.contains(&owed), "{text}");
}

#[test]
fn passes_cleaned_attempt() {
    // Once the cleanup of an exhausted execution succeeded, nothing is left behind, so the run
    // goes on without the switch.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    exhausted(&path, JobState::Succeeded);

    let output = migrate_checked(path.to_str().unwrap()).unwrap();

    assert!(output.abandoned_attempts.is_empty());
    assert_eq!(output.old_families_deleted, 1);
    assert!(read(&path, JOB_KEYSPACE).is_empty());
}

/// The old family of [`attempt_family`] whose execution failed for good on a `kind` executor:
/// submission recovery recorded the attempt's tombstone and settled it, and its cleanup is in
/// the state `cleanup`.
fn tombstoned_cleanup(path: &Path, kind: &str, cleanup: JobState) -> (JobId, JobId) {
    let (logical, physical) = attempt_family(path, JobState::Failed, false);
    let payload = JobPayload::Execution(execution());
    let node = secret().public();
    let mut record = JobRecord::new(physical, payload, user(), node, 1_000, 1_000, None);
    (record.state, record.attempt_intent) = (JobState::Failed, Some(intent(kind)));
    store_sessionless(path, &record);
    store_tombstone(path, physical);
    store_cleanup(path, physical, cleanup, kind);
    (logical, physical)
}

#[test]
fn refuses_kubernetes_cleanup() {
    // A Kubernetes tombstone only marks the Job, so the queued cleanup still owes the Job and its
    // volume claim: the attempt stops the run without the switch.
    use crate::migrate::first::migrate_checked;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (logical, physical) = tombstoned_cleanup(&path, "kubernetes", JobState::Queued);
    let before = snapshot(&path);

    let error = migrate_checked(path.to_str().unwrap()).unwrap_err();

    let ExplorerError::Refused(text) = error else {
        panic!("the migration refuses: {error}");
    };
    let owed = format!(
        "job {physical} (cleanup owed), submitted as job {logical}: kubernetes executor of \
         backend lab, handle kubernetes-attempt, attempt epoch 1\n"
    );
    assert!(text.starts_with("1 job attempts"), "{text}");
    assert!(text.contains(&owed), "{text}");
    assert_eq!(snapshot(&path), before);
}

#[test]
fn abandons_kubernetes_cleanup() {
    // With the switch the run deletes the family with both jobs and lists the attempt.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (_, physical) = tombstoned_cleanup(&path, "kubernetes", JobState::Queued);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    let [line] = output.abandoned_attempts.as_slice() else {
        panic!("one attempt is listed: {:?}", output.abandoned_attempts);
    };
    let head = format!("job {physical} (cleanup owed)");
    assert!(line.starts_with(&head), "{line}");
    assert!(line.contains("kubernetes executor"), "{line}");
    assert_eq!(output.old_families_deleted, 1);
    assert!(read(&path, JOB_KEYSPACE).is_empty());
}
