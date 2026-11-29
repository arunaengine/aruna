//! The job, attempt and results the workflow operation tests share.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::compute::effect::{BackendFacts, ComputeAnswer};
use aruna_core::compute::identity::home_digest;
use aruna_core::compute::quota::JobReservationRecord;
use aruna_core::compute::{
    ArtifactEvidence, AttemptPhase, AttemptRef, AttemptStatus, ExecutorKind, FenceContext, NOBODY,
    ReconcileEvidence, StagingMode,
};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEvent, JobStops};
use aruna_core::structs::execution::job::family::EffectiveResources;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{
    AttemptControl, AttemptIntent, JobClaim, JobRecord,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::attempt::{AttemptScope, RunWiring};
use super::prepare::PreparedTask;

pub(super) const EPOCH: u64 = 3;
pub(super) const BUCKET: &str = "work";
pub(super) const PINNED: &str = "alpine@sha256:1";

/// A bucket of the test group with no routing, placement or distribution.
pub(super) fn bucket_info() -> aruna_core::structs::storage::blob::BucketInfo {
    aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_bytes([3u8; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    }
}

pub(super) fn job() -> JobId {
    JobId::from_bytes([1; 16])
}

pub(crate) fn token() -> Ulid {
    Ulid::from_bytes([2; 16])
}

pub(super) fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[4; 32]).public()
}

pub(super) fn realm() -> RealmId {
    RealmId([1; 32])
}

pub(super) fn group_spec(group_id: Ulid) -> ExecutionSpec {
    ExecutionSpec { group_id, ..spec() }
}

pub(crate) fn spec() -> ExecutionSpec {
    ExecutionSpec {
        group_id: Ulid::from_bytes([3; 16]),
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    }
}

pub(super) fn record() -> JobRecord {
    let user = UserId::local(Ulid::from_bytes([5; 16]), realm());
    let payload = JobPayload::Execution(spec());
    JobRecord::new(job(), payload, user, node(), 1, 1, None)
}

pub(crate) fn claimed() -> JobRecord {
    let mut job = record();
    job.claim = Some(JobClaim {
        holder_node_id: node(),
        claim_token: token(),
        lease_expires_ms: 1,
    });
    job
}

pub(super) fn artifact(exact_identity: bool) -> ReconcileEvidence {
    ReconcileEvidence::Unadoptable(ArtifactEvidence {
        artifact_kind: "helper".to_string(),
        backend_ref: None,
        observed_epoch: Some(EPOCH),
        observed_generation: Some(1),
        exact_identity,
        multiple: false,
        foreign: false,
    })
}

pub(super) fn prepared() -> PreparedTask {
    PreparedTask {
        inputs: Vec::new(),
        mounts: Vec::new(),
        secrets: BTreeMap::new(),
        vault_env: BTreeMap::new(),
        staging: StagingMode::Files,
        workspace: None,
        nfs_mounts: Default::default(),
    }
}

pub(super) fn intent() -> AttemptIntent {
    AttemptIntent {
        attempt_no: 1,
        external_name: "attempt".to_string(),
        executor_kind: "docker".to_string(),
        pinned_image: PINNED.to_string(),
        attempt_epoch: EPOCH,
        backend: "docker".to_string(),
        config_generation: 0,
        home_digest: home_digest("docker", None),
    }
}

pub(super) fn facts() -> BackendFacts {
    BackendFacts {
        name: "docker".to_string(),
        kind: ExecutorKind::Docker,
        home_digest: home_digest("docker", None),
        config_digest: [0; 32],
        s3_mount: false,
        session: false,
        local_site: false,
        worker_location: None,
        run_as: NOBODY,
        nfs_share: None,
    }
}

pub(super) fn fence() -> FenceContext {
    FenceContext {
        attempt: AttemptRef::new(job().to_string(), 1),
        attempt_epoch: EPOCH,
        controller_generation: 1,
    }
}

pub(super) fn scope_of(spec: ExecutionSpec) -> Arc<AttemptScope> {
    Arc::new(AttemptScope {
        job_id: job(),
        token: token(),
        backend: "docker".to_string(),
        fence: fence(),
        spec: Arc::new(spec),
        bucket: BUCKET.to_string(),
        run_as: NOBODY,
        wiring: RunWiring {
            serving: Some((node(), realm())),
            routing: NodeRouting::default(),
            encryption_key: None,
        },
    })
}

/// The test spec as an ingest into table `lab.runs` of bucket `tables`.
pub(crate) fn table_spec() -> ExecutionSpec {
    use aruna_core::structs::storage::table_job::{TableJob, TableJobKind};
    let job = TableJob {
        kind: TableJobKind::Ingest,
        bucket: "tables".to_string(),
        incarnation: 1,
        namespace: "lab".to_string(),
        table: "runs".to_string(),
        table_uuid: "0198a5b2-7c1e-7000-8000-000000000001".to_string(),
        base_snapshot_id: None,
        replaced: Vec::new(),
        workspace: BUCKET.to_string(),
        prefix: "jobs/q/".to_string(),
        auth: aruna_core::structs::identity::auth::AuthContext::new(record().created_by, realm()),
        grant: aruna_core::structs::storage::backend_import::TokenGrant {
            token_hash: "hash".to_string(),
            issuer: realm(),
            issued_at_secs: 0,
            expires_at_secs: u64::MAX,
            via: None,
        },
    };
    let mut spec = spec();
    spec.table_job = Some(job);
    spec
}

/// The reservation of the test job's receipted execution at `subject_generation`.
pub(super) fn reservation(subject_generation: u64) -> JobReservationRecord {
    JobReservationRecord {
        execution_id: control().execution_id,
        job_id: job(),
        logical_job_id: job(),
        resources: EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1,
            disk_bytes: 0,
            max_walltime_ms: 1,
            preemptible: false,
            gpus: 0,
        },
        created_at_ms: 1,
        subject_generation,
        subject_digest: [4; 32],
        backend: "docker".to_string(),
        config_generation: 1,
        config_digest: [0; 32],
        config_clock: Default::default(),
    }
}

pub(super) fn scope() -> Arc<AttemptScope> {
    scope_of(spec())
}

pub(super) fn status(phase: AttemptPhase) -> AttemptStatus {
    AttemptStatus {
        phase,
        backend_ref: "attempt".to_string(),
        started_at_ms: None,
        finished_at_ms: None,
        detail: None,
    }
}

pub(super) fn control() -> AttemptControl {
    AttemptControl {
        attempt_epoch: EPOCH,
        execution_id: Ulid::from_bytes([6; 16]),
        controller_generation: 1,
        bound_token: Some(token()),
        tombstone_ref: None,
        output_commits: Vec::new(),
        output_record: None,
    }
}

pub(crate) fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

pub(crate) fn compute(answer: ComputeAnswer) -> IoResult {
    IoResult::Event(Box::new(Event::Compute(Box::new(answer))))
}

pub(super) fn stops(cancelled: bool) -> IoResult {
    let stops = JobStops {
        cancelled,
        shutdown: false,
    };
    IoResult::Event(Box::new(Event::Job(JobEvent::Stops(stops))))
}

pub(super) fn is_child<T, E>(next: &Result<Next<T>, E>) -> bool {
    matches!(next, Ok(Next::Call(IoCall::Child(_))))
}

/// A stored commit receipt row of the test table job, which decodes.
pub(crate) fn receipt_row() -> aruna_core::types::Value {
    use aruna_core::structs::storage::table_job::TableReceipt;
    let receipt = TableReceipt {
        attempt: 1,
        bucket: "tables".into(),
        incarnation: 7,
        namespace: "lab".into(),
        table: "runs".into(),
        table_uuid: "0198a5b2-7c1e-7000-8000-000000000001".into(),
        metadata_location: "s3://tables/_tables/lab/runs/x/metadata/1.json".into(),
        snapshot_id: 42,
        output_summary: "1 file".into(),
    };
    let row = [
        receipt.to_bytes().unwrap(),
        Ulid::from_parts(9, 9).to_bytes().to_vec(),
    ];
    aruna_core::types::Value::from(row.concat())
}
