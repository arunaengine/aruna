//! Tests which stored job families of a group keep it from being deleted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::SystemTime;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::ExecutionTargetId;
use aruna_core::keyspaces::FAMILY_RECORD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    CancelAuthority, EffectiveResources, ExecutionReceipt, ExecutionStop, ExecutionUpdate,
    JobAdmissionRecord, JobCancelRecord, JobFamilyRecord, JobRecordEnvelope, JobRetryPolicy,
    LaunchIntent, LogicalJobSpec, PhysicalExecutionState, StopEvidence, SubmissionId,
};
use aruna_core::structs::execution::job::identity::{JobId, RETENTION_MS};
use aruna_core::structs::execution::job::input::ExecutionSpec;
use aruna_core::structs::execution::job::record_keys::record_key;
use aruna_core::structs::execution::job::record_rows::to_bytes;
use aruna_core::structs::identity::group_delete::GroupDeletionError;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::{FIRST_GRANTABLE_HANDLE, PlacementRef};
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::check::CheckOperation;
use super::tests::empty;
use crate::testing::node;

const REALM: RealmId = RealmId([8; 32]);

fn mine() -> GroupId {
    Ulid::from_bytes([4; 16])
}

fn job_id() -> JobId {
    let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap();
    JobId::from_parts(1_000, handle, BucketId::new(0).unwrap(), 0).unwrap()
}

fn target() -> ExecutionTargetId {
    ExecutionTargetId {
        node_id: node(1),
        backend: "docker".into(),
        executor_kind: "docker".into(),
    }
}

fn placement() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_bytes([9; 16]),
        shard: 5,
    }
}

fn spec(family: u8, group_id: GroupId) -> JobFamilyRecord {
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1,
        disk_bytes: 1,
        max_walltime_ms: 1,
        preemptible: false,
        gpus: 0,
    };
    let submission_id = SubmissionId([family; 32]);
    let spec = LogicalJobSpec {
        submission_id,
        job_id: job_id(),
        origin_node_id: node(1),
        ingress_node_id: node(1),
        realm_id: REALM,
        group_id,
        created_by: UserId::new(Ulid::from_bytes([2; 16]), REALM),
        created_at_ms: 1,
        retention_ms: RETENTION_MS,
        payload: ExecutionSpec {
            group_id,
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine".into(),
            entrypoint: None,
            command: Vec::new(),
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
        },
        request_digest: [1; 32],
        spec_digest: [0; 32],
        resources,
        retry: JobRetryPolicy {
            launches_per_witness: 3,
        },
        admission: JobAdmissionRecord {
            submission_id,
            request_digest: [1; 32],
            job_id: job_id(),
            group_id,
            admitting_node_id: node(1),
            membership_generation: 1,
            resources,
            admitted_at_ms: 1,
        },
        captured_inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        placement: placement(),
        session: None,
    };
    JobFamilyRecord::Spec(Box::new(spec))
}

fn launch(family: u8, attempt: u8) -> JobFamilyRecord {
    JobFamilyRecord::Launch(Box::new(LaunchIntent {
        launch_id: Ulid::from_bytes([attempt; 16]),
        submission_id: SubmissionId([family; 32]),
        request_digest: [1; 32],
        job_id: job_id(),
        scheduler_node_id: node(1),
        scheduler_seq: u32::from(attempt),
        witness_placement: placement(),
        holder_generation: 1,
        target: target(),
        inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        plan_digest: [0; 32],
        spec_digest: [0; 32],
        created_at_ms: 1,
        config_clock: Default::default(),
    }))
}

fn receipt(family: u8, attempt: u8) -> JobFamilyRecord {
    JobFamilyRecord::Receipt(Box::new(ExecutionReceipt {
        execution_id: Ulid::from_bytes([attempt; 16]),
        physical_job_id: job_id(),
        launch_id: Ulid::from_bytes([attempt; 16]),
        launch_digest: [0; 32],
        submission_id: SubmissionId([family; 32]),
        request_digest: [1; 32],
        job_id: job_id(),
        executor_node_id: node(1),
        target: target(),
        spec_digest: [0; 32],
        membership_generation: 1,
        subject_generation: 1,
        subject_digest: [0; 32],
        accepted_at_ms: 1,
        config_clock: Default::default(),
        config_generation: 0,
        config_digest: [0; 32],
    }))
}

fn update(family: u8, state: PhysicalExecutionState) -> JobFamilyRecord {
    JobFamilyRecord::Update(Box::new(ExecutionUpdate {
        execution_id: Ulid::from_bytes([1; 16]),
        submission_id: SubmissionId([family; 32]),
        request_digest: [1; 32],
        executor_node_id: node(1),
        sequence: 0,
        previous_digest: [0; 32],
        state,
        observed_at_ms: 1,
        result: None,
    }))
}

fn stop(family: u8) -> JobFamilyRecord {
    JobFamilyRecord::Stop(Box::new(ExecutionStop {
        execution_id: Ulid::from_bytes([1; 16]),
        submission_id: SubmissionId([family; 32]),
        request_digest: [1; 32],
        executor_node_id: node(1),
        receipt_digest: [0; 32],
        update_sequence: 0,
        update_digest: [0; 32],
        output_digest: None,
        evidence: StopEvidence::Tombstoned,
        stopped_at_ms: 1,
    }))
}

fn cancel(family: u8) -> JobFamilyRecord {
    JobFamilyRecord::Cancel(JobCancelRecord {
        cancel_id: Ulid::from_bytes([1; 16]),
        submission_id: SubmissionId([family; 32]),
        request_digest: [1; 32],
        job_id: job_id(),
        spec_digest: [0; 32],
        requested_by: UserId::new(Ulid::from_bytes([2; 16]), REALM),
        authority: CancelAuthority::Submitter,
        requested_at_ms: 1,
    })
}

/// Checks the group over the stored `records`, handed out in pages of `size` rows.
fn check(records: Vec<JobFamilyRecord>, size: usize) -> Result<(), GroupDeletionError> {
    let mut rows: Vec<(Key, Value)> = (records.into_iter())
        .map(|record| {
            let secret = iroh::SecretKey::from_bytes(&[1; 32]);
            let envelope = JobRecordEnvelope::sign(REALM, record, &secret).unwrap();
            let value = to_bytes(&envelope).unwrap();
            (record_key(&envelope.record.key()), value.into())
        })
        .collect();
    rows.sort();
    let mut check = CheckOperation::new(mine(), REALM, node(1), SystemTime::UNIX_EPOCH);
    let mut turn = check.first()?;
    while let Next::Call(IoCall::Page { space, .. }) = turn {
        let mut page = Vec::new();
        if space == FAMILY_RECORD_KEYSPACE {
            page = rows.drain(..size.min(rows.len())).collect();
        }
        let more = space == FAMILY_RECORD_KEYSPACE && !rows.is_empty();
        let next = page.last().filter(|_| more).map(|(key, _)| key.clone());
        turn = check.next(IoResult::Page { rows: page, next })?;
    }
    assert_eq!(turn, Next::Done(()));
    Ok(())
}

#[test]
fn finished_families_pass() {
    use PhysicalExecutionState::{Error, Failed, Running, Succeeded};
    let run = |state| {
        vec![
            spec(1, mine()),
            launch(1, 1),
            receipt(1, 1),
            update(1, state),
        ]
    };
    let ended = |state| [run(state), vec![stop(1)]].concat();
    let blocked = || Err(empty("job families"));
    let foreign = spec(2, Ulid::from_bytes([6; 16]));
    for (name, records, expected) in [
        ("queued", vec![spec(1, mine())], blocked()),
        ("running", run(Running), blocked()),
        ("still stopping", run(Succeeded), blocked()),
        ("succeeded", ended(Succeeded), Ok(())),
        ("failed", ended(Failed), Ok(())),
        ("may run again", ended(Error), blocked()),
        (
            "second launch open",
            [ended(Succeeded), vec![launch(1, 2)]].concat(),
            blocked(),
        ),
        (
            "cancelled before a launch",
            vec![spec(1, mine()), cancel(1)],
            Ok(()),
        ),
        (
            "cancelled while running",
            [run(Running), vec![cancel(1)]].concat(),
            blocked(),
        ),
        (
            "finished beside another group's open job",
            [ended(Succeeded), vec![foreign.clone(), launch(2, 1)]].concat(),
            Ok(()),
        ),
        (
            "open after a finished one",
            [ended(Succeeded), vec![spec(2, mine())]].concat(),
            blocked(),
        ),
    ] {
        for size in 1..=records.len() {
            let found = check(records.clone(), size);
            assert_eq!(found, expected, "{name} in pages of {size}");
        }
    }
}
