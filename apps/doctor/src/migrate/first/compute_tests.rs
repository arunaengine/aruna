//! Tests the doctor's removal of rows stored before compute backends had names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::migrate::first::families::tests::key;
use crate::migrate::first::migrate_output;
use crate::migrate::first::old_types::DemandGroup;
use crate::migrate::first::old_types::tests::new_identified_record;
use crate::migrate::first::tests::{read, strip, write};
use aruna_core::compute::backend::DeclaredCapabilities;
use aruna_core::compute::quota::DemandFamily;
use aruna_core::compute::{ExecutionTargetId, ExecutorCapability};
use aruna_core::document::{DocumentChange, DocumentChangeKind, DocumentSyncRevision};
use aruna_core::keyspaces::{
    FAMILY_ALIAS_KEYSPACE, FAMILY_PRUNE_KEYSPACE, FAMILY_RECORD_KEYSPACE,
    FAMILY_TOMBSTONE_KEYSPACE, INPUT_PAGE_KEYSPACE, JOB_KEYSPACE, JOB_RESERVATION_KEYSPACE,
    LAUNCH_RECORD_KEYSPACE, NODE_INFO_KEYSPACE, PLAN_EXPLAIN_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::scheduling::{ExecutionPlan, RejectedTarget};
use aruna_core::structs::execution::job::family::{
    EffectiveResources, JobAdmissionRecord, JobFamilyId, JobFamilyRecord, JobRecordEnvelope,
    JobRecordKind, JobRetryPolicy, LaunchIntent,
};
use aruna_core::structs::execution::job::input::{ComputeResources, ExecutionSpec, JobPayload};
use aruna_core::structs::execution::job::local::{AttemptIntent, JobRecord};
use aruna_core::structs::execution::job::pages::{InputPage, PageEntries};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_keys::{alias_key, family_prefix, prune_rows_at};
use aruna_core::structs::execution::job::record_rows::from_bytes;
use aruna_core::structs::execution::job::rows::job_insert_entries;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::node_info::node_info_key;
use aruna_core::user::id::UserId;
use aruna_ops_work::jobs::lifecycle::family_reads::FamilyStatusOperation;
use aruna_ops_work::jobs::records::pages::page_key;
use aruna_ops_work::jobs::route::JobRouteError;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use std::collections::BTreeSet;
use std::path::Path;
use tempfile::tempdir;

const REALM: RealmId = RealmId([4u8; 32]);
const OLD: JobFamilyId = JobFamilyId {
    submission_id: SubmissionId([2u8; 32]),
    request_digest: [3u8; 32],
};
const KEPT: JobFamilyId = JobFamilyId {
    submission_id: SubmissionId([12u8; 32]),
    request_digest: [13u8; 32],
};

fn secret() -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[7u8; 32])
}

fn target() -> Target {
    Target {
        node_id: secret().public(),
        executor_kind: "docker".to_string(),
    }
}

fn unnamed(record: Record) -> Vec<u8> {
    let envelope = Envelope {
        realm_id: REALM,
        record,
        published_by: secret().public(),
        signature: secret().sign(b"old"),
    };
    postcard::to_allocvec(&envelope).unwrap()
}

fn launch() -> Record {
    Record::Launch(Box::new(Launch {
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
        spec_digest: [9u8; 32],
        created_at_ms: 1_000,
    }))
}

fn receipt(physical_job_id: JobId, execution_id: Ulid) -> Record {
    Record::Receipt(Box::new(Receipt {
        execution_id,
        physical_job_id,
        launch_id: Ulid::from_bytes([1u8; 16]),
        launch_digest: [10u8; 32],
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
    }))
}

fn claim(family: JobFamilyId) -> Vec<u8> {
    let record = JobFamilyRecord::Claim(SubmissionClaim {
        submission_id: family.submission_id,
        job_id: JobId::from_bytes([21u8; 16]),
        request_digest: family.request_digest,
        spec_digest: [9u8; 32],
        committing_node_id: secret().public(),
        accepted_at_ms: 2_000,
    });
    let envelope = JobRecordEnvelope::sign(REALM, record, &secret()).unwrap();
    postcard::to_allocvec(&envelope).unwrap()
}

/// Stores a local job row with its index rows; its payload is not an execution.
fn store_job(path: &Path, job_id: JobId) {
    let user = UserId::new(Ulid::from_bytes([11u8; 16]), REALM);
    let payload = JobPayload::WriteRunCrate {
        for_job: JobId::from_bytes([30u8; 16]),
    };
    let record = JobRecord::new(job_id, payload, user, secret().public(), 1_000, 1_000, None);
    for (keyspace, key, value) in job_insert_entries(&record).unwrap() {
        write(path, keyspace, vec![(key.as_ref(), value.to_vec())]);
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
        executor_constraint: Some("docker".to_string()),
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

fn user() -> UserId {
    UserId::new(Ulid::from_bytes([11u8; 16]), REALM)
}

/// `value` as alpha.206 stored it: without the execution spec's empty backend name.
fn without_name(value: &[u8]) -> Vec<u8> {
    // Alpha.206 stored no backend name, target node or table job: three empty options.
    strip(value, &postcard::to_allocvec(&execution()).unwrap(), 3)
}

fn spec_row() -> Vec<u8> {
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1024,
        disk_bytes: 0,
        max_walltime_ms: 60_000,
        preemptible: false,
        gpus: 0,
    };
    let job_id = JobId::from_bytes([5u8; 16]);
    let spec = LogicalJobSpec {
        submission_id: OLD.submission_id,
        job_id,
        origin_node_id: secret().public(),
        ingress_node_id: secret().public(),
        realm_id: REALM,
        group_id: execution().group_id,
        created_by: user(),
        created_at_ms: 1_000,
        payload: execution(),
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
            group_id: execution().group_id,
            admitting_node_id: secret().public(),
            membership_generation: 1,
            resources,
            admitted_at_ms: 1_000,
        },
        captured_inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        placement: PlacementRef::NIL,
        session: None,
    };
    let sessionless = postcard::to_allocvec(&spec).unwrap();
    let record = JobFamilyRecord::Spec(Box::new(spec));
    let envelope = JobRecordEnvelope::sign(REALM, record, &secret()).unwrap();
    // Alpha.206 stored no session either, the spec's last field.
    let envelope = strip(&postcard::to_allocvec(&envelope).unwrap(), &sessionless, 1);
    without_name(&envelope)
}

#[test]
fn deletes_unnamed_jobs() {
    // Job, launch and reservation rows as alpha.206 stored them, without the backend names, the
    // local admission and the cited clock, and a spec whose execution spec lacks the name, go with
    // the job's index rows and the spec's family. Current rows stay.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let intent = AttemptIntent {
        attempt_no: 1,
        external_name: "old-attempt".to_string(),
        executor_kind: "docker".to_string(),
        pinned_image: "alpine@sha256:digest".to_string(),
        attempt_epoch: 1,
        backend: "default".to_string(),
        config_generation: 0,
        home_digest: aruna_core::compute::identity::home_digest("docker", None),
    };
    // The fields from the backend name on are what alpha.206 did not store.
    let trailing = "default".len() + 1 + 1 + 32;
    let unnamed_intent =
        |value: &[u8]| strip(value, &postcard::to_allocvec(&intent).unwrap(), trailing);
    let old_id = JobId::from_bytes([31u8; 16]);
    let payload = JobPayload::Execution(execution());
    let mut old = JobRecord::new(
        old_id,
        payload,
        user(),
        secret().public(),
        1_000,
        1_000,
        None,
    );
    old.attempt_intent = Some(intent.clone());
    let mut old_keys = Vec::new();
    for (keyspace, key, value) in job_insert_entries(&old).unwrap() {
        // Alpha.206 stored no local admission and no session, the job record's last fields.
        let value = match keyspace == JOB_KEYSPACE {
            true => unnamed_intent(&without_name(&value[..value.len() - 2])),
            false => value.to_vec(),
        };
        write(&path, keyspace, vec![(key.as_ref(), value)]);
        old_keys.push((keyspace, key.to_vec()));
    }
    let launch = LaunchRecord {
        node_id: secret().public(),
        executor_kind: "docker".to_string(),
        location: String::new(),
        resources: Default::default(),
        workdir: None,
        env: BTreeMap::new(),
        started_at_ms: None,
        backend: "default".to_string(),
    };
    let launch = strip(&postcard::to_allocvec(&launch).unwrap(), b"\x07default", 8);
    write(
        &path,
        LAUNCH_RECORD_KEYSPACE,
        vec![(b"orphan".as_slice(), launch)],
    );
    let reservation = JobReservationRecord {
        execution_id: Ulid::from_bytes([32u8; 16]),
        job_id: old_id,
        logical_job_id: old_id,
        resources: EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1,
            disk_bytes: 0,
            max_walltime_ms: 1,
            preemptible: false,
            gpus: 0,
        },
        created_at_ms: 1,
        subject_generation: 1,
        subject_digest: [0u8; 32],
        config_clock: Default::default(),
        backend: "default".to_string(),
        config_generation: 0,
        config_digest: [0u8; 32],
    };
    let current = postcard::to_allocvec(&reservation).unwrap();
    // Alpha.206 stored no cited config clock either.
    let clock = postcard::to_allocvec(&reservation.config_clock)
        .unwrap()
        .len();
    let rows = vec![
        (b"current".as_slice(), current.clone()),
        (
            b"old".as_slice(),
            current[..current.len() - trailing - clock].to_vec(),
        ),
    ];
    write(&path, JOB_RESERVATION_KEYSPACE, rows);
    let spec_key = key(OLD, JobRecordKind::Spec, 5);
    write(&path, FAMILY_RECORD_KEYSPACE, vec![(&spec_key, spec_row())]);
    let kept = JobId::from_bytes([24u8; 16]);
    store_job(&path, kept);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.old_families_deleted, 1);
    assert!(read(&path, FAMILY_RECORD_KEYSPACE).is_empty());
    assert!(read(&path, LAUNCH_RECORD_KEYSPACE).is_empty());
    let reservations = read(&path, JOB_RESERVATION_KEYSPACE);
    assert_eq!(
        reservations.into_keys().collect::<Vec<_>>(),
        [b"current".to_vec()]
    );
    for (keyspace, key) in &old_keys {
        assert!(!read(&path, keyspace).contains_key(key), "{keyspace}");
    }
    let jobs = read(&path, JOB_KEYSPACE);
    assert_eq!(jobs.len(), 1);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.old_families_deleted, 0);
    assert!(again.old_runs_deleted.is_empty());
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
}

#[test]
fn deletes_unnamed_families() {
    // An alpha.206 launch and receipt take their family, the physical job and its
    // reservation with them; another family and an unrelated job stay, also on a second run.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (physical, execution) = (JobId::from_bytes([22u8; 16]), Ulid::from_bytes([23u8; 16]));
    let rows = [
        (key(OLD, JobRecordKind::Launch, 1), unnamed(launch())),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            unnamed(receipt(physical, execution)),
        ),
        (key(OLD, JobRecordKind::Claim, 5), claim(OLD)),
        (key(KEPT, JobRecordKind::Claim, 5), claim(KEPT)),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    write(
        &path,
        JOB_RESERVATION_KEYSPACE,
        vec![(&execution.to_bytes(), vec![1])],
    );
    store_job(&path, physical);
    let kept_job = JobId::from_bytes([24u8; 16]);
    store_job(&path, kept_job);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.old_families_deleted, 1);
    assert_eq!(
        output.old_runs_deleted.get(FAMILY_RECORD_KEYSPACE),
        Some(&3)
    );
    assert_eq!(output.old_runs_deleted.get(JOB_KEYSPACE), Some(&1));
    assert_eq!(
        output.old_runs_deleted.get(JOB_RESERVATION_KEYSPACE),
        Some(&1)
    );
    let records = read(&path, FAMILY_RECORD_KEYSPACE);
    assert_eq!(
        records.keys().cloned().collect::<Vec<_>>(),
        [key(KEPT, JobRecordKind::Claim, 5)]
    );
    let jobs = read(&path, JOB_KEYSPACE);
    assert_eq!(jobs.len(), 1);
    assert!(read(&path, JOB_RESERVATION_KEYSPACE).is_empty());

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.old_families_deleted, 0);
    assert_eq!(read(&path, FAMILY_RECORD_KEYSPACE), records);
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
}

fn subject(node_id: NodeId) -> PlacementSubject {
    PlacementSubject {
        node_id,
        generation: 3,
        location: "eu-west".to_string(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: true,
    }
}

fn document(node_id: NodeId) -> NodeInfoDocument {
    let epoch = AdvertisementEpoch {
        membership_generation: 1,
        publisher_generation: 1,
        observed_at_ms: 1_000,
    };
    NodeInfoDocument {
        node_id,
        executors: vec![
            ExecutorCapability::new("lab".to_string(), "docker".to_string(), subject(node_id))
                .unwrap(),
        ],
        labels: BTreeMap::new(),
        urls: NodeUrls {
            api: None,
            s3: None,
        },
        utilization: NodeUtilization {
            storage_bytes_used: 1,
            documents_held: None,
            load_permille: None,
            heartbeat_at_ms: 1_000,
            download_slots: None,
            storage_capacity_bytes: None,
        },
        updated_at_ms: 1_000,
        epoch,
        compute_draining: false,
        leaving: false,
        demand: ComputeDemandSnapshot {
            epoch,
            ..Default::default()
        },
        reservation: ComputeReservationSnapshot {
            epoch,
            ..Default::default()
        },
    }
}

/// The same document as alpha.206 stored it: every backend without its name.
fn unnamed_document(node_id: NodeId) -> Vec<u8> {
    let current = document(node_id);
    let executors = current
        .executors
        .iter()
        .map(|executor| Capability {
            kind: executor.kind.clone(),
            file_staging: executor.file_staging,
            direct_s3: executor.direct_s3,
            s3_mount: executor.s3_mount,
            network_policy: executor.network_policy,
            session: executor.session,
            subject: executor.subject.clone(),
            subject_digest: executor.subject_digest,
            policy_draining: executor.policy_draining,
            limits: executor.limits,
            availability: executor.availability,
            compute_priority: executor.compute_priority,
        })
        .collect();
    let old = Document {
        node_id,
        executors,
        labels: current.labels,
        urls: current.urls,
        utilization: current.utilization,
        updated_at_ms: current.updated_at_ms,
        epoch: current.epoch,
        compute_draining: current.compute_draining,
        leaving: current.leaving,
        demand: current.demand,
        reservation: current.reservation,
    };
    postcard::to_allocvec(&old).unwrap()
}

fn queued(node_id: NodeId, bytes: Vec<u8>) -> Vec<u8> {
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::from_bytes([1u8; 16]),
            actor: node_id,
            updated_at_ms: 1,
        },
        kind: DocumentChangeKind::Upsert,
        placement: PlacementRef::NIL,
    };
    let target = DocumentTarget::NodeInfo {
        realm_id: REALM,
        node_id,
    };
    let event = DocumentOutboxEvent::Upsert { bytes, change };
    let id = Ulid::from_parts(1_000, 1);
    let record = new_identified_record(
        id,
        node_id,
        target,
        Vec::new(),
        event,
        PlacementRef::NIL,
        false,
    );
    postcard::to_allocvec(&record).unwrap()
}

fn explain(old: bool) -> Vec<u8> {
    let verdict = RejectionVerdict::ExecutorKind;
    match old {
        true => postcard::to_allocvec(&Explain {
            sequence: 1,
            plan: Plan {
                selected: None,
                retryable: false,
                alternatives: Vec::new(),
                rejected: vec![(target(), verdict)],
                omitted: 0,
            },
            declined: vec![target()],
            overlapping: false,
            stored_at_ms: 1,
        }),
        false => {
            let target = ExecutionTargetId {
                node_id: secret().public(),
                backend: "lab".to_string(),
                executor_kind: "docker".to_string(),
            };
            postcard::to_allocvec(&WitnessExplain {
                sequence: 1,
                plan: ExecutionPlan {
                    selected: None,
                    retryable: false,
                    alternatives: Vec::new(),
                    rejected: vec![RejectedTarget {
                        target: target.clone(),
                        verdict,
                    }],
                    omitted: 0,
                },
                declined: vec![target],
                deferred: Vec::new(),
                answer: None,
                overlapping: false,
                stored_at_ms: 1,
            })
        }
    }
    .unwrap()
}

#[test]
fn deletes_unnamed_documents() {
    // Node info documents, their queued copies and plan explains in the alpha.206 layout go;
    // the same rows in the current layout stay, also on a second run.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (old_node, new_node) = (
        secret().public(),
        iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
    );
    let current = postcard::to_allocvec(&document(new_node)).unwrap();
    write(
        &path,
        NODE_INFO_KEYSPACE,
        vec![
            (&node_info_key(old_node), unnamed_document(old_node)),
            (&node_info_key(new_node), current.clone()),
        ],
    );
    write(
        &path,
        SYNC_OUTBOX_KEYSPACE,
        vec![
            (
                b"old".as_slice(),
                queued(old_node, unnamed_document(old_node)),
            ),
            (b"new".as_slice(), queued(new_node, current.clone())),
        ],
    );
    let old_key = [OLD.to_bytes().as_slice(), old_node.as_bytes()].concat();
    let new_key = [KEPT.to_bytes().as_slice(), old_node.as_bytes()].concat();
    write(
        &path,
        PLAN_EXPLAIN_KEYSPACE,
        vec![(&old_key, explain(true)), (&new_key, explain(false))],
    );

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    for name in [
        NODE_INFO_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
        PLAN_EXPLAIN_KEYSPACE,
    ] {
        assert_eq!(output.stale_rows_deleted.get(name), Some(&1), "{name}");
    }
    let kept = |name| read(&path, name).into_keys().collect::<Vec<_>>();
    assert_eq!(kept(NODE_INFO_KEYSPACE), [node_info_key(new_node)]);
    assert_eq!(kept(SYNC_OUTBOX_KEYSPACE), [b"new".to_vec()]);
    assert_eq!(kept(PLAN_EXPLAIN_KEYSPACE), std::slice::from_ref(&new_key));
    assert_eq!(
        read(&path, NODE_INFO_KEYSPACE)[&node_info_key(new_node)],
        current
    );

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    for name in [
        NODE_INFO_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
        PLAN_EXPLAIN_KEYSPACE,
    ] {
        assert_eq!(again.stale_rows_deleted.get(name), None, "{name}");
    }
    assert_eq!(kept(PLAN_EXPLAIN_KEYSPACE), [new_key]);
}

// A job of that release other than an execution only gains the local admission and session it
// lacks and stays with its index rows, as on a node that ran alpha.159; a rerun changes nothing.
#[test]
fn keeps_other_jobs() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let job_id = JobId::from_bytes([41u8; 16]);
    let for_job = JobId::from_bytes([42u8; 16]);
    let payload = JobPayload::WriteRunCrate { for_job };
    let record = JobRecord::new(
        job_id,
        payload,
        user(),
        secret().public(),
        1_000,
        1_000,
        None,
    );
    let mut keys = Vec::new();
    for (keyspace, key, value) in job_insert_entries(&record).unwrap() {
        // That release stored no local admission and no session, the job record's last fields.
        let value = match keyspace == JOB_KEYSPACE {
            true => value[..value.len() - 2].to_vec(),
            false => value.to_vec(),
        };
        write(&path, keyspace, vec![(key.as_ref(), value)]);
        keys.push((keyspace, key.to_vec()));
    }

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.jobs_rewritten, 1);
    assert!(
        output.old_runs_deleted.is_empty(),
        "{:?}",
        output.old_runs_deleted
    );
    for (keyspace, key) in &keys {
        let rows = read(&path, keyspace);
        let row = rows.get(key).expect("the job's row stays");
        if *keyspace == JOB_KEYSPACE {
            assert_eq!(JobRecord::from_bytes(row).unwrap(), record);
        }
    }
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.jobs_rewritten, 0);
}

// An alpha.159 family leaves the finished tombstone a prune leaves, with its alias and the index
// rows of its expiry: its submitter reads "pruned", anyone else "not found". A rerun writes none.
#[tokio::test]
async fn tombstones_old_families() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (logical, physical) = (JobId::from_bytes([21u8; 16]), JobId::from_bytes([22u8; 16]));
    let rows = [
        (key(OLD, JobRecordKind::Spec, 5), spec_row()),
        (key(OLD, JobRecordKind::Claim, 21), claim(OLD)),
        (key(OLD, JobRecordKind::Launch, 1), unnamed(launch())),
        (
            key(OLD, JobRecordKind::Receipt, 23),
            unnamed(receipt(physical, Ulid::from_bytes([23u8; 16]))),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let alias = alias_key(logical, &OLD);
    write(
        &path,
        FAMILY_ALIAS_KEYSPACE,
        vec![(alias.as_ref(), vec![1])],
    );
    let before = aruna_clock::unix_timestamp_millis();

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(
        (output.old_families_deleted, output.families_tombstoned),
        (1, 1)
    );
    assert!(read(&path, FAMILY_RECORD_KEYSPACE).is_empty());
    let tombstones = read(&path, FAMILY_TOMBSTONE_KEYSPACE);
    let tombstone: FamilyTombstone = from_bytes(&tombstones[family_prefix(&OLD).as_ref()]).unwrap();
    assert!(tombstone.pruned_at_ms >= before);
    let expected = FamilyTombstone {
        pruned_at_ms: tombstone.pruned_at_ms,
        last_record_ms: 3_000,
        finished: true,
        created_by: Some(user()),
        aliases: vec![logical],
    };
    assert_eq!(tombstone, expected);
    let due = prune_rows_at(&OLD, tombstone.expires_at_ms()).map(|(_, key, _)| key.to_vec());
    let index: BTreeSet<_> = read(&path, FAMILY_PRUNE_KEYSPACE).into_keys().collect();
    assert_eq!(index, BTreeSet::from(due));
    let aliases = read(&path, FAMILY_ALIAS_KEYSPACE);
    assert_eq!(aliases.keys().collect::<Vec<_>>(), [&alias.to_vec()]);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(
        (again.old_families_deleted, again.families_tombstoned),
        (0, 0)
    );
    assert_eq!(read(&path, FAMILY_TOMBSTONE_KEYSPACE), tombstones);
    assert_eq!(
        read(&path, FAMILY_PRUNE_KEYSPACE)
            .into_keys()
            .collect::<BTreeSet<_>>(),
        index
    );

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
    let now_ms = aruna_clock::unix_timestamp_millis();
    let status =
        |reader| FamilyStatusOperation::new(&AuthContext::new(reader, REALM), logical, now_ms);
    let pruned = drive(status(user()), &context).await;
    assert_eq!(pruned.err(), Some(JobRouteError::Pruned));
    let other = UserId::new(Ulid::from_bytes([12u8; 16]), REALM);
    let hidden = drive(status(other), &context).await;
    assert_eq!(hidden.err(), Some(JobRouteError::NotFound));
}

/// An alpha.206 launch of `family` that names `pages`.
fn paged(family: JobFamilyId, pages: PageManifest) -> Vec<u8> {
    let Record::Launch(mut launch) = launch() else {
        unreachable!("a launch");
    };
    launch.submission_id = family.submission_id;
    launch.request_digest = family.request_digest;
    launch.input_pages = Some(pages);
    unnamed(Record::Launch(launch))
}

/// A launch of `family` in the current shape that names `pages`.
fn current_paged(family: JobFamilyId, pages: PageManifest) -> Vec<u8> {
    let launch = LaunchIntent {
        launch_id: Ulid::from_bytes([2u8; 16]),
        submission_id: family.submission_id,
        request_digest: family.request_digest,
        job_id: JobId::from_bytes([6u8; 16]),
        scheduler_node_id: secret().public(),
        scheduler_seq: 1,
        witness_placement: PlacementRef::NIL,
        holder_generation: 1,
        target: ExecutionTargetId {
            node_id: secret().public(),
            backend: "docker".to_string(),
            executor_kind: "docker".to_string(),
        },
        inputs: Vec::new(),
        input_pages: Some(pages),
        output_policies: Vec::new(),
        plan_digest: [8u8; 32],
        spec_digest: [9u8; 32],
        created_at_ms: 1_000,
        config_clock: Default::default(),
    };
    let record = JobFamilyRecord::Launch(Box::new(launch));
    let envelope = JobRecordEnvelope::sign(REALM, record, &secret()).unwrap();
    postcard::to_allocvec(&envelope).unwrap()
}

/// A stored page with its digest; `index` sets it apart from the other pages.
fn input_page(index: u32, next: Option<[u8; 32]>) -> (Vec<u8>, [u8; 32]) {
    let page = InputPage {
        index,
        entries: PageEntries::Launch(Vec::new()),
        next,
    };
    (
        postcard::to_allocvec(&page).unwrap(),
        page.digest().unwrap(),
    )
}

// A removed family's private chain goes with it. Of a chain whose suffix a kept family of the
// same submission also names, only the head goes; the suffix and the kept chain stay.
#[test]
fn deletes_owned_pages() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let shared_old = JobFamilyId {
        submission_id: KEPT.submission_id,
        request_digest: [3u8; 32],
    };
    let (tail, tail_digest) = input_page(1, None);
    let (head, head_digest) = input_page(0, Some(tail_digest));
    let (suffix, suffix_digest) = input_page(11, None);
    let (removed, removed_digest) = input_page(10, Some(suffix_digest));
    let (kept, kept_digest) = input_page(20, Some(suffix_digest));
    let manifest = |first, pages| PageManifest {
        count: 0,
        pages,
        first,
    };
    let rows = [
        (
            key(OLD, JobRecordKind::Launch, 1),
            paged(OLD, manifest(head_digest, 2)),
        ),
        (
            key(shared_old, JobRecordKind::Launch, 1),
            paged(shared_old, manifest(removed_digest, 2)),
        ),
        (
            key(KEPT, JobRecordKind::Launch, 1),
            current_paged(KEPT, manifest(kept_digest, 2)),
        ),
    ];
    let rows = rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, FAMILY_RECORD_KEYSPACE, rows.collect());
    let pages = [
        (page_key(&OLD.submission_id, &head_digest), head),
        (page_key(&OLD.submission_id, &tail_digest), tail),
        (page_key(&KEPT.submission_id, &removed_digest), removed),
        (page_key(&KEPT.submission_id, &suffix_digest), suffix),
        (page_key(&KEPT.submission_id, &kept_digest), kept),
    ];
    let pages = pages
        .iter()
        .map(|(key, value)| (key.as_ref(), value.clone()));
    write(&path, INPUT_PAGE_KEYSPACE, pages.collect());

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.old_families_deleted, 2);
    assert_eq!(output.old_runs_deleted.get(INPUT_PAGE_KEYSPACE), Some(&3));
    let left: BTreeSet<_> = read(&path, INPUT_PAGE_KEYSPACE).into_keys().collect();
    let expected =
        [suffix_digest, kept_digest].map(|digest| page_key(&KEPT.submission_id, &digest).to_vec());
    assert_eq!(left, BTreeSet::from(expected));

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.old_runs_deleted.get(INPUT_PAGE_KEYSPACE), None);
    assert_eq!(read(&path, INPUT_PAGE_KEYSPACE).len(), 2);
}

#[test]
fn deletes_recent_specs() {
    // ExecutionSpec rows from post-alpha.206 releases (with backend, and with or without
    // target_node_id, before table_job) delete their families and execution jobs cleanly.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let second = JobFamilyId {
        submission_id: SubmissionId([22u8; 32]),
        request_digest: [23u8; 32],
    };
    let spec_bytes = postcard::to_allocvec(&execution()).unwrap();
    let full_spec = |family: JobFamilyId, job_num: u8| {
        let mut execution_spec = execution();
        execution_spec.backend = Some("default".to_string());
        let job_id = JobId::from_bytes([job_num; 16]);
        let resources = EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 1024,
            disk_bytes: 0,
            max_walltime_ms: 60_000,
            preemptible: false,
            gpus: 0,
        };
        let logical = LogicalJobSpec {
            submission_id: family.submission_id,
            job_id,
            origin_node_id: secret().public(),
            ingress_node_id: secret().public(),
            realm_id: REALM,
            group_id: execution_spec.group_id,
            created_by: user(),
            created_at_ms: 1_000,
            payload: execution_spec,
            request_digest: family.request_digest,
            spec_digest: [9u8; 32],
            resources,
            retention_ms: 60_000,
            retry: JobRetryPolicy {
                launches_per_witness: 1,
            },
            admission: JobAdmissionRecord {
                submission_id: family.submission_id,
                request_digest: family.request_digest,
                job_id,
                group_id: execution().group_id,
                admitting_node_id: secret().public(),
                membership_generation: 1,
                resources,
                admitted_at_ms: 1_000,
            },
            captured_inputs: Vec::new(),
            input_pages: None,
            output_policies: Vec::new(),
            placement: PlacementRef::NIL,
            session: None,
        };
        let sessionless = postcard::to_allocvec(&logical).unwrap();
        let record = JobFamilyRecord::Spec(Box::new(logical));
        let envelope = JobRecordEnvelope::sign(REALM, record, &secret()).unwrap();
        // Those releases stored no session, the spec's last field.
        strip(&postcard::to_allocvec(&envelope).unwrap(), &sessionless, 1)
    };
    let mut with_backend = execution();
    with_backend.backend = Some("default".to_string());
    let backend_bytes = postcard::to_allocvec(&with_backend).unwrap();
    let alpha209_spec = strip(&full_spec(OLD, 5), &backend_bytes, 2);
    let pre222_spec = strip(&full_spec(second, 6), &backend_bytes, 1);
    write(
        &path,
        FAMILY_RECORD_KEYSPACE,
        vec![
            (&key(OLD, JobRecordKind::Spec, 5), alpha209_spec),
            (&key(second, JobRecordKind::Spec, 6), pre222_spec),
        ],
    );

    let mut old_keys = Vec::new();
    for (num, stripped) in [(41u8, 2usize), (42u8, 1usize)] {
        let id = JobId::from_bytes([num; 16]);
        let record = JobRecord::new(
            id,
            JobPayload::Execution(with_backend.clone()),
            user(),
            secret().public(),
            1_000,
            1_000,
            None,
        );
        for (space, row_key, row_value) in job_insert_entries(&record).unwrap() {
            // Those releases stored no session either, the job record's last field.
            let value = match space == JOB_KEYSPACE {
                true => strip(&row_value[..row_value.len() - 1], &backend_bytes, stripped),
                false => row_value.to_vec(),
            };
            write(&path, space, vec![(row_key.as_ref(), value)]);
            old_keys.push((space, row_key.to_vec()));
        }
    }
    let kept = JobId::from_bytes([43u8; 16]);
    store_job(&path, kept);
    let _ = spec_bytes;

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.old_families_deleted, 2);
    assert!(read(&path, FAMILY_RECORD_KEYSPACE).is_empty());
    let tombstones = read(&path, FAMILY_TOMBSTONE_KEYSPACE);
    assert_eq!(tombstones.len(), 2);
    for family in [OLD, second] {
        let tombstone: FamilyTombstone =
            from_bytes(&tombstones[family_prefix(&family).as_ref()]).unwrap();
        assert_eq!(tombstone.created_by, Some(user()));
        assert_eq!(tombstone.last_record_ms, 1_000);
    }
    for (space, row_key) in &old_keys {
        assert!(!read(&path, space).contains_key(row_key), "{space}");
    }
    assert_eq!(read(&path, JOB_KEYSPACE).len(), 1);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.old_families_deleted, 0);
    assert!(again.old_runs_deleted.is_empty());
}

#[test]
fn deletes_older_specs() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let mut pre_exec = execution();
    pre_exec.backend = Some("default".to_string());
    pre_exec.resources = ComputeResources {
        cpu_cores: Some(2),
        ram_bytes: Some(4096),
        disk_bytes: Some(8192),
        max_walltime_ms: Some(77_777),
        preemptible: true,
        gpus: None,
    };
    let eff = EffectiveResources {
        cpu_cores: 3,
        ram_bytes: 2048,
        disk_bytes: 4096,
        max_walltime_ms: 88_888,
        preemptible: false,
        gpus: 0,
    };
    let exec_bytes = postcard::to_allocvec(&pre_exec).unwrap();
    let comp_bytes = postcard::to_allocvec(&pre_exec.resources).unwrap();
    let eff_bytes = postcard::to_allocvec(&eff).unwrap();

    let job_id = JobId::from_bytes([51u8; 16]);
    let spec = LogicalJobSpec {
        submission_id: OLD.submission_id,
        job_id,
        origin_node_id: secret().public(),
        ingress_node_id: secret().public(),
        realm_id: REALM,
        group_id: pre_exec.group_id,
        created_by: user(),
        created_at_ms: 1_000,
        payload: pre_exec.clone(),
        request_digest: OLD.request_digest,
        spec_digest: [9u8; 32],
        resources: eff,
        retention_ms: 60_000,
        retry: JobRetryPolicy {
            launches_per_witness: 1,
        },
        admission: JobAdmissionRecord {
            submission_id: OLD.submission_id,
            request_digest: OLD.request_digest,
            job_id,
            group_id: pre_exec.group_id,
            admitting_node_id: secret().public(),
            membership_generation: 1,
            resources: eff,
            admitted_at_ms: 1_000,
        },
        captured_inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        placement: PlacementRef::NIL,
        session: None,
    };
    let sessionless = postcard::to_allocvec(&spec).unwrap();
    let envelope =
        JobRecordEnvelope::sign(REALM, JobFamilyRecord::Spec(Box::new(spec)), &secret()).unwrap();
    // That release stored no session, the spec's and the job record's last field.
    let mut old_spec = strip(&postcard::to_allocvec(&envelope).unwrap(), &sessionless, 1);
    old_spec = strip(&old_spec, &exec_bytes, 2);
    old_spec = strip(&old_spec, &comp_bytes, 1);
    old_spec = strip(&old_spec, &eff_bytes, 1);
    old_spec = strip(&old_spec, &eff_bytes, 1);
    write(
        &path,
        FAMILY_RECORD_KEYSPACE,
        vec![(&key(OLD, JobRecordKind::Spec, 51), old_spec)],
    );

    let local_id = JobId::from_bytes([52u8; 16]);
    let record = JobRecord::new(
        local_id,
        JobPayload::Execution(pre_exec),
        user(),
        secret().public(),
        1_000,
        1_000,
        None,
    );
    for (space, row_key, row_value) in job_insert_entries(&record).unwrap() {
        let value = match space == JOB_KEYSPACE {
            true => strip(
                &strip(&row_value[..row_value.len() - 1], &exec_bytes, 2),
                &comp_bytes,
                1,
            ),
            false => row_value.to_vec(),
        };
        write(&path, space, vec![(row_key.as_ref(), value)]);
    }
    let reservation = JobReservationRecord {
        execution_id: Ulid::from_bytes([53u8; 16]),
        job_id: local_id,
        logical_job_id: local_id,
        resources: eff,
        created_at_ms: 1,
        subject_generation: 1,
        subject_digest: [0u8; 32],
        config_clock: Default::default(),
        backend: "default".to_string(),
        config_generation: 0,
        config_digest: [0u8; 32],
    };
    let old_res = strip(&postcard::to_allocvec(&reservation).unwrap(), &eff_bytes, 1);
    write(&path, JOB_RESERVATION_KEYSPACE, vec![(b"res", old_res)]);

    let output = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(output.old_families_deleted, 1);
    assert_eq!(output.old_runs_deleted.get(JOB_KEYSPACE), Some(&1));
    assert_eq!(
        output.stale_rows_deleted.get(JOB_RESERVATION_KEYSPACE),
        Some(&1)
    );
    assert!(read(&path, FAMILY_RECORD_KEYSPACE).is_empty());
    assert!(read(&path, JOB_KEYSPACE).is_empty());
    assert!(read(&path, JOB_RESERVATION_KEYSPACE).is_empty());
    let tombstone: FamilyTombstone =
        from_bytes(&read(&path, FAMILY_TOMBSTONE_KEYSPACE)[family_prefix(&OLD).as_ref()]).unwrap();
    assert_eq!(tombstone.created_by, Some(user()));

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.old_families_deleted, 0);
    assert!(again.old_runs_deleted.is_empty());
    assert!(again.stale_rows_deleted.is_empty());
}

#[test]
fn upgrades_node_info() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let node = secret().public();
    let mut doc = document(node);
    doc.executors[0].declared = DeclaredCapabilities {
        gpus: 1,
        architectures: vec!["x86_64".to_string()],
        stdin: true,
        multi_container: false,
        services: true,
        ingress: false,
        sandbox: false,
        public_work: false,
    };
    let eff = EffectiveResources {
        cpu_cores: 3,
        ram_bytes: 2048,
        disk_bytes: 4096,
        max_walltime_ms: 88_888,
        preemptible: false,
        gpus: 0,
    };
    doc.demand.groups = vec![DemandGroup {
        group_id: Ulid::from_bytes([14u8; 16]),
        families: vec![DemandFamily {
            submission_id: OLD.submission_id,
            request_digest: OLD.request_digest,
            resources: eff,
        }],
        truncated: false,
    }];
    let decl_bytes = postcard::to_allocvec(&doc.executors[0].declared).unwrap();
    let eff_bytes = postcard::to_allocvec(&eff).unwrap();
    let mut old_doc = postcard::to_allocvec(&doc).unwrap();
    old_doc = strip(&old_doc, &decl_bytes, 2);
    old_doc = strip(&old_doc, &eff_bytes, 1);

    write(
        &path,
        NODE_INFO_KEYSPACE,
        vec![(&node_info_key(node), old_doc.clone())],
    );
    write(
        &path,
        SYNC_OUTBOX_KEYSPACE,
        vec![(b"old", queued(node, old_doc))],
    );

    let output = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(output.relaid_rows.get(NODE_INFO_KEYSPACE), Some(&1));
    assert_eq!(
        output.stale_rows_deleted.get(SYNC_OUTBOX_KEYSPACE),
        Some(&1)
    );
    let stored: NodeInfoDocument =
        postcard::from_bytes(&read(&path, NODE_INFO_KEYSPACE)[&node_info_key(node)]).unwrap();
    assert_eq!(stored, doc);
    assert!(read(&path, SYNC_OUTBOX_KEYSPACE).is_empty());

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.relaid_rows.is_empty());
    assert!(again.stale_rows_deleted.is_empty());
}
