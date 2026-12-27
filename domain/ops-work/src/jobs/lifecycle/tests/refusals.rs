//! Checks the first calls of a reservation, that it refuses an unfit result, and that a plugin
//! task launch whose family was cancelled inserts a flagged run.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::ResourceEnvelope;
use aruna_core::effects::{Effect, JobRecordFrame, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::install_work::{TaskRow, WorkKind, WorkRow, WorkState};
use aruna_core::keyspaces::JOB_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{EffectiveResources, JobFamilyRecord};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::types::{Key, Value};
use ulid::Ulid;

use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::reservation::{ReserveExecutionConfig, ReserveExecutionOperation};
use crate::jobs::lifecycle::screen::tests::install;
use crate::plugins::rows::encode;
use crate::plugins::rows::tests::values_result;
use crate::tests::records::{Family, REALM};

/// A reservation whose `fence` names a plugin task's install and work.
fn reserve(fence: Option<(Ulid, Ulid)>) -> ReserveExecutionOperation {
    let family = Family::new([33u8; 32]);
    let spec = family.spec();
    let launch = family.launch(&spec, family.holder.public(), 0);
    let receipt = family.receipt(&launch, 1);
    let frame = JobRecordFrame::new(family.sign(
        &family.target,
        JobFamilyRecord::Receipt(Box::new(receipt.clone())),
    ))
    .expect("bounded receipt");
    let record = JobRecord::new(
        receipt.job_id,
        JobPayload::Execution(spec.payload),
        spec.created_by,
        family.target.public(),
        4_000,
        4_000,
        None,
    );
    ReserveExecutionOperation::new(ReserveExecutionConfig {
        realm_id: REALM,
        local_node_id: family.target.public(),
        envelope: ResourceEnvelope::default(),
        receipt: frame,
        launch: Box::new(launch),
        job_id: receipt.job_id,
        logical_job_id: receipt.job_id,
        execution_id: receipt.execution_id,
        resources: EffectiveResources {
            cpu_cores: 1,
            ram_bytes: 0,
            disk_bytes: 0,
            max_walltime_ms: 1_000,
            preemptible: false,
            gpus: 0,
        },
        subject_generation: receipt.subject_generation,
        subject_digest: receipt.subject_digest,
        config_generation: receipt.config_generation,
        config_digest: receipt.config_digest,
        record: Box::new(record),
        now_ms: 4_000,
        fence,
    })
}

#[test]
fn reads_config_outside() {
    // The realm view is read outside the reservation transaction.
    let mut operation = reserve(None);
    assert_eq!(
        operation.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Effect(effect)))
            if matches!(*effect, Effect::Storage(StorageEffect::Read { txn_id: None, .. }))
    ));
}

#[test]
fn rejects_unfit_result() {
    let mut operation = reserve(None);
    operation.first().expect("config read");
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(LifecycleError::UnexpectedEvent { .. })
    ));
}

/// The run a plugin task launch inserts when its transaction reads `cancels` of the family.
fn reserved_run(cancels: Vec<(Key, Value)>) -> JobRecord {
    let (family, install) = (Family::new([33u8; 32]), install());
    let ids = (Ulid::nil(), Ulid::from_parts(2, 2));
    let mut work = WorkRow::reserved(&install, WorkKind::Recipe, ids, 1);
    work.state = WorkState::Dispatched;
    let task = TaskRow {
        family: Some(family.family()),
        ..TaskRow::default()
    };
    let config = encode(&family.config).expect("the config encodes");
    let config = StorageEvent::ReadResult {
        key: Key::from(Vec::new()),
        value: Some(Value::from(config)),
    };
    let held = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    let mut operation = reserve(Some((install.install_id, work.work_id)));
    operation.first().expect("config read");
    for answer in [
        IoResult::Event(Box::new(Event::Storage(config))),
        held,
        values_result(vec![Some(b"work".to_vec())]),
        values_result(vec![Some(encode(&work).expect("the work encodes"))]),
        values_result(vec![Some(encode(&task).expect("the task encodes"))]),
        values_result(vec![None]),
    ] {
        let next = operation.next(answer);
        assert!(matches!(next, Ok(Next::Call(_))), "{next:?}");
    }
    let read = IoResult::Page {
        rows: cancels,
        next: None,
    };
    let Ok(Next::Call(IoCall::Write(rows))) = operation.next(read) else {
        panic!("the reservation writes its rows");
    };
    let run = rows.iter().find(|(space, ..)| *space == JOB_KEYSPACE);
    let (_, _, value) = run.expect("the run is inserted");
    JobRecord::from_bytes(value).expect("the run decodes")
}

#[test]
fn cancelled_task_flagged() {
    // A launch whose checks passed before the cancel was pulled reads it in its transaction, so its
    // run starts flagged and is never claimed. Without a cancel the run starts as usual.
    use aruna_core::structs::execution::job::record_rows::to_bytes;
    let family = Family::new([33u8; 32]);
    let cancel = family.sign(
        &family.holder,
        JobFamilyRecord::Cancel(family.cancel(&family.spec())),
    );
    let cancel = (
        Key::from(vec![1u8]),
        Value::from(to_bytes(&cancel).expect("the cancel encodes").as_slice()),
    );
    assert!(reserved_run(vec![cancel]).cancel_requested);
    assert!(!reserved_run(Vec::new()).cancel_requested);
}
