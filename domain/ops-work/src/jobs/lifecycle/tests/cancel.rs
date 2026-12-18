//! Tests that cancelling a family stops local launches and leaves a running execution alone.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::effects::{JobRecordFrame, LaunchFrame};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::JOB_RESERVATION_KEYSPACE;
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, JobRecordEnvelope, JobRecordKind, PhysicalExecutionState,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::record_rows::PendingNeed;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::user::id::UserId;

use super::admission_race::{commit_receipt, commit_with, config, envelope, rows, seed};
use super::terminal::{node_context, physical, reserve_execution, seed_family};
use super::{admit_launch, cancel_family};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::cancel::CancelRunsOperation;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::{AppendRecordConfig, AppendRecordOperation, RecordOrigin};
use crate::jobs::records::family::LoadFamilyOperation;
use crate::tests::records::{Family, REALM, secret, serve_job_record, user};
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_runner::driver::{DriverContext, drive};
use aruna_test_harness::jobs::read_job_record;

fn auth(user_id: UserId) -> AuthContext {
    AuthContext::new(user_id, REALM)
}

/// Whether the local physical row of the seeded execution is flagged.
async fn flagged(ctx: &DriverContext) -> bool {
    read_job_record(ctx, physical(), None)
        .await
        .expect("physical row read")
        .expect("physical row exists")
        .cancel_requested
}

#[tokio::test]
async fn cancel_stops_local() {
    // The execution runs on the node that publishes the cancellation, so no
    // network cancel can reach it: its own row has to be flagged here.
    let family = Family::new([41u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    let spec = family.spec();

    cancel_family(&ctx, &auth(user()), spec.job_id, None)
        .await
        .expect("alias names a family")
        .expect("cancellation publishes");

    let record = read_job_record(&ctx, physical(), None)
        .await
        .expect("physical row read")
        .expect("physical row exists");
    assert!(record.cancel_requested);
    assert_eq!(record.state, JobState::Running);
}

#[tokio::test]
async fn repeated_cancel_quiet() {
    // A second cancellation must leave the already flagged row untouched.
    let family = Family::new([42u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    let spec = family.spec();

    cancel_family(&ctx, &auth(user()), spec.job_id, None)
        .await
        .expect("alias names a family")
        .expect("cancellation publishes");
    let first = read_job_record(&ctx, physical(), None)
        .await
        .expect("physical row read")
        .expect("physical row exists");
    cancel_family(&ctx, &auth(user()), spec.job_id, None)
        .await
        .expect("alias names a family")
        .expect("cancellation publishes");

    let second = read_job_record(&ctx, physical(), None)
        .await
        .expect("physical row read")
        .expect("physical row exists");
    assert_eq!(first, second);
    assert!(second.cancel_requested);
}

/// Delivers a signed cancel record the way replication does.
async fn admit_cancel(ctx: &Arc<DriverContext>, family: &Family) {
    let record = JobRecordFrame::new(family.sign(
        &family.holder,
        JobFamilyRecord::Cancel(family.cancel(&family.spec())),
    ))
    .expect("bounded record");

    let reply = serve_job_record(
        ctx,
        family.holder.public(),
        MetadataTransportMessage::ForwardJobRecord {
            placement: family.placement,
            attached: Vec::new(),
            record: Box::new(record),
        },
    )
    .await;

    assert!(matches!(
        reply,
        MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) }
    ));
}

#[tokio::test]
async fn admitted_cancel_stops() {
    // The record arrives after this node already admitted the execution, so
    // admission itself has to apply it to the row that is already running.
    let family = Family::new([43u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    assert!(!flagged(&ctx).await);
    let ctx = Arc::new(ctx);

    let reply = serve_job_record(
        &ctx,
        family.holder.public(),
        MetadataTransportMessage::ForwardJobRecord {
            placement: family.placement,
            attached: Vec::new(),
            record: Box::new(
                JobRecordFrame::new(family.sign(
                    &family.holder,
                    JobFamilyRecord::Spec(Box::new(family.spec())),
                ))
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(matches!(
        reply,
        MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) }
    ));
    assert!(!flagged(&ctx).await);

    admit_cancel(&ctx, &family).await;

    assert!(flagged(&ctx).await);
}

#[tokio::test]
async fn promoted_cancel_stops() {
    let family = Family::new([46u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    let spec = family.spec_for(JobId::from_bytes([47u8; 16]), family.holder.public());
    let ctx = Arc::new(ctx);

    for (record, accepted) in [
        (JobFamilyRecord::Cancel(family.cancel(&spec)), false),
        (JobFamilyRecord::Spec(Box::new(spec)), true),
    ] {
        let reply = serve_job_record(
            &ctx,
            family.holder.public(),
            MetadataTransportMessage::ForwardJobRecord {
                placement: family.placement,
                attached: Vec::new(),
                record: Box::new(JobRecordFrame::new(family.sign(&family.holder, record)).unwrap()),
            },
        )
        .await;
        assert_eq!(
            matches!(
                reply,
                MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) }
            ),
            accepted
        );
        assert_eq!(flagged(&ctx).await, accepted);
    }
}

async fn store_cancel(ctx: &DriverContext, family: &Family) {
    let cancel = JobFamilyRecord::Cancel(family.cancel(&family.spec()));
    let cancel = family.sign(&family.holder, cancel);
    let admission = append_record(ctx, family, cancel).await;
    assert_eq!(admission, Admission::Authentic);
}

/// Appends `record` at the target as its publisher sent it.
async fn append_record(
    ctx: &DriverContext,
    family: &Family,
    record: JobRecordEnvelope,
) -> Admission {
    let append = AppendRecordOperation::new(AppendRecordConfig {
        realm_id: REALM,
        local_node_id: family.target.public(),
        origin: RecordOrigin::Peer(record.published_by),
        record: JobRecordFrame::new(record).unwrap(),
        local: None,
        now_ms: 5_000,
    });
    drive(append, ctx).await.unwrap().admission
}

#[tokio::test]
async fn second_alias_stops() {
    // A second holder admitted the request under its own alias and signed the cancel for that
    // one. The executor admits the cancel only once the pulled spec of that alias is here.
    let family = Family::new([53u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    let spec = family.spec_for(JobId::from_bytes([47u8; 16]), secret(2).public());
    let cancel = family.sign(&secret(2), JobFamilyRecord::Cancel(family.cancel(&spec)));
    let spec = family.sign(&secret(2), JobFamilyRecord::Spec(Box::new(spec)));

    let waiting = append_record(&ctx, &family, cancel.clone()).await;
    let need = PendingNeed::Evidence(JobRecordKind::Spec);
    assert_eq!(waiting, Admission::Pending(need));
    assert!(!flagged(&ctx).await);
    let pulled = append_record(&ctx, &family, spec).await;
    assert_eq!(pulled, Admission::Authentic);
    let again = append_record(&ctx, &family, cancel).await;
    assert_eq!(again, Admission::Duplicate);
    let serving = Some((family.target.public(), REALM));
    drive(
        CancelRunsOperation::new(family.family(), serving, 5_000),
        &ctx,
    )
    .await
    .expect("the runs stop");
    assert!(flagged(&ctx).await);
}

#[tokio::test]
async fn duplicate_cancel_recovers() {
    let family = Family::new([48u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    // The record committed, but its physical side effect did not run.
    store_cancel(&ctx, &family).await;
    assert!(!flagged(&ctx).await);

    let ctx = Arc::new(ctx);
    admit_cancel(&ctx, &family).await;

    assert!(flagged(&ctx).await);
}

#[tokio::test]
async fn cancelled_launch_flagged() {
    // A cancel recorded before the launch's row exists flags the row its reservation inserts,
    // so the queued execution is never claimed.
    let family = Family::new([52u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    store_cancel(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;

    assert!(flagged(&ctx).await);
}

#[tokio::test]
async fn replay_cancel_recovers() {
    let family = Family::new([49u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    store_cancel(&ctx, &family).await;
    assert!(!flagged(&ctx).await);
    let launch = family.launch(&family.spec(), family.holder.public(), 0);
    let ctx = Arc::new(ctx);

    let accepted = admit_launch(
        &ctx,
        LaunchFrame::new(family.sign(&family.holder, JobFamilyRecord::Launch(Box::new(launch))))
            .unwrap(),
    )
    .await
    .expect("replay decides")
    .expect("stored receipt answers");

    assert!(flagged(&ctx).await);
    assert!(
        matches!(&accepted.envelope().record, JobFamilyRecord::Receipt(stored) if stored.execution_id == receipt.execution_id)
    );
}

#[tokio::test]
async fn winner_cancel_recovers() {
    let family = Family::new([50u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let (launch, _) = seed(&ctx, &family).await;
    let ctx = Arc::new(ctx);
    let mut winner = config(&family, &launch, 1, envelope(4));
    winner.record.state = JobState::Running;
    let accepted = commit_receipt(&ctx, winner, &launch)
        .await
        .unwrap()
        .unwrap();
    store_cancel(&ctx, &family).await;

    // Only a concurrent commit conflicts, so the lost race is injected here.
    let raced = commit_with(
        &ctx,
        config(&family, &launch, 2, envelope(4)),
        &launch,
        |_| async { Err(LifecycleError::Storage(StorageError::TransactionConflict)) },
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(accepted, raced);
    let record = read_job_record(&ctx, JobId::from_bytes([1u8; 16]), None)
        .await
        .unwrap()
        .unwrap();
    assert!(record.cancel_requested);
    assert!(
        read_job_record(&ctx, JobId::from_bytes([2u8; 16]), None)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn late_cancel_flags() {
    // The cancel is admitted while the launch is still being decided, so it
    // finds no receipt to stop; the committed launch must flag its own row.
    let family = Family::new([45u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let (launch, _) = seed(&ctx, &family).await;
    let ctx = Arc::new(ctx);
    admit_cancel(&ctx, &family).await;

    commit_receipt(&ctx, config(&family, &launch, 1, envelope(4)), &launch)
        .await
        .expect("commit decides")
        .expect("receipt commits");

    let record = read_job_record(&ctx, JobId::from_bytes([1u8; 16]), None)
        .await
        .expect("physical row read")
        .expect("physical row exists");
    assert!(record.cancel_requested);
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 0);
    let updates = drive(
        LoadFamilyOperation::kind(family.family(), JobRecordKind::Update),
        &ctx,
    )
    .await
    .unwrap();
    assert!(updates.iter().any(|envelope| matches!(
        &envelope.record,
        JobFamilyRecord::Update(update) if update.state == PhysicalExecutionState::Cancelled
    )));
}

#[tokio::test]
async fn remote_run_untouched() {
    // Another node's execution is stopped by the network cancel only: a holder
    // that runs nothing must not flag a row it does not execute.
    let family = Family::new([44u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.target).await;
    let receipt = seed_family(&ctx, &family).await;
    reserve_execution(&ctx, &family, &receipt).await;
    let spec = family.spec();
    let (_holder_dir, holder_ctx) = node_context(&family, &family.holder).await;
    let holder_ctx = DriverContext {
        storage_handle: ctx.storage_handle.clone(),
        ..holder_ctx
    };

    cancel_family(&holder_ctx, &auth(user()), spec.job_id, None)
        .await
        .expect("alias names a family")
        .expect("cancellation publishes");

    assert!(!flagged(&ctx).await);
}

#[tokio::test]
async fn deletion_hides_family() {
    // Once its submitter deleted the run, a read by id answers absent; nobody else may delete.
    use super::family_report;
    use super::publish_deletion;
    use crate::jobs::route::JobRouteError;
    let family = Family::new([43u8; 32]);
    let (_dir, ctx) = node_context(&family, &family.holder).await;
    seed_family(&ctx, &family).await;
    let job_id = family.spec().job_id;
    let owner = auth(user());
    let read = || family_report(&ctx, &owner, job_id);
    assert!(matches!(read().await, Some(Ok(_))));
    let stranger = auth(UserId::local(ulid::Ulid::from_bytes([44; 16]), REALM));
    let refused = publish_deletion(&ctx, &stranger, job_id).await;
    assert_eq!(refused, Err(JobRouteError::NotFound));
    assert!(matches!(read().await, Some(Ok(_))));

    publish_deletion(&ctx, &owner, job_id)
        .await
        .expect("deletion publishes");
    assert!(matches!(read().await, Some(Err(JobRouteError::NotFound))));
}

#[tokio::test]
async fn unrecorded_deletion_kept() {
    // A node that cannot record the deletion in the run's family keeps the run, so a retried
    // delete records it again; a holder records it before the run goes.
    use crate::jobs::job::reads::tests::delete_owned_run;
    use crate::jobs::store::RunDelete;
    use aruna_core::structs::execution::job::input::{ComputeResources, ExecutionSpec, JobPayload};
    use aruna_core::structs::execution::job::local::JobRecord;
    use aruna_test_harness::jobs::insert_job;
    let family = Family::new([45u8; 32]);
    let job_id = family.spec().job_id;
    let finished = |node| {
        let spec = ExecutionSpec {
            group_id: ulid::Ulid::from_bytes([2u8; 16]),
            name: None,
            description: None,
            tags: Default::default(),
            image: "alpine:3".to_string(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            backend: None,
            inputs: Vec::new(),
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: Default::default(),
            target_node_id: None,
            table_job: None,
        };
        let payload = JobPayload::Execution(spec);
        let mut record = JobRecord::new(job_id, payload, user(), node, 1_000, 1_000, None);
        record.state = JobState::Succeeded;
        record.finished_at_ms = Some(2_000);
        record
    };
    let owner = auth(user());

    let outsider = secret(9);
    let (_dir, ctx) = node_context(&family, &outsider).await;
    seed_family(&ctx, &family).await;
    insert_job(&ctx, &finished(outsider.public()))
        .await
        .expect("run row written");
    let kept = delete_owned_run(&ctx, &owner, job_id)
        .await
        .expect("delete runs");
    assert!(matches!(kept, RunDelete::Unrecorded(_)), "{kept:?}");
    let row = read_job_record(&ctx, job_id, None).await;
    assert!(row.expect("run row read").is_some());

    let (_dir, ctx) = node_context(&family, &family.holder).await;
    seed_family(&ctx, &family).await;
    insert_job(&ctx, &finished(family.holder.public()))
        .await
        .expect("run row written");
    let deleted = delete_owned_run(&ctx, &owner, job_id)
        .await
        .expect("delete runs");
    assert_eq!(deleted, RunDelete::Deleted);
    let cancels = drive(
        LoadFamilyOperation::kind(family.family(), JobRecordKind::Cancel),
        &ctx,
    )
    .await;
    assert_eq!(cancels.expect("cancel records load").len(), 1);
}
