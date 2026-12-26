//! Tests two admissions racing one target, so the loser answers from the winning receipt.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::sync::Arc;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::compute::ResourceEnvelope;
use aruna_core::effects::{JobRecordFrame, ReceiptFrame};
use aruna_core::events::LaunchDecline;
use aruna_core::keyspaces::{FAMILY_RECORD_KEYSPACE, JOB_RESERVATION_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, JobRecordBody, JobRecordKind, LaunchIntent, PhysicalExecutionState,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::execution::job::record_keys::kind_prefix;
use aruna_core::types::Key;
use tokio::sync::Barrier;
use ulid::Ulid;

use super::{resources, settle};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::launch_admit::{
    CommitReceiptOperation, CommitVerdict, SettleLaunchOperation, classify, existing_receipt,
};
use crate::jobs::lifecycle::reservation::{ReleaseExecutionOperation, ReserveExecutionConfig};
use crate::jobs::records::append::{AppendRecordConfig, AppendRecordOperation, RecordOrigin};
use crate::jobs::records::family::LoadFamilyOperation;
use crate::tests::records::{Family, REALM, context};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::scan::iter_prefix_page;
use aruna_test_harness::jobs::read_job_record;

pub(super) fn envelope(max_concurrent: u32) -> ResourceEnvelope {
    ResourceEnvelope {
        max_cpu_cores: Some(8),
        max_ram_bytes: Some(8_192),
        max_disk_bytes: Some(16_384),
        max_concurrent: Some(max_concurrent),
    }
}

/// The physical job one caller mints for itself, distinct per caller so only
/// the committed one leaves a local row behind.
fn physical(execution: u8) -> JobId {
    JobId::from_bytes([execution; 16])
}

/// Stores the spec, claim, budget, and two launches a receipt may chain to.
pub(super) async fn seed(ctx: &DriverContext, family: &Family) -> (LaunchIntent, LaunchIntent) {
    let spec = family.spec();
    let first = family.launch(&spec, family.holder.public(), 0);
    let second = family.launch(&spec, family.holder.public(), 1);
    for record in [
        JobFamilyRecord::Spec(Box::new(spec.clone())),
        JobFamilyRecord::Claim(family.claim(&spec)),
        JobFamilyRecord::Budget(family.budget(&spec, family.holder.public())),
        JobFamilyRecord::Launch(Box::new(first.clone())),
        JobFamilyRecord::Launch(Box::new(second.clone())),
    ] {
        let frame =
            JobRecordFrame::new(family.sign(&family.holder, record)).expect("bounded record");
        drive(
            AppendRecordOperation::new(AppendRecordConfig {
                realm_id: REALM,
                local_node_id: family.holder.public(),
                record: frame,
                local: None,
                origin: RecordOrigin::Local,
                now_ms: 3_000,
            }),
            ctx,
        )
        .await
        .expect("append completes");
    }
    (first, second)
}

pub(super) fn config(
    family: &Family,
    launch: &LaunchIntent,
    execution: u8,
    envelope: ResourceEnvelope,
) -> ReserveExecutionConfig {
    let mut receipt = family.receipt(launch, execution);
    receipt.physical_job_id = physical(execution);
    let frame = JobRecordFrame::new(family.sign(
        &family.target,
        JobFamilyRecord::Receipt(Box::new(receipt.clone())),
    ))
    .expect("bounded receipt");
    let spec = family.spec();
    let record = JobRecord::new(
        physical(execution),
        JobPayload::Execution(spec.payload),
        spec.created_by,
        family.target.public(),
        4_000,
        4_000,
        None,
    );
    ReserveExecutionConfig {
        realm_id: REALM,
        local_node_id: family.target.public(),
        envelope,
        receipt: frame,
        launch: Box::new(launch.clone()),
        job_id: physical(execution),
        logical_job_id: receipt.job_id,
        execution_id: receipt.execution_id,
        resources: resources(),
        subject_generation: receipt.subject_generation,
        subject_digest: receipt.subject_digest,
        config_generation: receipt.config_generation,
        config_digest: receipt.config_digest,
        record: Box::new(record),
        now_ms: 4_000,
        fence: None,
    }
}

/// Commits one stored receipt with its reservation, as a target does for an offer.
pub(super) async fn commit_receipt(
    ctx: &Arc<DriverContext>,
    config: ReserveExecutionConfig,
    launch: &LaunchIntent,
) -> Option<Result<ReceiptFrame, LaunchDecline>> {
    let commit = CommitReceiptOperation::new(config, launch.clone());
    let answer = drive(commit, ctx.as_ref()).await.ok()?;
    settle(ctx, answer).await
}

/// Commits one stored receipt with `reserve` answering every reservation attempt, the way the
/// runner would answer the commit operation's other calls.
pub(super) async fn commit_with<F, Fut>(
    ctx: &Arc<DriverContext>,
    config: ReserveExecutionConfig,
    launch: &LaunchIntent,
    mut reserve: F,
) -> Option<Result<ReceiptFrame, LaunchDecline>>
where
    F: FnMut(ReserveExecutionConfig) -> Fut,
    Fut: Future<Output = Result<Ulid, LifecycleError>>,
{
    enum Waiting {
        Reserve,
        Receipts(CommitVerdict),
        Settle(Result<ReceiptFrame, LaunchDecline>),
    }
    let family = config.receipt.envelope().family();
    let mut commit = CommitReceiptOperation::new(config.clone(), launch.clone());
    let mut turn = commit.first();
    let mut waiting = Waiting::Reserve;
    loop {
        match turn {
            Ok(Next::Done(answer)) => return settle(ctx, answer).await,
            Ok(Next::Call(IoCall::Child(_))) => {}
            // A retry waits its backoff first; the wake answers it at once here.
            Ok(Next::Call(IoCall::Delay(_))) => {
                turn = commit.next(IoResult::Woke);
                continue;
            }
            Ok(other) => panic!("unexpected turn {other:?}"),
            Err(_) => return None,
        }
        let answer = match waiting {
            Waiting::Reserve => {
                let reserved = reserve(config.clone()).await;
                waiting = match &reserved {
                    Ok(_) => Waiting::Settle(
                        ReceiptFrame::new(config.receipt.envelope().clone())
                            .map_err(|_| LaunchDecline::Unauthorized),
                    ),
                    Err(error) => Waiting::Receipts(classify(error)),
                };
                if let Waiting::Receipts(CommitVerdict::Retry) = waiting {
                    waiting = Waiting::Reserve;
                }
                IoResult::Child(ChildOutcome::new(reserved))
            }
            Waiting::Receipts(verdict) => {
                let read = LoadFamilyOperation::kind(family, JobRecordKind::Receipt);
                let records = drive(read, ctx.as_ref()).await;
                let found = records
                    .as_ref()
                    .ok()
                    .and_then(|records| existing_receipt(records, launch));
                waiting = match found {
                    Some(found) => Waiting::Settle(found),
                    None if verdict == CommitVerdict::Raced => Waiting::Reserve,
                    None => Waiting::Receipts(verdict),
                };
                IoResult::Child(ChildOutcome::new(records))
            }
            Waiting::Settle(decision) => {
                let settled = drive(SettleLaunchOperation::new(decision), ctx.as_ref()).await;
                waiting = Waiting::Reserve;
                IoResult::Child(ChildOutcome::new(settled))
            }
        };
        turn = commit.next(answer);
    }
}

/// One admission that starts only once the other one is ready to start too.
async fn admit(
    ctx: &Arc<DriverContext>,
    barrier: &Barrier,
    config: ReserveExecutionConfig,
    launch: &LaunchIntent,
) -> Option<Result<ReceiptFrame, LaunchDecline>> {
    barrier.wait().await;
    commit_receipt(ctx, config, launch).await
}

pub(super) async fn rows(
    ctx: &DriverContext,
    key_space: &'static str,
    prefix: Option<Key>,
) -> usize {
    iter_prefix_page(&ctx.storage_handle, key_space, prefix, None, 64, None)
        .await
        .expect("row scan")
        .0
        .len()
}

pub(super) async fn receipts(ctx: &DriverContext, family: &Family) -> usize {
    let prefix = kind_prefix(&family.family(), JobRecordKind::Receipt);
    rows(ctx, FAMILY_RECORD_KEYSPACE, Some(prefix)).await
}

/// Whether exactly one of the two minted physical jobs became durable.
pub(super) async fn minted(ctx: &DriverContext) -> usize {
    let mut count = 0;
    for execution in [1u8, 2u8] {
        if read_job_record(ctx, physical(execution), None)
            .await
            .expect("job row read")
            .is_some()
        {
            count += 1;
        }
    }
    count
}

#[tokio::test]
async fn admits_launch_once() {
    // One launch offered twice may commit only one execution, and both callers
    // must answer with the receipt that actually committed.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (launch, _) = seed(&ctx, &family).await;
    let barrier = Barrier::new(2);

    let (first, second) = tokio::join!(
        admit(
            &ctx,
            &barrier,
            config(&family, &launch, 1, envelope(4)),
            &launch
        ),
        admit(
            &ctx,
            &barrier,
            config(&family, &launch, 2, envelope(4)),
            &launch
        ),
    );

    let first = first.expect("first offer is decided").expect("admitted");
    let second = second.expect("second offer is decided").expect("admitted");
    assert_eq!(first.envelope().digest(), second.envelope().digest());
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 1);
    assert_eq!(receipts(&ctx, &family).await, 1);
    assert_eq!(minted(&ctx).await, 1);
}

#[tokio::test]
async fn admits_both_launches() {
    // Two launches of different families race the same commit; the loser retries
    // and is admitted on its own capacity.
    let first_family = Family::new([2u8; 32]);
    let second_family = Family::new([22u8; 32]);
    let (_dir, ctx) = context(&first_family.config, first_family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (first_launch, _) = seed(&ctx, &first_family).await;
    let (second_launch, _) = seed(&ctx, &second_family).await;
    let barrier = Barrier::new(2);

    let (first, second) = tokio::join!(
        admit(
            &ctx,
            &barrier,
            config(&first_family, &first_launch, 1, envelope(4)),
            &first_launch
        ),
        admit(
            &ctx,
            &barrier,
            config(&second_family, &second_launch, 2, envelope(4)),
            &second_launch
        ),
    );

    assert!(first.expect("first offer is decided").is_ok());
    assert!(second.expect("second offer is decided").is_ok());
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 2);
    assert_eq!(receipts(&ctx, &first_family).await, 1);
    assert_eq!(receipts(&ctx, &second_family).await, 1);
    assert_eq!(minted(&ctx).await, 2);
}

// Two offers of the same family at once commit only one execution here; a second offer of the
// same launch returns the winning receipt even without an overlapping transaction conflict.
#[tokio::test]
async fn declines_concurrent_family() {
    let family = Family::new([23u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (first_launch, second_launch) = seed(&ctx, &family).await;
    let barrier = Barrier::new(2);

    let (first, second) = tokio::join!(
        admit(
            &ctx,
            &barrier,
            config(&family, &first_launch, 1, envelope(4)),
            &first_launch
        ),
        admit(
            &ctx,
            &barrier,
            config(&family, &second_launch, 2, envelope(4)),
            &second_launch
        ),
    );

    let decided = [
        first.expect("first offer is decided"),
        second.expect("second offer is decided"),
    ];
    assert_eq!(decided.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(
        decided
            .iter()
            .any(|result| matches!(result, Err(LaunchDecline::AlreadyRunning)))
    );
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 1);
    assert_eq!(receipts(&ctx, &family).await, 1);
    assert_eq!(minted(&ctx).await, 1);

    let family = Family::new([24u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (launch, _) = seed(&ctx, &family).await;
    let winner = commit_receipt(&ctx, config(&family, &launch, 1, envelope(4)), &launch)
        .await
        .expect("first decides")
        .expect("first commits");
    let late = commit_receipt(&ctx, config(&family, &launch, 2, envelope(4)), &launch)
        .await
        .expect("late decides")
        .expect("late returns winner");
    assert_eq!(winner.envelope().digest(), late.envelope().digest());
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 1);
    assert_eq!(receipts(&ctx, &family).await, 1);
    assert_eq!(minted(&ctx).await, 1);
}

// After a prior execution on this node ended with a retryable error and released its hold,
// another launch of the same family is still admitted here.
#[tokio::test]
async fn retries_after_error() {
    let family = Family::new([25u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (first_launch, second_launch) = seed(&ctx, &family).await;
    let first = commit_receipt(
        &ctx,
        config(&family, &first_launch, 1, envelope(4)),
        &first_launch,
    )
    .await
    .expect("first decides")
    .expect("first commits");
    let JobFamilyRecord::Receipt(receipt) = &first.envelope().record else {
        panic!("expected receipt");
    };
    let update = family.update(
        receipt,
        0,
        receipt.digest().expect("receipt digest"),
        PhysicalExecutionState::Error,
        None,
    );
    let frame =
        JobRecordFrame::new(family.sign(&family.target, JobFamilyRecord::Update(Box::new(update))))
            .expect("bounded update");
    drive(
        AppendRecordOperation::new(AppendRecordConfig {
            realm_id: REALM,
            local_node_id: family.target.public(),
            record: frame,
            local: None,
            origin: RecordOrigin::Local,
            now_ms: 4_100,
        }),
        ctx.as_ref(),
    )
    .await
    .expect("error update commits");
    drive(
        ReleaseExecutionOperation::new(receipt.execution_id),
        ctx.as_ref(),
    )
    .await
    .expect("reservation releases");

    let second = commit_receipt(
        &ctx,
        config(&family, &second_launch, 2, envelope(4)),
        &second_launch,
    )
    .await
    .expect("second decides");
    assert!(second.is_ok());
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 1);
    assert_eq!(receipts(&ctx, &family).await, 2);
}

#[tokio::test]
async fn declines_over_capacity() {
    // With room for one execution the loser must be refused for capacity, which
    // is the one verdict a full backend may report.
    let family = Family::new([3u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let ctx = Arc::new(ctx);
    let (first_launch, second_launch) = seed(&ctx, &family).await;
    let barrier = Barrier::new(2);

    let (first, second) = tokio::join!(
        admit(
            &ctx,
            &barrier,
            config(&family, &first_launch, 1, envelope(1)),
            &first_launch
        ),
        admit(
            &ctx,
            &barrier,
            config(&family, &second_launch, 2, envelope(1)),
            &second_launch
        ),
    );

    let decided: Vec<Result<ReceiptFrame, LaunchDecline>> = vec![
        first.expect("first offer is decided"),
        second.expect("second offer is decided"),
    ];
    assert_eq!(decided.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(
        decided
            .iter()
            .any(|result| matches!(result, Err(LaunchDecline::Capacity)))
    );
    assert_eq!(rows(&ctx, JOB_RESERVATION_KEYSPACE, None).await, 1);
    assert_eq!(minted(&ctx).await, 1);
}
