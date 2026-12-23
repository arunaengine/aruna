//! Tests work rows: adoption, conflicts and dispatch; settlement before the job is pruned; how
//! long settled rows stay; and the cancel a removed install's work gets first.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{JobPayload, PluginWorkAction};
use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_core::user::id::UserId;

use super::*;
use crate::plugins::calls::*;
use crate::plugins::rows::page_call;
use crate::plugins::rows::read_call;
use crate::plugins::rows::tests::{page_result, values_result};
use crate::plugins::test_support::edit_work;
use aruna_core::install_work::task_key;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_runner::driver::drive;
use aruna_test_harness::plugins::Fixture;
use aruna_test_harness::plugins::artifacts::installed;
use aruna_test_harness::plugins::rows::Txn;

const SOURCE: &str = "/realm/g/group/data/node/in/a.txt";
const TARGET: &str = "/realm/g/group/data/node/out/a.txt";

pub(crate) fn proposed(install: &PluginInstall, digest: u8) -> WorkRow {
    let mut row = WorkRow::reserved(
        install,
        WorkKind::Copy,
        (Ulid::generate(), Ulid::generate()),
        1,
    );
    row.source = Some(SOURCE.into());
    row.target = Some(TARGET.into());
    row.digest = [digest; 32];
    row.version_id = Some(Ulid::generate());
    row
}

/// The identity of call `ordinal` of one fixed run.
fn call(ordinal: u32) -> Identity {
    Identity::Call {
        run_id: Ulid::from_parts(9, 9),
        ordinal,
    }
}

fn job(nonce: u64) -> JobId {
    let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap();
    JobId::from_parts(1_700_000_000_000, handle, BucketId::new(0).unwrap(), nonce).unwrap()
}

#[tokio::test]
async fn repeated_call_adopts() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let identity = call(1);
    let first = proposed(&install, 1);
    let reserved = drive(
        reserve((&install, &identity), first.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await;
    assert_eq!(reserved, Ok((first.clone(), Reserve::Fresh)));
    // A rerun of the call mints new ids, but the stored ones answer.
    let again = drive(
        reserve((&install, &identity), proposed(&install, 1), None).unwrap(),
        &fixture.ctx,
    )
    .await;
    assert_eq!(again, Ok((first.clone(), Reserve::Earlier)));
    let other = drive(
        reserve((&install, &identity), proposed(&install, 2), None).unwrap(),
        &fixture.ctx,
    )
    .await;
    assert_eq!(other, Err(WorkError::Conflict));
    let next = drive(
        reserve((&install, &call(3)), proposed(&install, 2), None).unwrap(),
        &fixture.ctx,
    )
    .await;
    assert_eq!(next.map(|(_, reserve)| reserve), Ok(Reserve::Fresh));
    let found = drive(read_work(install.install_id, first.work_id), &fixture.ctx).await;
    assert_eq!(found, Ok(Some(first)));
    let missing = drive(
        read_work(install.install_id, Ulid::generate()),
        &fixture.ctx,
    )
    .await;
    assert_eq!(missing, Ok(None));
}

#[tokio::test]
async fn reinstall_adopts_nothing() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let identity = call(1);
    let first = proposed(&install, 1);
    drive(
        reserve((&install, &identity), first.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let mut reinstalled = install.clone();
    reinstalled.account = UserId::local(Ulid::generate(), install.account.realm_id);
    let other = proposed(&install, 2);
    let second = call(2);
    drive(
        reserve((&install, &second), other.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let fresh = proposed(&reinstalled, 1);
    let reserved = drive(
        reserve((&reinstalled, &identity), fresh.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await;
    assert_eq!(reserved, Ok((fresh.clone(), Reserve::Fresh)));
    let former = index_key(install.install_id, first.work_id);
    let txn = Txn::direct(&fixture.ctx);
    let former = txn.read(PLUGIN_WORK_KEYSPACE, &former).await;
    assert_eq!(former, Ok(None), "the former index goes with its row");
    // Paging one row at a time lists each live row once, in order, and nothing of the former.
    let (mut listed, mut after) = (Vec::new(), None);
    loop {
        let page = drive(list_work(install.install_id, after, 1), &fixture.ctx).await;
        let (rows, next) = page.unwrap();
        listed.extend(rows.into_iter().map(|row| row.work_id));
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    // Rows are listed by work id, which orders ids of one millisecond at random.
    let mut live = [other.work_id, fresh.work_id];
    live.sort();
    assert_eq!(listed, live);
}

#[tokio::test]
async fn dispatch_records_once() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    let identity = call(1);
    drive(
        reserve((&install, &identity), row.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let ids = (install.install_id, row.work_id);
    let first = drive(
        update_work(ids, WorkChange::Dispatched(job(1))),
        &fixture.ctx,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (first.state, first.job),
        (WorkState::Dispatched, Some(job(1)))
    );
    let later = drive(
        update_work(ids, WorkChange::Dispatched(job(2))),
        &fixture.ctx,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(later.job, Some(job(1)));
    let gone = drive(
        update_work(
            (install.install_id, Ulid::generate()),
            WorkChange::Dispatched(job(3)),
        ),
        &fixture.ctx,
    )
    .await;
    assert_eq!(gone, Ok(None));
}

fn record(spec: PluginWorkSpec, job: JobId, state: JobState) -> JobRecord {
    let account = UserId::local(Ulid::from_parts(1, 1), spec.realm_id);
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let payload = aruna_core::structs::execution::job::input::JobPayload::PluginWork(spec);
    let mut record = JobRecord::new(job, payload, account, node, 1, 1, None);
    record.state = state;
    record
}

fn spec_of(install: &PluginInstall, row: &WorkRow) -> PluginWorkSpec {
    PluginWorkSpec {
        realm_id: install.account.realm_id,
        install_id: install.install_id,
        work_id: row.work_id,
        group_id: install.group_id,
        action: aruna_core::structs::execution::job::input::PluginWorkAction::Copy {
            source: "a".into(),
            source_version: None,
            target: "b".into(),
            version_id: Ulid::generate(),
        },
    }
}

#[tokio::test]
async fn summary_follows_job() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    let mut job_record = record(spec_of(&install, &row), job(1), JobState::Running);
    assert_eq!(summary_of(Some(&job_record)), None);
    job_record.state = JobState::Indeterminate;
    assert_eq!(summary_of(Some(&job_record)), None);
    job_record.locally_exhausted = true;
    let unknown = summary_of(Some(&job_record)).unwrap();
    assert_eq!(unknown.state, FinalState::Unknown);
    job_record.state = JobState::Succeeded;
    let version = Ulid::generate();
    job_record.result = Some(JobResultPayload::PluginWork {
        bytes: 12,
        version_id: Some(version),
    });
    let done = summary_of(Some(&job_record)).unwrap();
    assert_eq!(
        (done.state, done.bytes, done.version_id),
        (FinalState::Succeeded, Some(12), Some(version))
    );
    let gone = summary_of(None).unwrap();
    assert_eq!(gone.state, FinalState::Unknown);
}

/// A due plugin work job of one fixed install.
fn due_work(seq: u64) -> (JobId, JobPayload) {
    let spec = PluginWorkSpec {
        realm_id: RealmId::from_bytes([1u8; 32]),
        install_id: Ulid::from_parts(1, 1),
        work_id: Ulid::from_parts(2, seq as u128),
        group_id: Ulid::from_parts(4, 4),
        action: PluginWorkAction::Copy {
            source: "a".into(),
            source_version: None,
            target: "b".into(),
            version_id: Ulid::from_parts(3, seq as u128),
        },
    };
    (job(seq), JobPayload::PluginWork(spec))
}

#[test]
fn prune_keeps_held() {
    let mut prune = PruneKeepingWork::new(10);
    prune.stamp(50);
    prune.stamp(60);
    assert_eq!(prune.now(), 50, "both steps use the start");
    let is_child = |next: &PruneNext| matches!(next, Ok(Next::Call(IoCall::Child(_))));
    assert!(is_child(&prune.first()), "the due jobs come first");
    let due = DueJobs {
        jobs: vec![due_work(1), due_work(2)],
        after: None,
    };
    let read = IoResult::Child(ChildOutcome::new(Ok::<_, PruneError>(due)));
    assert!(is_child(&prune.next(read)));
    assert_eq!(prune.phase, KeepPhase::Holds(job(1)));
    let held = IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>(true)));
    assert!(is_child(&prune.next(held)));
    assert_eq!(prune.phase, KeepPhase::Holds(job(2)));
    assert_eq!(prune.kept, BTreeSet::from([job(1)]));
    let settled = IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>(false)));
    assert!(is_child(&prune.next(settled)));
    assert_eq!(prune.phase, KeepPhase::Prune);
    let outcome = JobPruneOutcome {
        pruned: 1,
        ..JobPruneOutcome::default()
    };
    let done = IoResult::Child(ChildOutcome::new(Ok::<_, PruneError>(outcome)));
    let pruned = prune.next(done).unwrap();
    assert!(matches!(
        pruned,
        Next::Done(JobPruneOutcome { pruned: 1, .. })
    ));
}

#[test]
fn held_front_continues() {
    // Held jobs fill a whole window, so the check goes on after it before anything is pruned.
    let mut prune = PruneKeepingWork::new(1);
    prune.first().unwrap();
    let after = Some(Key::from(b"window".to_vec()));
    let jobs = (1..=4).map(due_work).collect();
    let window = Ok::<_, PruneError>(DueJobs { jobs, after });
    prune
        .next(IoResult::Child(ChildOutcome::new(window)))
        .unwrap();
    for _ in 1..=4 {
        assert!(matches!(prune.phase, KeepPhase::Holds(_)));
        let held = IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>(true)));
        prune.next(held).unwrap();
    }
    assert_eq!(prune.phase, KeepPhase::Due, "the next window comes first");
    let window = Ok::<_, PruneError>(DueJobs {
        jobs: vec![due_work(5)],
        after: None,
    });
    prune
        .next(IoResult::Child(ChildOutcome::new(window)))
        .unwrap();
    let settled = IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>(false)));
    prune.next(settled).unwrap();
    assert_eq!(prune.phase, KeepPhase::Prune);
}

#[test]
fn prune_refuses_failure() {
    let mut prune = PruneKeepingWork::new(10);
    prune.first().unwrap();
    let due = DueJobs {
        jobs: vec![due_work(1)],
        after: None,
    };
    let read = IoResult::Child(ChildOutcome::new(Ok::<_, PruneError>(due)));
    prune.next(read).unwrap();
    let failed = Err::<bool, _>(StoreError::Message("down".into()));
    let failed = prune.next(IoResult::Child(ChildOutcome::new(failed)));
    assert_eq!(failed, Err(PruneError("down".into())), "nothing is pruned");
}

#[tokio::test]
async fn settles_before_pruning() {
    // A finished job's row keeps its summary; until then the job record is held.
    use crate::jobs::JOB_PRUNE_PAGE;
    use aruna_test_harness::jobs::insert_job;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    let identity = call(1);
    drive(
        reserve((&install, &identity), row.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let ids = (install.install_id, row.work_id);
    drive(
        update_work(ids, WorkChange::Dispatched(job(1))),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let spec = spec_of(&install, &row);
    let mut job_record = record(spec.clone(), job(1), JobState::Running);
    insert_job(&fixture.ctx, &job_record).await.unwrap();
    assert_eq!(settle_work(&fixture.ctx, 5).await, Ok(0));
    assert_eq!(drive(holds_job(&spec), &fixture.ctx).await, Ok(true));
    // The job ended long ago, so its retention passed; the prune keeps it until the row settled.
    job_record.state = JobState::Failed;
    job_record.finished_at_ms = Some(1);
    insert_job(&fixture.ctx, &job_record).await.unwrap();
    let prune = PruneKeepingWork::new(JOB_PRUNE_PAGE);
    let pruned = drive(prune, &fixture.ctx).await.unwrap();
    assert_eq!(pruned.pruned, 0);
    assert_eq!(settle_work(&fixture.ctx, 5).await, Ok(1));
    let settled = drive(read_work(ids.0, ids.1), &fixture.ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.state, WorkState::Settled);
    assert_eq!(settled.settled_ms, Some(5));
    assert_eq!(
        settled.summary.map(|summary| summary.state),
        Some(FinalState::Failed)
    );
    assert_eq!(drive(holds_job(&spec), &fixture.ctx).await, Ok(false));
    assert_eq!(settle_work(&fixture.ctx, 6).await, Ok(0));
    let prune = PruneKeepingWork::new(JOB_PRUNE_PAGE);
    let pruned = drive(prune, &fixture.ctx).await.unwrap();
    assert_eq!(pruned.pruned, 1);
    // The job record is gone; the row still answers the paths, also from its summary.
    let read = drive(read_work(ids.0, ids.1), &fixture.ctx)
        .await
        .unwrap()
        .unwrap();
    let summary = read.summary.unwrap();
    assert_eq!(
        (read.source.as_deref(), read.target.as_deref()),
        (Some(SOURCE), Some(TARGET))
    );
    assert_eq!(
        (summary.source.as_deref(), summary.target.as_deref()),
        (Some(SOURCE), Some(TARGET))
    );
}

#[tokio::test]
async fn prunes_settled_rows() {
    // A settled row goes once it aged and its run is pruned, since no rerun can ask for it; until
    // then it answers its paths, also after its job record was pruned.
    use crate::jobs::JOB_PRUNE_PAGE;
    use aruna_core::plugin_runs::RUN_RETENTION_MS;
    use aruna_test_harness::jobs::insert_job;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let ctx = &fixture.ctx;
    let mut rows = Vec::new();
    for seq in [1, 2] {
        let run = aruna_test_harness::plugins::queued(install.install_id, seq);
        drive(crate::plugins::runs::admit(run.clone()), ctx)
            .await
            .unwrap();
        let identity = Identity::Call {
            run_id: run.run_id,
            ordinal: 0,
        };
        let row = proposed(&install, 1);
        drive(
            reserve((&install, &identity), row.clone(), None).unwrap(),
            ctx,
        )
        .await
        .unwrap();
        drive(
            update_work(
                (install.install_id, row.work_id),
                WorkChange::Dispatched(job(seq)),
            ),
            ctx,
        )
        .await
        .unwrap();
        let mut job_record = record(spec_of(&install, &row), job(seq), JobState::Succeeded);
        job_record.finished_at_ms = Some(1);
        insert_job(ctx, &job_record).await.unwrap();
        rows.push((run.run_id, row));
    }
    assert_eq!(settle_work(ctx, 1).await, Ok(2));
    let pruned = drive(PruneKeepingWork::new(JOB_PRUNE_PAGE), ctx)
        .await
        .unwrap();
    assert_eq!(pruned.pruned, 2);
    // Delivered as `job_finished`; an undelivered row is never pruned.
    for (_, row) in &rows {
        let delivered = edit_work(ctx, (install.install_id, row.work_id), |row| {
            row.notified = true;
        });
        delivered.await.unwrap();
    }
    let late = 1 + RUN_RETENTION_MS;
    assert_eq!(drive(prune_work(late - 1), ctx).await, Ok(0));
    // Both runs still exist, so a rerun could ask for the work again.
    assert_eq!(drive(prune_work(late), ctx).await, Ok(0));
    // The run prune removed the first run's record only.
    let key = run_key(install.install_id, rows[0].0);
    Txn::direct(ctx)
        .delete(PLUGIN_RUNS_KEYSPACE, vec![key])
        .await
        .unwrap();
    assert_eq!(drive(prune_work(late), ctx).await, Ok(1));
    let read = |row: &WorkRow| drive(read_work(install.install_id, row.work_id), ctx);
    assert_eq!(read(&rows[0].1).await, Ok(None));
    let kept = read(&rows[1].1).await.unwrap().unwrap();
    let summary = kept.summary.unwrap();
    assert_eq!(
        (summary.source.as_deref(), summary.target.as_deref()),
        (Some(SOURCE), Some(TARGET))
    );
}

#[tokio::test]
async fn removal_cancels_first() {
    // A removed install's running work is cancelled and its row stays until the job settled;
    // settled rows and work that never got a job go at once.
    use aruna_core::plugin_installs::InstallState;
    use aruna_test_harness::jobs::insert_job;
    use aruna_test_harness::jobs::read_job_record;
    use aruna_test_harness::plugins::edit_config;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let ctx = &fixture.ctx;
    let mut rows = Vec::new();
    // Calls 0, 1 and 2: running, settled and reserved work.
    for ordinal in 0..3 {
        let row = proposed(&install, 1);
        drive(
            reserve((&install, &call(ordinal)), row.clone(), None).unwrap(),
            ctx,
        )
        .await
        .unwrap();
        rows.push(row);
    }
    let ids = |row: &WorkRow| (install.install_id, row.work_id);
    drive(
        update_work(ids(&rows[0]), WorkChange::Dispatched(job(1))),
        ctx,
    )
    .await
    .unwrap();
    let job_record = record(spec_of(&install, &rows[0]), job(1), JobState::Queued);
    insert_job(ctx, &job_record).await.unwrap();
    let settle = |row: &mut WorkRow| row.state = WorkState::Settled;
    edit_work(ctx, ids(&rows[1]), settle).await.unwrap();
    let removing = |config: &mut RealmConfigDocument| {
        config.installs[0].state = InstallState::Removing;
    };
    edit_config(&fixture, removing).await;
    let config = crate::plugins::calls::read_config(ctx, fixture.actor.realm_id);
    let config = config.await.unwrap();
    assert_eq!(retire_work(ctx, &config, 5).await, Ok(2));
    let kept = drive(read_work(ids(&rows[0]).0, ids(&rows[0]).1), ctx).await;
    assert!(kept.unwrap().unwrap().cancel);
    let cancelled = read_job_record(ctx, job(1), None).await;
    assert_eq!(cancelled.unwrap().unwrap().state, JobState::Cancelled);
    // The job settled; its summary is kept, then the row goes.
    assert_eq!(retire_work(ctx, &config, 6).await, Ok(0));
    assert_eq!(settle_work(ctx, 7).await, Ok(1));
    assert_eq!(retire_work(ctx, &config, 8).await, Ok(1));
    assert_eq!(
        drive(read_work(ids(&rows[0]).0, ids(&rows[0]).1), ctx).await,
        Ok(None)
    );
}

fn finished(install: &PluginInstall, row: &WorkRow, job_id: JobId) -> JobRecord {
    let mut job_record = record(spec_of(install, row), job_id, JobState::Succeeded);
    job_record.created_by = install.account;
    job_record.dedup_key = Some(dedup_key(row.work_id));
    job_record
}

#[tokio::test]
async fn reserved_work_settles() {
    // The submission committed but its answer was lost, so the row stayed reserved; settling
    // finds the job by its dedup key without the call being repeated.
    use aruna_test_harness::jobs::insert_job;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    let identity = call(1);
    drive(
        reserve((&install, &identity), row.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let job_record = finished(&install, &row, job(1));
    insert_job(&fixture.ctx, &job_record).await.unwrap();
    let spec = spec_of(&install, &row);
    assert_eq!(drive(holds_job(&spec), &fixture.ctx).await, Ok(true));
    assert_eq!(settle_work(&fixture.ctx, 5).await, Ok(1));
    let settled = drive(read_work(install.install_id, row.work_id), &fixture.ctx).await;
    let settled = settled.unwrap().unwrap();
    assert_eq!(
        (settled.state, settled.job),
        (WorkState::Settled, Some(job(1)))
    );
    assert_eq!(drive(holds_job(&spec), &fixture.ctx).await, Ok(false));
}

// Work of an install that arrived after the upkeep's list was read is not retired.
#[tokio::test]
async fn late_install_works() {
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let mut listed = read_config(&fixture.ctx, fixture.actor.realm_id)
        .await
        .unwrap();
    listed.installs.clear();
    let row = proposed(&install, 1);
    let reserved = reserve((&install, &call(1)), row.clone(), None).unwrap();
    drive(reserved, &fixture.ctx).await.unwrap();
    assert_eq!(retire_work(&fixture.ctx, &listed, 5).await, Ok(0));
    let kept = drive(read_work(install.install_id, row.work_id), &fixture.ctx).await;
    assert_eq!(kept, Ok(Some(row)));
}

// Work whose job is submitted while the rows of its removed install go keeps its row, wherever
// that happens, so the job can still be settled or cancelled.
#[tokio::test]
async fn late_dispatch_kept() {
    use aruna_runner::testing::run_between;
    use aruna_test_harness::jobs::insert_job;
    use aruna_test_harness::plugins::edit_config;
    for at in 0.. {
        let fixture = Fixture::new().await;
        let install = installed(&fixture).await;
        let ctx = &fixture.ctx;
        let row = proposed(&install, 1);
        let reserved = reserve((&install, &call(1)), row.clone(), None).unwrap();
        drive(reserved, ctx).await.unwrap();
        edit_config(&fixture, |config| config.installs.clear()).await;
        let config = read_config(ctx, fixture.actor.realm_id).await.unwrap();
        let place = (install.install_id, row.work_id);
        let mut marked = None;
        let dispatch = async {
            let record = finished(&install, &row, job(1));
            insert_job(ctx, &record).await.unwrap();
            let change = update_work(place, WorkChange::Dispatched(job(1)));
            marked = drive(change, ctx).await.unwrap();
        };
        let retire = retire_work(ctx, &config, 5);
        let retired = run_between(&ctx.storage_handle, at, retire, dispatch).await;
        if retired.is_none() {
            assert!(at > 3, "the pass reads and deletes rows");
            return;
        }
        let left = drive(read_work(place.0, place.1), ctx).await.unwrap();
        assert_eq!(left, marked, "dispatched at call {at}");
    }
}

#[tokio::test]
async fn removal_keeps_finished() {
    // A removed install's reserved work whose job already finished keeps the job, settles, and
    // only then goes.
    use aruna_core::plugin_installs::InstallState;
    use aruna_test_harness::jobs::insert_job;
    use aruna_test_harness::plugins::edit_config;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let ctx = &fixture.ctx;
    let row = proposed(&install, 1);
    let identity = call(1);
    drive(
        reserve((&install, &identity), row.clone(), None).unwrap(),
        ctx,
    )
    .await
    .unwrap();
    insert_job(ctx, &finished(&install, &row, job(1)))
        .await
        .unwrap();
    let removing = |config: &mut RealmConfigDocument| {
        config.installs[0].state = InstallState::Removing;
    };
    edit_config(&fixture, removing).await;
    let config = crate::plugins::calls::read_config(ctx, fixture.actor.realm_id);
    let config = config.await.unwrap();
    assert_eq!(retire_work(ctx, &config, 5).await, Ok(0));
    let kept = drive(read_work(install.install_id, row.work_id), ctx).await;
    let kept = kept.unwrap().unwrap();
    assert_eq!(
        (kept.state, kept.job),
        (WorkState::Dispatched, Some(job(1)))
    );
    assert_eq!(settle_work(ctx, 6).await, Ok(1));
    assert_eq!(retire_work(ctx, &config, 7).await, Ok(1));
}

#[tokio::test]
async fn boundary_sends_once() {
    // A request that may not go twice is sent by the first attempt only; one that finds the
    // boundary left open stays undecided, one that finds the answer decides by it. A request
    // that may go twice sends again until it has an answer.
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    drive(
        reserve((&install, &call(1)), row.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let ids = (install.install_id, row.work_id);
    assert_eq!(
        drive(begin_send(ids, false), &fixture.ctx).await,
        Ok(Some(Send::Now))
    );
    assert_eq!(
        drive(begin_send(ids, false), &fixture.ctx).await,
        Ok(Some(Send::Undecided))
    );
    assert_eq!(
        drive(begin_send(ids, true), &fixture.ctx).await,
        Ok(Some(Send::Now))
    );
    let stored = drive(read_work(ids.0, ids.1), &fixture.ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.boundary, Some(SendBoundary::Sending { attempt: 2 }));
    let reply = Some(r#"{"status":201}"#.to_string());
    let sent = WorkChange::Sent {
        status: 201,
        reply: reply.clone(),
        bytes: 8,
        version: Ulid::nil(),
    };
    drive(update_work(ids, sent), &fixture.ctx).await.unwrap();
    let answered = Send::Answered {
        status: 201,
        reply: reply.clone(),
        bytes: 8,
        version: Ulid::nil(),
    };
    assert_eq!(
        drive(begin_send(ids, false), &fixture.ctx).await,
        Ok(Some(answered))
    );
    let gone = (install.install_id, Ulid::generate());
    assert_eq!(drive(begin_send(gone, false), &fixture.ctx).await, Ok(None));
}

#[tokio::test]
async fn settles_answer() {
    // A settled upload keeps its answer, so its status outlives the job record.
    use aruna_test_harness::jobs::insert_job;
    let fixture = Fixture::new().await;
    let install = installed(&fixture).await;
    let row = proposed(&install, 1);
    drive(
        reserve((&install, &call(1)), row.clone(), None).unwrap(),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let ids = (install.install_id, row.work_id);
    drive(
        update_work(ids, WorkChange::Dispatched(job(1))),
        &fixture.ctx,
    )
    .await
    .unwrap();
    let reply = Some(r#"{"status":201}"#.to_string());
    let sent = WorkChange::Sent {
        status: 201,
        reply: reply.clone(),
        bytes: 8,
        version: Ulid::nil(),
    };
    drive(update_work(ids, sent), &fixture.ctx).await.unwrap();
    let mut job_record = record(spec_of(&install, &row), job(1), JobState::Succeeded);
    job_record.finished_at_ms = Some(1);
    insert_job(&fixture.ctx, &job_record).await.unwrap();
    assert_eq!(settle_work(&fixture.ctx, 5).await, Ok(1));
    let settled = drive(read_work(ids.0, ids.1), &fixture.ctx)
        .await
        .unwrap()
        .unwrap();
    let summary = settled.summary.unwrap();
    assert_eq!((summary.status, summary.reply), (Some(201), reply));
}

/// A work row's index answer and row answer for `row` under `key`.
fn found(key: &[u8], row: &WorkRow) -> [IoResult; 2] {
    [
        values_result(vec![Some(key.to_vec())]),
        values_result(vec![Some(encode(row).unwrap())]),
    ]
}

#[test]
fn lookup_follows_index() {
    let install_id = Ulid::from_parts(1, 1);
    let mut row = WorkRow::reserved(
        &sample_install(install_id),
        WorkKind::Copy,
        (Ulid::nil(), Ulid::generate()),
        1,
    );
    row.work_id = Ulid::from_parts(2, 2);
    let mut lookup = WorkLookup::new(install_id, row.work_id);
    let index = index_key(install_id, row.work_id);
    assert_eq!(lookup.ask(), read_call(vec![(PLUGIN_WORK_KEYSPACE, index)]));
    let [by_index, by_key] = found(b"key", &row);
    let next = lookup.take(by_index).unwrap();
    assert_eq!(
        next,
        Found::Ask(read_call(vec![(PLUGIN_WORK_KEYSPACE, b"key".to_vec())]))
    );
    assert_eq!(
        lookup.take(by_key).unwrap(),
        Found::Row(Some((b"key".to_vec(), row.clone())))
    );
    // A missing index, and a row of another work under the key, find nothing.
    let mut gone = WorkLookup::new(install_id, row.work_id);
    assert_eq!(
        gone.take(values_result(vec![None])).unwrap(),
        Found::Row(None)
    );
    let mut other = WorkLookup::new(install_id, Ulid::from_parts(3, 3));
    let [by_index, by_key] = found(b"key", &row);
    other.take(by_index).unwrap();
    assert_eq!(other.take(by_key).unwrap(), Found::Row(None));
    assert!(other.take(IoResult::Done).is_err());
}

#[test]
fn send_boundary_decides() {
    let install_id = Ulid::from_parts(1, 1);
    let mut row = WorkRow::reserved(
        &sample_install(install_id),
        WorkKind::Upload,
        (Ulid::nil(), Ulid::generate()),
        1,
    );
    row.boundary = Some(SendBoundary::Sending { attempt: 1 });
    let ids = (install_id, row.work_id);
    // A begun send is undecided for a request that may not go twice.
    let mut once = BeginSend {
        lookup: WorkLookup::new(ids.0, ids.1),
        again: false,
        written: false,
    };
    let [by_index, by_key] = found(b"key", &row);
    once.first().unwrap();
    once.next(by_index).unwrap();
    assert_eq!(
        once.next(by_key).unwrap(),
        Next::Done(Some(Send::Undecided))
    );
    // One that may go twice moves the boundary to the next attempt first.
    let mut again = BeginSend {
        lookup: WorkLookup::new(ids.0, ids.1),
        again: true,
        written: false,
    };
    let [by_index, by_key] = found(b"key", &row);
    again.next(by_index).unwrap();
    let Next::Call(IoCall::Write(rows)) = again.next(by_key).unwrap() else {
        panic!("the boundary is written before sending");
    };
    let written: WorkRow = decode(&rows[0].2).unwrap();
    assert_eq!(written.boundary, Some(SendBoundary::Sending { attempt: 2 }));
    assert_eq!(
        again.next(IoResult::Done).unwrap(),
        Next::Done(Some(Send::Now))
    );
}

#[test]
fn reserve_decisions() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let row = proposed(&install, 1);
    let reserve_with = |row: WorkRow| reserve((&install, &call(0)), row, None).unwrap();
    // A row of the same account and digest is adopted without a write.
    let mut adopt = reserve_with(row.clone());
    assert!(matches!(
        adopt.first().unwrap(),
        Next::Call(IoCall::Read(_))
    ));
    let mut plan = ReserveWork {
        key: row_key(install.install_id, &call(0)).unwrap(),
        install_id: install.install_id,
        account: install.account,
        proposed: Some(Box::new(proposed(&install, 1))),
        mark: None,
        limit: None,
        phase: ReservePhase::Reading,
    };
    let stored = values_result(vec![Some(encode(&row).unwrap())]);
    assert_eq!(
        plan.next(stored).unwrap(),
        Next::Done((row.clone(), Reserve::Earlier))
    );
    let mut conflict = ReserveWork {
        proposed: Some(Box::new(proposed(&install, 2))),
        phase: ReservePhase::Reading,
        ..plan
    };
    let stored = values_result(vec![Some(encode(&row).unwrap())]);
    assert_eq!(conflict.next(stored), Err(WorkError::Conflict));
    // A new row writes its index, itself and its open index row.
    let mut fresh = ReserveWork {
        proposed: Some(Box::new(row.clone())),
        phase: ReservePhase::Reading,
        ..conflict
    };
    let Next::Call(IoCall::Write(rows)) = fresh.next(values_result(vec![None])).unwrap() else {
        panic!("a new row is written");
    };
    assert_eq!(rows.len(), 3);
    let key = row_key(install.install_id, &call(0)).unwrap();
    assert_eq!(rows[2], open_row(install.install_id, &row, &key));
    assert_eq!(
        fresh.next(IoResult::Done).unwrap(),
        Next::Done((row, Reserve::Fresh))
    );
}

#[test]
fn former_indexes_deleted() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let mut former = proposed(&install, 1);
    former.account = UserId::local(Ulid::from_parts(9, 9), install.account.realm_id);
    let mut replace = reserve((&install, &call(0)), proposed(&install, 1), None).unwrap();
    replace.first().unwrap();
    let keys = [
        index_key(install.install_id, former.work_id),
        open_key(install.install_id, former.work_id),
    ];
    let keys = keys.map(|key| (PLUGIN_WORK_KEYSPACE, key));
    let stored = values_result(vec![Some(encode(&former).unwrap())]);
    let deleted = Next::Call(delete_call(keys.into()));
    assert_eq!(replace.next(stored), Ok(deleted));
}

// A pruned task goes with its task row in the same delete, and each work counts once however
// many keys it has.
#[test]
fn task_row_pruned() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let (run_id, work_id) = (Ulid::from_parts(2, 2), Ulid::from_parts(3, 3));
    let mut row = WorkRow::reserved(&install, WorkKind::Recipe, (run_id, work_id), 1);
    (row.state, row.notified, row.settled_ms) = (WorkState::Settled, true, Some(1));
    let identity = Identity::Call { run_id, ordinal: 0 };
    let key = row_key(install.install_id, &identity).unwrap();
    let mut prune = prune_work(1 + RUN_RETENTION_MS);
    prune.first().unwrap();
    let scanned = page_result(vec![(key.clone(), encode(&row).unwrap())], None);
    assert!(matches!(
        prune.next(scanned),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let Ok(Next::Call(IoCall::Delete(keys))) = prune.next(values_result(vec![None])) else {
        panic!("the aged work is deleted");
    };
    let deleted: Vec<Vec<u8>> = keys.into_iter().map(|(_, key)| key.to_vec()).collect();
    let task = task_key(install.install_id, work_id);
    assert_eq!(
        deleted,
        vec![
            index_key(install.install_id, work_id),
            open_key(install.install_id, work_id),
            key,
            task,
        ]
    );
    assert_eq!(prune.next(IoResult::Done), Ok(Next::Done(1)));
}

pub(crate) fn sample_install(install_id: Ulid) -> PluginInstall {
    let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes([1u8; 32]);
    let node = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    PluginInstall {
        install_id,
        group_id: Ulid::from_parts(1, 9),
        plugin: "copier".into(),
        version: "0.1.0".into(),
        digest: format!("sha256:{}", "ab".repeat(32)),
        state: aruna_core::plugin_installs::InstallState::Active,
        paused: false,
        settings: "{}".into(),
        grants: Default::default(),
        account: UserId::local(install_id, realm_id),
        role_id: install_id,
        receiver: node,
        granted_by: UserId::local(Ulid::from_parts(1, 3), realm_id),
        request: String::new(),
        revision: 1,
        active_since_ms: Some(5),
        failed: None,
        prerequisites: Vec::new(),
        activated_by: Some(node),
        widened: None,
        secrets: Default::default(),
        requested_by: None,
        requested_at_ms: None,
    }
}

#[test]
fn change_applies_once() {
    let install_id = Ulid::from_parts(1, 1);
    let row = WorkRow::reserved(
        &sample_install(install_id),
        WorkKind::Copy,
        (Ulid::nil(), Ulid::generate()),
        1,
    );
    let mut plan = UpdateWork {
        lookup: WorkLookup::new(install_id, row.work_id),
        change: Some(WorkChange::Dispatched(job(1))),
        written: None,
    };
    plan.first().unwrap();
    let [by_index, by_key] = found(b"key", &row);
    plan.next(by_index).unwrap();
    let Next::Call(IoCall::Write(rows)) = plan.next(by_key).unwrap() else {
        panic!("the changed row is written");
    };
    let written: WorkRow = decode(&rows[0].2).unwrap();
    assert_eq!(
        (written.state, written.job),
        (WorkState::Dispatched, Some(job(1)))
    );
    assert_eq!(
        plan.next(IoResult::Done).unwrap(),
        Next::Done(Some(written))
    );
    // A gone row is not changed.
    let mut gone = UpdateWork {
        lookup: WorkLookup::new(install_id, row.work_id),
        change: Some(WorkChange::Reopened),
        written: None,
    };
    assert_eq!(
        gone.next(values_result(vec![None])).unwrap(),
        Next::Done(None)
    );
    // A later state keeps its job.
    let mut settled = row.clone();
    settled.state = WorkState::Settled;
    WorkChange::Dispatched(job(2)).apply(&mut settled);
    assert_eq!((settled.state, settled.job), (WorkState::Settled, None));
}

/// The open index row of `work` stored under `key`.
fn open_row(install_id: Ulid, work: &WorkRow, key: &[u8]) -> Row {
    let open = open_key(install_id, work.work_id);
    row(PLUGIN_WORK_KEYSPACE, open, key.to_vec())
}

#[test]
fn open_until_notified() {
    let mut work = proposed(&sample_install(Ulid::from_parts(1, 1)), 1);
    for state in [
        WorkState::Reserved,
        WorkState::Dispatched,
        WorkState::Settled,
    ] {
        work.state = state;
        assert!(work.is_open(), "{state:?} and not notified");
    }
    work.notified = true;
    assert!(!work.is_open());
    work.cancel = true;
    assert!(work.is_open(), "its cancel is open");
}

// Every change of an open work writes its open index row with it; a closed work has none until a
// cancel opens it again.
#[test]
fn changes_mark_open() {
    let install_id = Ulid::from_parts(1, 1);
    let mut work = proposed(&sample_install(install_id), 1);
    work.state = WorkState::Dispatched;
    let changed = |work: &WorkRow, change: WorkChange| {
        let mut update = update_work((install_id, work.work_id), change);
        update.first().unwrap();
        let [by_index, by_key] = found(b"key", work);
        update.next(by_index).unwrap();
        let Next::Call(IoCall::Write(rows)) = update.next(by_key).unwrap() else {
            panic!("the changed row is written");
        };
        rows
    };
    let open = open_row(install_id, &work, b"key");
    let summary = Box::new(Summary::of(FinalState::Succeeded));
    for change in [
        WorkChange::Dispatched(job(1)),
        WorkChange::Reopened,
        WorkChange::Settled(summary, 5),
        WorkChange::Cancelling(job(1)),
    ] {
        assert_eq!(&changed(&work, change)[1..], std::slice::from_ref(&open));
    }
    (work.state, work.notified) = (WorkState::Settled, true);
    assert_eq!(changed(&work, WorkChange::Reopened).len(), 1);
    let cancelled = changed(&work, WorkChange::Cancelling(job(1)));
    assert_eq!(cancelled[1..], [open]);
}

#[test]
fn open_rows_paged() {
    let mut works = open_works();
    let page = |after| page_call(PLUGIN_WORK_KEYSPACE, vec![WORK_OPEN], after, 1_000);
    assert_eq!(works.first(), Ok(Next::Call(page(None))));
    let indexes = vec![
        (b"o1".to_vec(), b"w1".to_vec()),
        (b"o2".to_vec(), b"w2".to_vec()),
    ];
    let read = works.next(page_result(indexes, Some(b"o2".to_vec())));
    let keys = [b"w1", b"w2"].map(|key| (PLUGIN_WORK_KEYSPACE, key.to_vec()));
    assert_eq!(read, Ok(Next::Call(read_call(keys.into()))));
    // A work deleted since its index row was read is left out.
    let next = works.next(values_result(vec![Some(b"1".to_vec()), None]));
    assert_eq!(next, Ok(Next::Call(page(Some(b"o2".to_vec())))));
    works.next(page_result(Vec::new(), None)).unwrap();
    let done = works.next(values_result(Vec::new()));
    let found = vec![(b"w1".to_vec(), b"1".to_vec())];
    assert_eq!(done, Ok(Next::Done(found)));
}

#[test]
fn listed_by_index() {
    let install_id = Ulid::from_parts(1, 1);
    let row = WorkRow::reserved(
        &sample_install(install_id),
        WorkKind::Copy,
        (Ulid::nil(), Ulid::generate()),
        1,
    );
    let mut plan = ListWork {
        page: Some(page_call(PLUGIN_WORK_KEYSPACE, Vec::new(), None, 2)),
        indexes: Vec::new(),
        next: None,
    };
    plan.first().unwrap();
    let index = index_key(install_id, row.work_id);
    let other = index_key(install_id, Ulid::from_parts(9, 9));
    let page = vec![(index.clone(), b"k1".to_vec()), (other, b"k2".to_vec())];
    let Next::Call(IoCall::Read(reads)) = plan.next(page_result(page, Some(Vec::new()))).unwrap()
    else {
        panic!("the rows of the index page are read");
    };
    assert_eq!(reads.len(), 2);
    // A row another work replaced under the key, and a gone one, are left out.
    let values = vec![Some(encode(&row).unwrap()), Some(encode(&row).unwrap())];
    let Next::Done((works, next)) = plan.next(values_result(values)).unwrap() else {
        panic!("the page ends the listing");
    };
    assert_eq!(works, [row]);
    assert_eq!(next, Some(Ulid::from_parts(9, 9)));
}
