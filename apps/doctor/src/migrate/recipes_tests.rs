//! Tests that an upgrade from layout 1 settles the outstanding plugin recipe tasks as unknown.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::migrate_output;
use super::super::tests::{read, write};
use aruna_core::install_work::{
    FinalState, Identity, SendBoundary, Summary, TaskRow, WorkKind, WorkRow, WorkState, index_key,
    row_key, task_key,
};
use aruna_core::keyspaces::{NODE_STATE_KEYSPACE, PLUGIN_WORK_KEYSPACE};
use aruna_core::plugin_installs::{InstallState, PluginInstall};
use aruna_core::structs::execution::job::family::{JobFamilyId, SubmissionId};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use aruna_ops_work::plugins::task::start::TASK_ACTIVE;
use aruna_ops_work::plugins::work::{Reserve, reserve};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use std::path::Path;
use tempfile::tempdir;
use ulid::Ulid;

const REALM: RealmId = RealmId([4u8; 32]);

fn install() -> PluginInstall {
    PluginInstall {
        install_id: Ulid::from_bytes([1; 16]),
        group_id: Ulid::from_bytes([2; 16]),
        plugin: "map-reads".to_string(),
        version: "0.1.0".to_string(),
        digest: "sha256:aa".to_string(),
        state: InstallState::Active,
        paused: false,
        settings: "{}".to_string(),
        grants: Default::default(),
        account: UserId::local(Ulid::from_bytes([3; 16]), REALM),
        role_id: Ulid::from_bytes([4; 16]),
        receiver: iroh::SecretKey::from_bytes(&[5; 32]).public(),
        granted_by: UserId::local(Ulid::from_bytes([6; 16]), REALM),
        request: "sha256:bb".to_string(),
        revision: 1,
        active_since_ms: Some(1),
        failed: None,
        prerequisites: Vec::new(),
        activated_by: None,
        widened: None,
        secrets: Default::default(),
        requested_by: None,
        requested_at_ms: None,
    }
}

/// Work `seed` of the install, of `kind` in `state`.
fn work(seed: u8, kind: WorkKind, state: WorkState) -> WorkRow {
    let ids = (
        Ulid::from_parts(10, seed.into()),
        Ulid::from_parts(20, seed.into()),
    );
    let mut row = WorkRow::reserved(&install(), kind, ids, 1_000);
    row.state = state;
    row
}

/// The task row of a send that reached the holders of `seed`'s family.
fn sent(seed: u8) -> TaskRow {
    TaskRow {
        family: Some(JobFamilyId {
            submission_id: SubmissionId([seed; 32]),
            request_digest: [seed; 32],
        }),
        report: Some(format!("report {seed}")),
        ..TaskRow::default()
    }
}

/// Stores `row` with its index and task rows as a node writes them, and returns the row's key.
fn store(path: &Path, row: &WorkRow, task: &TaskRow) -> Vec<u8> {
    let install_id = install().install_id;
    let identity = Identity::Call {
        run_id: row.run_id,
        ordinal: 0,
    };
    let key = row_key(install_id, &identity).unwrap();
    let index = index_key(install_id, row.work_id);
    let task_at = task_key(install_id, row.work_id);
    let rows = vec![
        (key.as_slice(), postcard::to_allocvec(row).unwrap()),
        (index.as_slice(), key.clone()),
        (task_at.as_slice(), postcard::to_allocvec(task).unwrap()),
    ];
    write(path, PLUGIN_WORK_KEYSPACE, rows);
    key
}

fn layout(path: &Path, number: u32) {
    let rows = vec![(LAYOUT_ROW, encode_layout(number).to_vec())];
    write(path, NODE_STATE_KEYSPACE, rows);
}

// Two dispatched tasks and a marked send of an upgrade from layout 1 name families that upgrade
// deletes: each settles as unknown with its report, and the install can start a new task. A
// settled task, other work and a task never sent stay as they are, also on a second run.
#[tokio::test]
async fn settles_outstanding_tasks() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout(&path, 1);
    let mut marked = work(3, WorkKind::Recipe, WorkState::Reserved);
    marked.boundary = Some(SendBoundary::Sending { attempt: 1 });
    let mut done = work(4, WorkKind::Recipe, WorkState::Settled);
    (done.summary, done.settled_ms) = (Some(Summary::of(FinalState::Succeeded)), Some(500));
    let mut settled = Vec::new();
    for (seed, task) in [(1, sent(1)), (2, sent(2)), (3, TaskRow::default())] {
        let mut row = match seed {
            3 => marked.clone(),
            _ => work(seed, WorkKind::Recipe, WorkState::Dispatched),
        };
        let key = store(&path, &row, &task);
        let mut summary = Summary::of(FinalState::Unknown);
        summary.message = Some("its job family was deleted by the storage upgrade".to_string());
        summary.report = task.report;
        (row.state, row.summary) = (WorkState::Settled, Some(summary));
        settled.push((key, row));
    }
    let mut kept = Vec::new();
    for row in [
        done,
        work(5, WorkKind::Copy, WorkState::Dispatched),
        work(6, WorkKind::Recipe, WorkState::Reserved),
    ] {
        kept.push(store(&path, &row, &TaskRow::default()));
    }
    let before = read(&path, PLUGIN_WORK_KEYSPACE);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.tasks_settled, 3);
    assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
    let after = read(&path, PLUGIN_WORK_KEYSPACE);
    for (key, mut expected) in settled {
        let row: WorkRow = postcard::from_bytes(&after[&key]).unwrap();
        assert!(row.settled_ms.is_some(), "a settled task names when");
        expected.settled_ms = row.settled_ms;
        assert_eq!(row, expected);
    }
    for key in &kept {
        assert_eq!(after[key], before[key], "unrelated work stays");
    }
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.tasks_settled, 0);
    assert_eq!(read(&path, PLUGIN_WORK_KEYSPACE), after);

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
    let install = install();
    let ids = (Ulid::from_parts(30, 1), Ulid::from_parts(31, 1));
    let identity = Identity::Call {
        run_id: ids.0,
        ordinal: 0,
    };
    let proposed = WorkRow::reserved(&install, WorkKind::Recipe, ids, 2_000);
    let reserving = reserve((&install, &identity), proposed, None).unwrap();
    let reserved = drive(reserving.limited(TASK_ACTIVE), &context).await;
    assert!(matches!(reserved, Ok((_, Reserve::Fresh))), "{reserved:?}");
}

// A run from layout 2 on settles nothing: a task dispatched after the upgrade names a family that
// no migration deletes, and it stays as it is.
#[test]
fn keeps_later_tasks() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout(&path, LAYOUT_NUMBER);
    let mut row = work(1, WorkKind::Recipe, WorkState::Dispatched);
    row.job = Some(JobId::from_bytes([7; 16]));
    let key = store(&path, &row, &sent(1));
    let before = read(&path, PLUGIN_WORK_KEYSPACE);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.tasks_settled, 0);
    assert_eq!(read(&path, PLUGIN_WORK_KEYSPACE)[&key], before[&key]);
}

// A work row that does not read and a dispatched task with one byte more than its shape are both
// listed as unknown and kept as they are, and the layout number stays at 1.
#[test]
fn keeps_unknown_work() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    layout(&path, 1);
    let row = work(1, WorkKind::Recipe, WorkState::Dispatched);
    let longer_key = store(&path, &row, &sent(1));
    let longer = [postcard::to_allocvec(&row).unwrap(), vec![0]].concat();
    let identity = Identity::Call {
        run_id: Ulid::from_parts(10, 9),
        ordinal: 0,
    };
    let broken_key = row_key(install().install_id, &identity).unwrap();
    let rows = vec![
        (longer_key.as_slice(), longer.clone()),
        (broken_key.as_slice(), vec![0xff; 3]),
    ];
    write(&path, PLUGIN_WORK_KEYSPACE, rows);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.tasks_settled, 0);
    assert_eq!(output.unknown_rows.len(), 2);
    assert_eq!(output.layout_after, Some(1));
    let after = read(&path, PLUGIN_WORK_KEYSPACE);
    assert_eq!(after[&longer_key], longer);
    assert_eq!(after[&broken_key], vec![0xff; 3]);
}
