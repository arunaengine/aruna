//! Tests with a packed realm that release 3.0.0-alpha.232 wrote by itself: all of it arrives, its
//! servers agree, open work stops it, and what waits for a removed plugin goes in time.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::announce::tests::nodes::check_folder;
use super::compare::Comparison;
use super::decide::{DecideRequest, decide_realm};
use super::export::tests::states_of;
use super::later_rows::OPEN_RUNS;
use super::registers::REGISTER_SPACES;
use super::release::Release;
use super::rows::decode;
use super::take::{TakeRequest, take_decision};
use super::tests::OldFolder;
use crate::bundle::tests::insert;
use crate::copy::tests::node_rows;
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::keyspaces::{NODE_STATE_KEYSPACE, PLUGIN_WAITING_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::plugin_runs::WAITING_EXPIRY_MS;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord};
use aruna_core::structs::identity::node_layout::SOURCE_ROW;
use aruna_ops_work::plugins::decide::WaitingRow;
use aruna_ops_work::plugins::waiting::RecheckWaiting;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use std::path::PathBuf;
use std::sync::Arc;
use ulid::Ulid;

/// The run that was still queued when the realm was stopped for the first time.
const OPEN_RUN: &str = "01MASH3ZCCP51PX1Y88Z51J000";

fn differences(files: &[PathBuf]) -> Vec<String> {
    Comparison::read(files).unwrap().differences
}

#[tokio::test]
async fn later_realm_arrives() {
    let mut untouched = Vec::new();
    let nodes = [(7, 21), (8, 0), (9, 0)].map(|(number, announced)| {
        let folder = OldFolder::new(named_kind(), number);
        assert_eq!(
            Release::of(&folder.open(), None).unwrap(),
            Release::Alpha232
        );
        let before = check_folder(&folder.from);
        let output = folder.run(false).unwrap();
        assert_eq!(output.problems, Vec::<String>::new());
        let has = |text: &str| output.notes.iter().any(|note| note.contains(text));
        // Each write that counts has one author, which alone announces it.
        let told = format!(" {announced} secrets and settings");
        assert_eq!(has("secrets and settings"), announced > 0);
        assert!(announced == 0 || has(&told), "{:?}", output.notes);
        assert!(has("Confirmed by no other node: 0."), "{:?}", output.notes);
        untouched.push(before);
        states_of(folder)
    });
    let cut = nodes[0].0.to.with_file_name("cut");
    let request = DecideRequest {
        database_path: nodes[0].0.to.clone(),
        files: nodes.iter().map(|(_, file)| file.clone()).collect(),
        output: cut.clone(),
        confirm: None,
    };
    // The servers agree, so there is nothing to confirm.
    decide_realm(request).await.unwrap();
    let mut taken = Vec::new();
    for ((folder, _), before) in nodes.iter().zip(untouched) {
        let request = TakeRequest {
            database_path: folder.to.clone(),
            cut: cut.clone(),
        };
        take_decision(request).await.unwrap();
        let [old, new] = [&folder.from, &folder.to].map(|folder| {
            let mut rows = node_rows(folder);
            rows.retain(|(space, _), _| REGISTER_SPACES.contains(&space.as_str()));
            rows
        });
        assert!(old.len() == 36 && old == new, "a secret or setting changed");
        let after = check_folder(&folder.to);
        assert_eq!(differences(&[before, after.clone()]), Vec::<String>::new());
        taken.push(after);
    }
    assert_eq!(differences(&taken), Vec::<String>::new());
    // A server that joins afterwards holds the same, without the note of a release.
    let main = open_database(&nodes[2].0.to);
    let state = main.keyspace(NODE_STATE_KEYSPACE, Default::default());
    state.unwrap().remove(SOURCE_ROW).unwrap();
    drop(main);
    taken[2] = check_folder(&nodes[2].0.to);
    assert_eq!(differences(&taken), Vec::<String>::new());
}

#[test]
fn queued_run_stops() {
    let folder = OldFolder::new(named_kind(), 7);
    let run_id: Ulid = OPEN_RUN.parse().unwrap();
    let key = (
        WORKFLOW_RUN_KEYSPACE.to_string(),
        run_id.to_bytes().to_vec(),
    );
    // The old form lacks the last field.
    let stored = [&node_rows(&folder.from)[&key][..], &[0]].concat();
    let mut run: WorkflowRunRecord = decode(&stored).unwrap();
    run.state = RunState::Queued;
    let mut value = run.to_bytes().unwrap();
    value.pop();
    let main = open_database(&folder.from);
    insert(&main, WORKFLOW_RUN_KEYSPACE, &key.1, &value);
    drop(main);
    let problems = folder.run(false).unwrap().problems;
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].starts_with(&format!("1 {OPEN_RUNS}: {OPEN_RUN}")));
    assert!(!folder.to.exists());
}

/// The removed plugin never comes back, and no other one gets its events.
#[tokio::test]
async fn waiting_events_expire() {
    let folder = OldFolder::new(named_kind(), 7);
    let old = folder.open();
    let (node, config) = (old.node, Arc::new(old.config().unwrap().clone()));
    drop(old);
    folder.run(false).unwrap();
    let rows = node_rows(&folder.to);
    let waiting = rows
        .iter()
        .filter(|((name, _), _)| name == PLUGIN_WAITING_KEYSPACE);
    let received = waiting.map(|(_, value)| decode::<WaitingRow>(value).unwrap().received_ms);
    let latest = received.max().unwrap();
    let (path, policy) = (folder.to.to_str().unwrap(), FjallPersistPolicy::default());
    let storage = FjallStorage::open_database(named_kind(), path, policy, CACHE_BYTES, SLOW_CALL);
    let context = DriverContext::storage_only(storage.unwrap());
    for (now, left) in [(latest, 0), (latest + WAITING_EXPIRY_MS + 1, 4)] {
        let recheck = RecheckWaiting::new(config.clone(), node, now);
        assert_eq!(drive(recheck, &context).await.unwrap(), left);
    }
}
