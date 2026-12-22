//! Tests that buffered writes and commits survive a restart, using a child process.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::tests::{
    assert_read_result, assert_write_result, commit_transaction, every_kind, open_kind,
    start_write_transaction,
};
use aruna_core::effects::StorageEffect;
use commonstorage::DatabaseKind;
use std::{env, path::Path, process::Command};
use tempfile::tempdir;

const RESTART_PATH_ENV: &str = "ARUNA_STORAGE_RESTART_CHILD_PATH";
const RESTART_MODE_ENV: &str = "ARUNA_STORAGE_RESTART_CHILD_MODE";
const RESTART_KIND_ENV: &str = "ARUNA_STORAGE_RESTART_CHILD_KIND";
const RESTART_CHILD_TEST: &str = "storage::tests_persistence::persistence_restart_child";

fn run_restart_child(mode: &str, kind: DatabaseKind, path: &Path) {
    let status = Command::new(env::current_exe().expect("test binary path"))
        .arg(RESTART_CHILD_TEST)
        .arg("--exact")
        .arg("--nocapture")
        .env(RESTART_PATH_ENV, path)
        .env(RESTART_MODE_ENV, mode)
        .env(RESTART_KIND_ENV, kind.label())
        .status()
        .expect("restart child process should run");

    assert!(status.success(), "restart child process failed: {status}");
}

#[test]
fn persistence_restart_child() {
    let Ok(mode) = env::var(RESTART_MODE_ENV) else {
        return;
    };
    let path = env::var(RESTART_PATH_ENV).expect("restart child path");
    let kind = env::var(RESTART_KIND_ENV).expect("restart child database");
    let kind: DatabaseKind = kind.parse().expect("restart child database is known");
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");

    runtime.block_on(async {
        let handle = open_kind(kind, Path::new(&path));

        match mode.as_str() {
            "write" => {
                assert_write_result(
                    handle
                        .send_storage_effect(StorageEffect::Write {
                            key_space: "restart_write",
                            key: b"key".to_vec().into(),
                            value: b"value".to_vec().into(),
                            txn_id: None,
                        })
                        .await,
                    b"key",
                );
            }
            "transaction" => {
                let txn_id = start_write_transaction(&handle).await;
                assert_write_result(
                    handle
                        .send_storage_effect(StorageEffect::Write {
                            key_space: "restart_transaction",
                            key: b"key".to_vec().into(),
                            value: b"transaction".to_vec().into(),
                            txn_id: Some(txn_id),
                        })
                        .await,
                    b"key",
                );
                commit_transaction(&handle, txn_id).await;
            }
            other => panic!("unsupported restart child mode: {other}"),
        }
    });

    // Skip Rust destructors so the parent verifies the restart contract, not shutdown cleanup.
    std::process::exit(0);
}

#[tokio::test]
async fn buffered_write_survives() {
    every_kind(restart_after_write).await;
}

async fn restart_after_write(kind: DatabaseKind) {
    let dir = tempdir().unwrap();

    run_restart_child("write", kind, dir.path());
    let handle = open_kind(kind, dir.path());

    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "restart_write",
                key: b"key".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
        b"value",
    );
}

#[tokio::test]
async fn buffered_commit_survives() {
    every_kind(restart_after_commit).await;
}

async fn restart_after_commit(kind: DatabaseKind) {
    let dir = tempdir().unwrap();

    run_restart_child("transaction", kind, dir.path());
    let handle = open_kind(kind, dir.path());

    assert_read_result(
        handle
            .send_storage_effect(StorageEffect::Read {
                key_space: "restart_transaction",
                key: b"key".to_vec().into(),
                txn_id: None,
            })
            .await,
        b"key",
        b"transaction",
    );
}
