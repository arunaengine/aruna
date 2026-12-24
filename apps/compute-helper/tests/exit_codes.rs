//! Tests the exit codes the helper binary answers its caller with.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;
use std::process::Command;

fn fetch_code(workspace: &Path, path: &str) -> Option<i32> {
    // Read at run time: a shell around the compiler drops a variable with a hyphen in its name.
    let names =
        ["NEXTEST_BIN_EXE", "CARGO_BIN_EXE"].map(|kind| format!("{kind}_aruna-compute-helper"));
    let path_of_helper = names.iter().find_map(std::env::var_os);
    let mut helper = Command::new(path_of_helper.expect("the path of the helper"));
    helper.arg("fetch").arg("--workspace").arg(workspace);
    helper.args(["--path", path, "--offset", "0", "--length", "4"]);
    helper.output().expect("run the helper").status.code()
}

#[test]
fn reports_missing_output() {
    // The caller tells an output the task never wrote from a fetch that may work later.
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(directory.path().join("out/folder")).unwrap();
    std::fs::write(directory.path().join("out/data"), b"data").unwrap();
    std::os::unix::fs::symlink("looped", directory.path().join("out/looped")).unwrap();

    assert_eq!(fetch_code(directory.path(), "/out/data"), Some(0));
    assert_eq!(fetch_code(directory.path(), "/out/absent"), Some(3));
    assert_eq!(fetch_code(directory.path(), "/out/folder"), Some(3));
    assert_eq!(fetch_code(directory.path(), "/out/looped"), Some(3));
    assert_eq!(
        fetch_code(&directory.path().join("lost"), "/out/data"),
        Some(1)
    );
}
