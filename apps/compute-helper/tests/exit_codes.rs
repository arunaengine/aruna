//! Tests the exit codes the helper binary answers its caller with.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fs::File;
use std::path::Path;
use std::process::Command;

fn helper_code(command: &str, workspace: &Path, arguments: &[&str]) -> Option<i32> {
    // Read at run time: a shell around the compiler drops a variable with a hyphen in its name.
    let names =
        ["NEXTEST_BIN_EXE", "CARGO_BIN_EXE"].map(|kind| format!("{kind}_aruna-compute-helper"));
    let path_of_helper = names.iter().find_map(std::env::var_os);
    let mut helper = Command::new(path_of_helper.expect("the path of the helper"));
    helper.arg(command).arg("--workspace").arg(workspace);
    helper.args(arguments);
    helper.output().expect("run the helper").status.code()
}

fn fetch_code(workspace: &Path, path: &str) -> Option<i32> {
    let arguments = ["--path", path, "--offset", "0", "--length", "4"];
    helper_code("fetch", workspace, &arguments)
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

#[test]
fn reports_listing_limits() {
    // The caller tells a folder over a limit, which stays too large, from a listing that may work.
    let directory = tempfile::tempdir().unwrap();
    let fill = |folder: &Path, count: usize, name: &str| {
        std::fs::create_dir_all(folder).unwrap();
        for index in 0..count {
            File::create(folder.join(format!("{name}{index}"))).unwrap();
        }
    };
    fill(&directory.path().join("many"), 100_001, "");
    // 4,500 paths of more than 3,750 bytes each are more than 16 MiB.
    let part = "n".repeat(250);
    let deep = (0..14).fold(directory.path().join("long"), |at, _| at.join(&part));
    fill(&deep, 4_500, &part);
    fill(&directory.path().join("few"), 2, "");

    let list_code = |workspace: &Path, prefix: &str| {
        let arguments = ["--prefix", prefix];
        helper_code("list", workspace, &arguments)
    };
    assert_eq!(list_code(directory.path(), "/few"), Some(0));
    assert_eq!(list_code(directory.path(), "/many"), Some(4));
    assert_eq!(list_code(directory.path(), "/long"), Some(4));
    assert_eq!(list_code(&directory.path().join("lost"), "/few"), Some(1));
}
