//! Compares the files that `check` wrote on the nodes of one realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::merge::refused;
use std::path::PathBuf;

pub async fn compare_nodes(files: Vec<PathBuf>) -> Result<(), CliError> {
    let files = files.len();
    Err(refused(format!("this build cannot compare {files} files yet")).into())
}
