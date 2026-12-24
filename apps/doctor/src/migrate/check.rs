//! Reads a migrated node completely and writes what it holds into one file, which `compare` puts
//! beside those of the other nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::merge::refused;
use std::path::PathBuf;

/// One `check` invocation.
#[derive(Clone, Debug)]
pub struct CheckRequest {
    /// Folder of the stopped, migrated node.
    pub database_path: PathBuf,
    /// The new file for the result; without it the result is printed.
    pub output: Option<PathBuf>,
}

pub async fn check_node(request: CheckRequest) -> Result<(), CliError> {
    let folder = request.database_path.display();
    Err(refused(format!("this build cannot check {folder} yet")).into())
}
