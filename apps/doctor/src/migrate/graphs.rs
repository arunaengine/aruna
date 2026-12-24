//! Moves the metadata graphs from their own database into that of the node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Copies the keyspace `name` of the graph database, which keeps its rows and their form.
pub(super) fn move_graphs(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot move the graphs yet")
}
