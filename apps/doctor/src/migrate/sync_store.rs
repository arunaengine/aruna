//! Leaves the old document sync database aside, since the documents begin a new history. What only
//! that database told, the operator gets to read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Drops the old history and how far the node had read it.
pub(super) fn leave_history(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot leave the old history aside yet")
}

/// Names each change that this node refused, since the new history does not hold it.
pub(super) fn report_refused(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot report refused changes yet")
}
