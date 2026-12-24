//! Writes the metadata events of the old node in their new form: a create under the id of its
//! document alone, and every other event with its size beside it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Writes each event of the log `name` anew, with the size row of the new form.
pub(super) fn rewrite_events(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate metadata events yet")
}

/// Drops the old size rows, since [`rewrite_events`] writes them.
pub(super) fn drop_sizes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate metadata events yet")
}
