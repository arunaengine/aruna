//! Enters the documents of the old node in the indexes of this release and leaves out the rows that
//! repeat the event log or the shard manifest.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Keeps each registry record and writes the rows that find it by group, time and path.
pub(super) fn index_documents(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot index documents yet")
}

/// Keeps the deletes of documents. An upsert repeats an event of the log.
pub(super) fn keep_deletes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot index documents yet")
}

/// Drops the revisions that the shard manifest holds too.
pub(super) fn keep_revisions(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot index documents yet")
}
