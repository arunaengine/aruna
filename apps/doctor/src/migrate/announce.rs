//! Announces the documents this node wrote as the first events of their new history.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use aruna_core::keyspaces::METADATA_INDEX_KEYSPACE;
use commonstorage::backup::BackupError;

/// Writes an outbox row for each document this node announces, after all other rows were moved.
pub(super) fn announce_documents(run: &mut Run<'_>) -> Result<(), BackupError> {
    run.refuse_rows(METADATA_INDEX_KEYSPACE, "cannot announce documents yet")
}

/// Drops the old outbox rows of documents that are announced anyway, and renews the others.
pub(super) fn renew_outbox(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot renew the outbox yet")
}
