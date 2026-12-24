//! Writes the smaller rows anew that earlier releases stored in another form.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Notices gain the watch they were sent for.
pub(super) fn renew_notices(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// Notices on their way gain the watch they were sent for.
pub(super) fn renew_outbox(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// The summary of an object of several parts gains the hashes that cover all of them.
pub(super) fn renew_summaries(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// An unfinished pass over an encrypted bucket gains its revision.
pub(super) fn renew_passes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// The former prefix for the buckets of a group's own storage becomes the template of today.
pub(super) fn renew_storages(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// The row of a source root keeps the root alone.
pub(super) fn renew_roots(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// A queued job that runs outside the node waits in a queue of its own now.
pub(super) fn split_queue(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}

/// Moves the end of each revocation in the realm config.
pub(super) fn renew_config(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot migrate these rows yet")
}
