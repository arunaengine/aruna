//! Lists the links of each document in few rows, where the old node had a row for each link.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::Run;
use commonstorage::backup::BackupError;

/// Gathers the postings of each document, whose rows follow each other.
pub(super) fn list_postings(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.refuse_rows(name, "cannot list postings yet")
}
