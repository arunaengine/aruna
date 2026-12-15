//! Refuses to start the node on a database whose storage layout number is not this build's.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;
use aruna_ops_identity::node_layout::{CheckLayoutOperation, LayoutError, LayoutStart};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use tracing::{error, info};

/// Checks the layout number of the store at `database_path` before any other row is read. A
/// fresh store gets this build's number; any other mismatch stops the start.
pub(crate) async fn check_layout(
    storage: &StorageHandle,
    database_path: &str,
) -> Result<(), LayoutRefused> {
    let context = DriverContext::storage_only(storage.clone());
    let error = match drive(CheckLayoutOperation::new(LAYOUT_NUMBER), &context).await {
        Ok(LayoutStart::Current) => return Ok(()),
        Ok(LayoutStart::Fresh) => {
            info!(
                layout = LAYOUT_NUMBER,
                database_path, "Marked the new database with its storage layout number"
            );
            return Ok(());
        }
        Err(error) => error,
    };
    let stored = stored_number(&error);
    let refused = LayoutRefused {
        error,
        database_path: database_path.to_string(),
    };
    error!(
        event = "startup.layout_refused",
        stored = ?stored,
        expected = LAYOUT_NUMBER,
        database_path,
        "{refused}"
    );
    Err(refused)
}

/// A start refused on the layout number, with the database path its action names.
#[derive(Debug)]
pub(crate) struct LayoutRefused {
    error: LayoutError,
    database_path: String,
}

impl std::fmt::Display for LayoutRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = &self.database_path;
        match &self.error {
            LayoutError::NeedsMigrate {
                stored: Some(stored),
                expected,
            } => write!(
                f,
                "The database at {path} holds storage layout {stored}, and this release expects \
                 layout {expected}. Run `aruna-doctor migrate {path}` with this release, then \
                 start the node again."
            ),
            LayoutError::NeedsMigrate {
                stored: None,
                expected,
            } => write!(
                f,
                "The database at {path} has no storage layout number: a release from before \
                 layout numbers wrote it. This release expects layout {expected}. Run \
                 `aruna-doctor migrate {path}` with this release, then start the node again."
            ),
            LayoutError::NeedsNewer { stored, expected } => write!(
                f,
                "The database at {path} holds storage layout {stored}, newer than layout \
                 {expected} of this release. Start the newer release that wrote it, or restore \
                 the backup taken before the upgrade."
            ),
            LayoutError::Unreadable(error) => write!(
                f,
                "The storage layout number of the database at {path} is unreadable: {error}. \
                 Inspect it with `aruna-doctor node-state --database-path {path}`."
            ),
            LayoutError::Io(error) => write!(
                f,
                "The storage layout number of the database at {path} could not be read: {error}"
            ),
        }
    }
}

impl std::error::Error for LayoutRefused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// The stored number a refusal names, when the row held a readable one.
fn stored_number(error: &LayoutError) -> Option<u32> {
    match error {
        LayoutError::NeedsMigrate { stored, .. } => *stored,
        LayoutError::NeedsNewer { stored, .. } => Some(*stored),
        LayoutError::Unreadable(_) | LayoutError::Io(_) => None,
    }
}
