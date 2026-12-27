//! Changes by hand whether a stopped node waits at its next start until it caught up with the realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;

use aruna_core::node::state::hold_row;
use clap::ValueEnum;
use commonstorage::backup::BackupError;
use commonstorage::{Durability, KeyspaceOptions, OpenOptions};

use crate::backup::{refuse_newer_backup, settle_restored};
use crate::error::CliError;
use crate::repair::node_layout::open_stopped;

/// What a node does at its next start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum NextStart {
    /// Wait until the node caught up with the others, as after `restore`. For a folder that came
    /// back in another way, such as a copy or a snapshot of the machine.
    Wait,
    /// Serve at once with the data it has. For a node whose other nodes are gone for good.
    Open,
}

/// Sets what the stopped node of `folder` does at its next start.
pub fn set_next_start(folder: &Path, next: NextStart) -> Result<(), CliError> {
    let main = open_stopped(folder, OpenOptions::new())?;
    match next {
        NextStart::Wait => {
            refuse_newer_backup(&main)?;
            settle_restored(&main)?;
            println!("The node serves nobody after its start until it caught up with the others.");
        }
        NextStart::Open => {
            let (space, key) = hold_row();
            let rows = main.keyspace(space, KeyspaceOptions::default());
            let rows = rows.map_err(BackupError::from)?;
            rows.remove(&*key).map_err(BackupError::from)?;
            main.sync(Durability::SyncAll).map_err(BackupError::from)?;
            println!(
                "The node serves at once after its start. What was closed or revoked after its \
                 backup is open until it caught up."
            );
        }
    }
    Ok(())
}
