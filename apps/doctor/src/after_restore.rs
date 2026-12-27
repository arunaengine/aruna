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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::fixtures::open_database;
    use aruna_core::keyspaces::SHARD_VERIFICATION_KEYSPACE;
    use commonstorage::Readable;

    // A folder that came back by hand is prepared like a restored one, and opening it takes only
    // the hold away.
    #[test]
    fn waits_or_opens() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("node");
        let (space, key) = hold_row();
        let read = |space: &str, key: &[u8]| {
            let main = open_database(&folder);
            let rows = main.keyspace(space, KeyspaceOptions::default()).unwrap();
            let row = main.snapshot().get(&rows, key).unwrap();
            row.map(|row| row.to_vec())
        };
        let main = open_database(&folder);
        let compared = main.keyspace(SHARD_VERIFICATION_KEYSPACE, KeyspaceOptions::default());
        compared.unwrap().insert("shard", "compared").unwrap();
        drop(main);
        assert_eq!(read(space, &key), None);

        set_next_start(&folder, NextStart::Wait).unwrap();
        assert!(read(space, &key).is_some());
        assert_eq!(read(SHARD_VERIFICATION_KEYSPACE, b"shard"), None);
        let (_, restored) = aruna_core::node::state::restored_row();
        set_next_start(&folder, NextStart::Open).unwrap();
        assert_eq!(read(space, &key), None);
        assert!(read(space, &restored).is_some(), "compute stays fenced");
        assert!(set_next_start(&dir.path().join("none"), NextStart::Open).is_err());
    }
}
