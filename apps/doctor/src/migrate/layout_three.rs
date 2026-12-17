//! Brings a database to storage layout 3; each part of the upgrade is one call in `upgrade`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::keyspaces::FILE_PROOF_KEYSPACE;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase};

use crate::explorer::ExplorerError;

/// Runs every part of the layout 3 upgrade; a database already at layout 3 is left as it is.
pub(super) fn upgrade(db: &OptimisticTxDatabase) -> Result<(), ExplorerError> {
    // Linked files gain their proof at their first read, so the proof keyspace starts empty.
    db.keyspace(FILE_PROOF_KEYSPACE, KeyspaceCreateOptions::default)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::migrate_output;
    use super::super::node_layout::tests::keyspace_names;
    use super::super::tests::{node_state, read, write};
    use aruna_core::keyspaces::{FILE_PROOF_KEYSPACE, NODE_STATE_KEYSPACE};
    use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
    use tempfile::tempdir;

    #[test]
    fn adds_proof_keyspace() {
        // A layout 2 database gets the current number and an empty keyspace for file proofs.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let older = encode_layout(2).to_vec();
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, older)]);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        let numbers = (output.layout_before, output.layout_after);
        assert_eq!(numbers, (Some(2), Some(LAYOUT_NUMBER)));
        assert!(
            keyspace_names(&path)
                .iter()
                .any(|name| name == FILE_PROOF_KEYSPACE)
        );
        assert!(read(&path, FILE_PROOF_KEYSPACE).is_empty());
    }
}
