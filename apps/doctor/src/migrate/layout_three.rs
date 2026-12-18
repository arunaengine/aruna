//! Brings a database to storage layout 3; each part of the upgrade is one call in `upgrade`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    BLOB_VERSIONS_KEYSPACE, FILE_PROOF_KEYSPACE, OBJECT_METADATA_KEYSPACE, RUN_DELIVERY_KEYSPACE,
};
use aruna_core::structs::storage::blob::VersionKey;
use aruna_core::structs::storage::multipart::MultipartObjectKey;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};

use super::decode_error;
use crate::explorer::ExplorerError;

/// Owner rows one transaction writes, so memory stays bounded on a large database.
const OWNER_BATCH: usize = 4096;

/// Runs every part of the layout 3 upgrade; a database already at layout 3 is left as it is.
/// Answers the multipart owner rows written and the summaries no version names.
pub(super) fn upgrade(db: &OptimisticTxDatabase) -> Result<(usize, usize), ExplorerError> {
    // Linked files gain their proof at their first read, so the proof keyspace starts empty.
    db.keyspace(FILE_PROOF_KEYSPACE, KeyspaceCreateOptions::default)?;
    // Only a run that ends after the upgrade can owe a final copy, so this keyspace starts empty.
    db.keyspace(RUN_DELIVERY_KEYSPACE, KeyspaceCreateOptions::default)?;
    multipart_owners(db)
}

/// Writes an owner row for each version that names a stored multipart summary. The writes are
/// blind, so a second run writes the same rows again; a summary no version names stays.
fn multipart_owners(db: &OptimisticTxDatabase) -> Result<(usize, usize), ExplorerError> {
    let metadata = db.keyspace(OBJECT_METADATA_KEYSPACE, KeyspaceCreateOptions::default)?;
    let versions = db.keyspace(BLOB_VERSIONS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mut summaries = BTreeSet::new();
    for entry in db.read_tx().iter(&metadata) {
        let key = entry.key()?;
        match MultipartObjectKey::from_bytes(&key) {
            Ok(MultipartObjectKey::Summary { version_id }) => {
                summaries.insert(version_id);
            }
            // The variant byte sorts every summary before the parts and the owners.
            Ok(_) => break,
            Err(error) => return Err(decode_error(OBJECT_METADATA_KEYSPACE, &key, error)),
        }
    }
    // Without a multipart summary no version needs an owner row, so the versions stay unread.
    if summaries.is_empty() {
        return Ok((0, 0));
    }
    let (mut owned, mut batch, mut written) = (BTreeSet::new(), Vec::new(), 0);
    for entry in db.read_tx().iter(&versions) {
        let key = entry.key()?;
        let unreadable = |error: ConversionError| decode_error(BLOB_VERSIONS_KEYSPACE, &key, error);
        let version = VersionKey::from_bytes(&key).map_err(unreadable)?;
        if !summaries.contains(&version.version_id) {
            continue;
        }
        owned.insert(version.version_id);
        let owner = MultipartObjectKey::owner(version).to_bytes();
        batch.push(owner.map_err(unreadable)?);
        if batch.len() == OWNER_BATCH {
            written += write_owners(db, &metadata, std::mem::take(&mut batch))?;
        }
    }
    written += write_owners(db, &metadata, batch)?;
    Ok((written, summaries.len() - owned.len()))
}

/// Commits one batch of owner rows, whose values are empty.
fn write_owners(
    db: &OptimisticTxDatabase,
    metadata: &OptimisticTxKeyspace,
    keys: Vec<Vec<u8>>,
) -> Result<usize, ExplorerError> {
    if keys.is_empty() {
        return Ok(0);
    }
    let count = keys.len();
    let mut txn = db.write_tx()?;
    for key in keys {
        txn.insert(metadata.clone(), key, Vec::<u8>::new());
    }
    txn.commit()?.map_err(|_| {
        ExplorerError::Decode("migration conflicted with a running node".to_string())
    })?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::super::migrate_output;
    use super::super::node_layout::tests::keyspace_names;
    use super::super::tests::{node_state, read, write};
    use aruna_core::keyspaces::{
        BLOB_VERSIONS_KEYSPACE, FILE_PROOF_KEYSPACE, NODE_STATE_KEYSPACE, OBJECT_METADATA_KEYSPACE,
        RUN_DELIVERY_KEYSPACE,
    };
    use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
    use aruna_core::structs::storage::blob::{BlobVersion, VersionKey};
    use aruna_core::structs::storage::multipart::MultipartObjectKey;
    use std::time::SystemTime;
    use tempfile::tempdir;
    use ulid::Ulid;

    #[test]
    fn adds_empty_keyspaces() {
        // A layout 2 database gets the current number and empty keyspaces for file proofs and
        // for final run copies that holders still lack.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let older = encode_layout(2).to_vec();
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, older)]);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        let numbers = (output.layout_before, output.layout_after);
        assert_eq!(numbers, (Some(2), Some(LAYOUT_NUMBER)));
        let names = keyspace_names(&path);
        for keyspace in [FILE_PROOF_KEYSPACE, RUN_DELIVERY_KEYSPACE] {
            assert!(names.iter().any(|name| name == keyspace), "{keyspace}");
            assert!(read(&path, keyspace).is_empty(), "{keyspace}");
        }
    }

    #[test]
    fn writes_multipart_owners() {
        // Two versions of one id own its summary; a summary no version names is counted and kept.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let older = encode_layout(2).to_vec();
        write(&path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, older)]);
        let (shared, lost) = (Ulid::from_parts(1, 1), Ulid::from_parts(2, 2));
        let value = BlobVersion::deleted(SystemTime::UNIX_EPOCH, Default::default());
        let value = value.to_bytes().unwrap();
        let mut owners = Vec::new();
        for bucket in ["a", "b"] {
            let version = VersionKey::new(bucket, "k", shared);
            let key = version.to_bytes().unwrap();
            let row = vec![(key.as_slice(), value.clone())];
            write(&path, BLOB_VERSIONS_KEYSPACE, row);
            owners.push(MultipartObjectKey::owner(version).to_bytes().unwrap());
        }
        let first = MultipartObjectKey::summary(shared).to_bytes().unwrap();
        let second = MultipartObjectKey::summary(lost).to_bytes().unwrap();
        let rows = vec![(first.as_slice(), vec![1]), (second.as_slice(), vec![2])];
        write(&path, OBJECT_METADATA_KEYSPACE, rows);

        for _ in 0..2 {
            let output = migrate_output(path.to_str().unwrap()).unwrap();
            assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
            let counts = (output.multipart_owners_written, output.ownerless_summaries);
            assert_eq!(counts, (2, 1));
        }
        let rows = read(&path, OBJECT_METADATA_KEYSPACE);
        assert_eq!(rows.len(), 4, "two summaries and two owner rows");
        for owner in &owners {
            assert_eq!(rows.get(owner), Some(&Vec::new()));
        }
    }
}
