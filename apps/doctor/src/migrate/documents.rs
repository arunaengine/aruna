//! Enters the documents of the old node in the indexes of this release and leaves out the rows that
//! repeat the event log or the shard manifest.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::events::OldEvent;
use super::rows::{Fate, RowError, Run, decode};
use aruna_core::document::{DocumentChange, DocumentTarget};
use aruna_core::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, SHARD_MANIFEST_KEYSPACE,
};
use aruna_core::metadata::MetadataDeleteRecord;
use aruna_core::storage_entries::{
    document_event_key, metadata_document_key, metadata_registry_key, registry_index_entries,
    shard_revision_read, shard_revision_value, sync_revision_key,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use commonstorage::backup::BackupError;
use serde::Deserialize;
use ulid::Ulid;

/// Keeps each registry record and writes the rows that find it by group, time and path.
pub(super) fn index_documents(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    run.each_row(name, |new, key, value| {
        let record: MetadataRegistryRecord = decode(value)?;
        if key != metadata_registry_key(record.group_id, record.document_id).as_ref() {
            return Err(RowError::unreadable("its key names another document"));
        }
        let by_document = metadata_document_key(record.document_id);
        if old.get(DOCUMENT_INDEX_KEYSPACE, &by_document)?.as_deref() != Some(value) {
            return Err(RowError::unreadable("its row by document differs"));
        }
        new.write(name, key, value)?;
        for entry in registry_index_entries(&record) {
            new.write_entry(entry)?;
        }
        Ok(Fate::Kept)
    })
}

/// Keeps the deletes of documents. An upsert repeats an event of the log.
pub(super) fn keep_deletes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    run.each_row(name, |new, key, value| {
        let (event, has_message) = match decode(value)? {
            OldLifecycle::Delete { .. } => {
                new.write(name, key, value)?;
                return Ok(Fate::Kept);
            }
            OldLifecycle::Upsert { event } => (event, false),
            OldLifecycle::UpsertWithMessage { event, .. } => (event, true),
        };
        let logged = document_event_key(event.record.document_id, event.event_id);
        if old.get(EVENT_LOG_KEYSPACE, &logged)?.is_none() {
            return Err(RowError::unreadable("its event is not in the event log"));
        }
        if has_message && old.get(COMMIT_MESSAGE_KEYSPACE, &logged)?.is_none() {
            return Err(RowError::unreadable("its commit message has no row"));
        }
        Ok(Fate::Dropped)
    })
}

/// Drops the revisions that the shard manifest holds too, which is the only place this release
/// looks for them.
pub(super) fn keep_revisions(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    run.each_row(name, |new, key, value| {
        let change: DocumentChange = decode(value)?;
        let listed = manifest_target(key)
            .map(|target| shard_revision_read(&target, &change.placement))
            .filter(|(space, _)| *space == SHARD_MANIFEST_KEYSPACE);
        let Some((space, listed)) = listed else {
            new.write(name, key, value)?;
            return Ok(Fate::Kept);
        };
        // A node that left the shard has no manifest row, and needs no revision.
        if let Some(entry) = old.get(space, &listed)?
            && shard_revision_value(space, &entry)? != change.current
        {
            return Err(RowError::unreadable(
                "the shard manifest names another revision",
            ));
        }
        Ok(Fate::Dropped)
    })
}

/// The document of the revision `key`, if this release keeps its revision in the shard manifest.
fn manifest_target(key: &[u8]) -> Option<DocumentTarget> {
    let document_id = Ulid::from_bytes(*key.last_chunk()?);
    let mut targets = [
        DocumentTarget::MetadataDocumentLifecycle { document_id },
        DocumentTarget::PersistentIdMapping { document_id },
    ]
    .into_iter();
    targets.find(|target| sync_revision_key(target).as_ref() == key)
}

/// The newest change of a document as release 3.0.0-alpha.159 stored it.
#[derive(Deserialize)]
enum OldLifecycle {
    Upsert {
        event: Box<OldEvent>,
    },
    Delete {
        #[serde(rename = "event")]
        _event: MetadataDeleteRecord,
    },
    UpsertWithMessage {
        event: Box<OldEvent>,
        #[serde(rename = "message")]
        _message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::super::tests::{OldFolder, Stepped};
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::{NodeRows, node_rows};
    use crate::tests::fixtures::{named_kind, open_database};
    use aruna_core::keyspaces::{
        DOCUMENT_LIFECYCLE_KEYSPACE, METADATA_INDEX_KEYSPACE, SYNC_REVISION_KEYSPACE,
    };
    use aruna_core::storage_entries::registry_write_entries;
    use std::collections::BTreeSet;

    fn rows_of(rows: &NodeRows, name: &str) -> NodeRows {
        let rows = rows.iter().filter(|((space, _), _)| space == name);
        rows.map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// Changes the first row of the keyspace `name` and answers what a step finds odd then.
    fn odd_after(old: &OldFolder, name: &str, step: &str, value: &[u8]) -> Vec<String> {
        let rows = rows_of(&node_rows(&old.from), name);
        let ((_, key), _) = rows.first_key_value().unwrap();
        insert(&open_database(&old.from), name, key, value);
        old.step(step).unreadable
    }

    #[test]
    fn indexes_every_document() {
        for number in 1..=6 {
            let old = OldFolder::new(named_kind(), number);
            let before = node_rows(&old.from);
            let Stepped {
                rows, unreadable, ..
            } = old.step(METADATA_INDEX_KEYSPACE);
            assert_eq!(unreadable, Vec::<String>::new());
            // What the node itself writes when it enters the same records.
            let mut expected = NodeRows::new();
            for value in rows_of(&before, METADATA_INDEX_KEYSPACE).values() {
                let record: MetadataRegistryRecord = decode(value).unwrap();
                for (space, key, value) in registry_write_entries(&record).unwrap() {
                    if space != DOCUMENT_INDEX_KEYSPACE {
                        expected.insert((space.to_string(), key.to_vec()), value.to_vec());
                    }
                }
            }
            assert!(expected.len() >= 4 * 40);
            assert_eq!(rows, expected);
        }
    }

    #[test]
    fn keeps_only_deletes() {
        for (number, documents) in [(1, 39), (2, 35), (3, 34), (4, 55), (5, 50), (6, 0)] {
            let old = OldFolder::new(named_kind(), number);
            let before = rows_of(&node_rows(&old.from), DOCUMENT_LIFECYCLE_KEYSPACE);
            assert_eq!(before.len(), documents + 1);
            let new = old.step(DOCUMENT_LIFECYCLE_KEYSPACE);
            assert_eq!(new.unreadable, Vec::<String>::new());
            // The number 1 stands for a delete.
            let deletes = before.into_iter().filter(|(_, value)| value[0] == 1);
            assert_eq!(new.rows, deletes.collect());
            assert_eq!(new.rows.len(), 1);
        }
    }

    #[test]
    fn upsert_needs_event() {
        let old = OldFolder::new(named_kind(), 1);
        for ((space, key), _) in rows_of(&node_rows(&old.from), EVENT_LOG_KEYSPACE) {
            let rows = open_database(&old.from).keyspace(&space, Default::default());
            rows.unwrap().remove(key).unwrap();
        }
        let odd = old.step(DOCUMENT_LIFECYCLE_KEYSPACE).unreadable;
        assert!(odd[0].starts_with("39 rows") && odd[0].contains("not in the event log"));
    }

    #[test]
    fn keeps_other_revisions() {
        for number in 1..=6 {
            let old = OldFolder::new(named_kind(), number);
            let before = rows_of(&node_rows(&old.from), SYNC_REVISION_KEYSPACE);
            let new = old.step(SYNC_REVISION_KEYSPACE);
            assert_eq!(new.unreadable, Vec::<String>::new());
            let space = |key: &[u8]| {
                let space = key.split(|byte| *byte == 0).next().unwrap();
                String::from_utf8(space.to_vec()).unwrap()
            };
            let listed = [DOCUMENT_LIFECYCLE_KEYSPACE, "persistent_id_mapping"];
            let mut kept = before.clone();
            kept.retain(|(_, key), _| !listed.contains(&space(key).as_str()));
            assert_eq!(new.rows, kept);
            let spaces: BTreeSet<_> = kept.keys().map(|(_, key)| space(key)).collect();
            assert!(spaces.contains("git_records") && spaces.contains("vault_revisions"));
            assert!(before.len() >= kept.len() + 2 * 40);
        }
    }

    #[test]
    fn refuses_contradictions() {
        let old = OldFolder::new(named_kind(), 1);
        let odd = odd_after(&old, DOCUMENT_INDEX_KEYSPACE, METADATA_INDEX_KEYSPACE, b"");
        assert!(odd[0].contains("its row by document differs"), "{odd:?}");

        let old = OldFolder::new(named_kind(), 1);
        let rows = node_rows(&old.from);
        let manifest = rows_of(&rows, SHARD_MANIFEST_KEYSPACE);
        let named = |key: &[u8]| {
            let tail = &key[28..];
            tail.starts_with(DOCUMENT_LIFECYCLE_KEYSPACE.as_bytes())
        };
        let (key, value) = manifest.iter().find(|((_, key), _)| named(key)).unwrap();
        let mut entry: aruna_core::document::ShardManifestEntry = decode(value).unwrap();
        entry.revision.generation += 1;
        let value = postcard::to_allocvec(&entry).unwrap();
        insert(
            &open_database(&old.from),
            SHARD_MANIFEST_KEYSPACE,
            &key.1,
            &value,
        );
        let odd = old.step(SYNC_REVISION_KEYSPACE).unreadable;
        assert!(odd[0].starts_with("1 rows") && odd[0].contains("another revision"));
    }
}
