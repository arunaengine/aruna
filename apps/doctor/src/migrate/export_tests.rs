//! Tests that a migrated node writes all documents its realm decides over, and no other node does.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::OldFolder;
use super::*;
use crate::tests::fixtures::named_kind;

/// The file of the old node `number` after its migration.
pub(in crate::migrate) fn exported(number: u8) -> (OldFolder, PathBuf) {
    let folder = OldFolder::new(named_kind(), number);
    let output = folder.run(false).unwrap();
    assert!(output.problems.is_empty(), "{:?}", output.problems);
    let file = folder.to.with_file_name("states");
    let request = ExportRequest {
        database_path: folder.to.clone(),
        output: file.clone(),
    };
    export(&request).unwrap();
    (folder, file)
}

#[test]
fn exports_every_document() {
    for number in 1..=3 {
        let (folder, file) = exported(number);
        let node = open_stopped(&folder.to, OpenOptions::new().read_only(true)).unwrap();
        let states = NodeStates::open(&file).unwrap();
        assert_eq!(states, NodeStates::read(&node).unwrap());
        let stored = rows_of(&node, DOCUMENT_STATE_KEYSPACE).unwrap();
        assert_eq!(states.states.len(), stored.len());
        let count = |wanted: fn(&AdminDocumentTarget) -> bool| {
            let targets = states.states.iter().map(|state| &state.target);
            targets.filter(|target| wanted(target)).count()
        };
        assert_eq!(
            count(|target| matches!(target, AdminDocumentTarget::RealmConfig { .. })),
            1
        );
        assert_eq!(
            count(|target| matches!(target, AdminDocumentTarget::Realm { .. })),
            1
        );
        assert!(count(|target| matches!(target, AdminDocumentTarget::Group { .. })) > 0);
        assert!(count(|target| matches!(target, AdminDocumentTarget::User { .. })) > 0);
    }
}

#[test]
fn refuses_other_nodes() {
    let folder = OldFolder::new(named_kind(), 1);
    let output = folder.to.with_file_name("states");
    let export_from = |database_path: &Path| {
        let request = ExportRequest {
            database_path: database_path.to_path_buf(),
            output: output.clone(),
        };
        export(&request).unwrap_err().to_string()
    };
    assert!(export_from(&folder.from).contains("does not wait for a decision"));
    assert!(!output.exists());
}

#[test]
fn refuses_changed_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file");
    write_checked(&path, STATES_FORM, &7u64).unwrap();
    assert_eq!(read_checked::<u64>(&path, STATES_FORM).unwrap(), 7);
    let again = write_checked(&path, STATES_FORM, &7u64).unwrap_err();
    assert!(again.to_string().contains("exists already"));
    assert!(read_checked::<u64>(&path, b"other").is_err());

    let whole = std::fs::read(&path).unwrap();
    let mut changed = whole.clone();
    changed[STATES_FORM.len()] ^= 1;
    for bytes in [changed, whole[..whole.len() - 1].to_vec(), Vec::new()] {
        std::fs::write(&path, bytes).unwrap();
        assert!(read_checked::<u64>(&path, STATES_FORM).is_err());
    }
}
