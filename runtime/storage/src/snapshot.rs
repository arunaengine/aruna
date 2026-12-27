//! Names the parts of a node backup. The stream itself is that of `commonstorage`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use commonstorage::backup::{
    BackupError as SnapshotError, BackupReader as SnapshotReader, BackupRecord as SnapshotRecord,
    BackupStats as SnapshotStats, BackupWriter as SnapshotWriter, consistent_snapshots,
};

/// File name of the backup socket in the node's storage directory.
pub const BACKUP_SOCKET: &str = "backup.sock";
/// Keyspace name prefix of the node database in a backup, and those of the document sync and
/// metadata stores, which only backups of earlier releases have.
pub const MAIN_PREFIX: &str = "main/";
pub const SYNC_PREFIX: &str = "document-sync/";
pub const METADATA_PREFIX: &str = "craqle/";
/// Pseudo keyspace holding the Git repositories: relative path to file bytes, `/` ends a directory.
pub const GIT_KEYSPACE: &str = "git";

/// Whether a backup leaves out this path below the Git folder. It is a lock or the link of a
/// repository to the program of the node, which makes it again before it serves the repository.
pub fn skips_git(path: &str) -> bool {
    let inner = path.split_once('/').map(|(_, inner)| inner);
    path.ends_with(".lock") || inner == Some("hooks/pre-receive")
}

#[cfg(test)]
mod tests {
    use super::{
        GIT_KEYSPACE, MAIN_PREFIX, SnapshotError, SnapshotReader, SnapshotRecord, SnapshotWriter,
        consistent_snapshots,
    };
    use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions, Readable};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// The bytes of [`sample_stream`]. Backups of every release have this form, so it never changes.
    const SAMPLE_BYTES: &[u8] = b"ARUNA_DB_SNAPSHOT\0\x01\
        \0\0\0\0\0\0\0\x07\
        \x01\0\0\0\0\0\0\0\x01a\
        \x02\0\0\0\0\0\0\0\x02k1\0\0\0\0\0\0\0\x02v1\
        \x02\0\0\0\0\0\0\0\x02k2\0\0\0\0\0\0\0\x02v2\
        \x03\0\0\0\0\0\0\0\x02\
        \x04\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\x02\
        \xaa\x7a\x84\xa3\x68\xcc\xc5\xed\x47\x0c\x62\x24\xac\x39\xc4\x7a\
        \x67\x9f\xcb\x67\xd0\x71\xdb\xae\x2f\xdc\x4e\xb3\x9b\xdb\x60\x74";
    /// BLAKE3 of a stream with an empty keyspace, an empty value and a file tree.
    const NODE_HASH: &str = "61521d43cb51946bc8998e2f86a92b2a9a2a1191f5b8035515d7231634cf4ed6";

    fn sample_stream() -> Vec<u8> {
        let mut writer = SnapshotWriter::new(Vec::new(), 7).unwrap();
        writer.begin_keyspace("a").unwrap();
        writer.entry(b"k1", b"v1").unwrap();
        writer.entry(b"k2", b"v2").unwrap();
        writer.end_keyspace().unwrap();
        writer.finish().unwrap().0
    }

    fn read_all(bytes: &[u8]) -> Result<Vec<SnapshotRecord>, SnapshotError> {
        let mut reader = SnapshotReader::new(bytes)?;
        let mut records = Vec::new();
        while let Some(record) = reader.next_record()? {
            records.push(record);
        }
        Ok(records)
    }

    // Backups of every release have these bytes, and the reader takes them.
    #[test]
    fn stream_bytes_fixed() {
        assert_eq!(sample_stream(), SAMPLE_BYTES);
        let entry = |key: &[u8], value: &[u8]| SnapshotRecord::Entry {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let expected = [
            SnapshotRecord::Keyspace("a".to_string()),
            entry(b"k1", b"v1"),
            entry(b"k2", b"v2"),
            SnapshotRecord::EndKeyspace,
        ];
        assert_eq!(read_all(SAMPLE_BYTES).unwrap(), expected);

        for kind in DatabaseKind::DURABLE {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::open(*kind, dir.path().join("db"), OpenOptions::new()).unwrap();
            let open = |name| db.keyspace(name, KeyspaceOptions::default()).unwrap();
            open("empty");
            let items = open("items");
            items.insert("key", "value").unwrap();
            items.insert([0_u8, 0xff], "").unwrap();
            let git = dir.path().join("git");
            std::fs::create_dir_all(git.join("one.git")).unwrap();
            std::fs::write(git.join("one.git/HEAD"), "ref: refs/heads/main\n").unwrap();
            std::fs::write(git.join("one.git/index.lock"), "skipped").unwrap();
            let mut writer = SnapshotWriter::new(Vec::new(), 11).unwrap();
            writer.database(&db, MAIN_PREFIX).unwrap();
            writer.begin_keyspace(GIT_KEYSPACE).unwrap();
            let skip = |name: &str| name.ends_with(".lock");
            writer.tree(&git, skip, |_| ()).unwrap();
            writer.end_keyspace().unwrap();
            let bytes = writer.finish().unwrap().0;
            assert_eq!(blake3::hash(&bytes).to_hex().as_str(), NODE_HASH, "{kind}");
        }
    }

    // A cut holds whole commits, also when a compaction beside them ends within a long commit.
    #[test]
    fn cut_keeps_commits() {
        for kind in DatabaseKind::DURABLE {
            cut_beside_upkeep(*kind);
        }
    }

    fn cut_beside_upkeep(kind: DatabaseKind) {
        let dir = tempfile::tempdir().unwrap();
        let open = |name| Database::open(kind, dir.path().join(name), OpenOptions::new()).unwrap();
        let (first, second) = (open("first"), open("second"));
        let space = |name| second.keyspace(name, KeyspaceOptions::default()).unwrap();
        let (left, right) = (space("left"), space("right"));
        // The compared row comes first in both keyspaces, so half a commit shows for long.
        let long_commit = |number: u32| {
            let mut batch = second.batch();
            for table in [&left, &right] {
                batch.insert(table, "a", number.to_be_bytes());
                for row in 0..10_000_u32 {
                    batch.insert(table, format!("b{row}"), "row");
                }
            }
            batch
        };
        let commits: Vec<_> = (0..40).map(long_commit).collect();
        let (done, torn) = (AtomicBool::new(false), AtomicBool::new(false));
        std::thread::scope(|scope| {
            // Compactions of different length, so that some end while a commit is written.
            for (name, rows) in [("short", 2_000_u32), ("medium", 10_000), ("long", 50_000)] {
                let (other, done) = (space(name), &done);
                let mut batch = second.batch();
                for row in 0..rows {
                    batch.insert(&other, row.to_be_bytes(), "row");
                }
                batch.commit().unwrap();
                scope.spawn(move || {
                    while !done.load(Ordering::Acquire) {
                        other.compact().unwrap();
                    }
                });
                scope.spawn(|| {
                    while !done.load(Ordering::Acquire) {
                        let cut = consistent_snapshots(&[&first, &second]).unwrap();
                        let read = |table| cut[1].get(table, "a").unwrap();
                        let seen = [&right, &left, &right, &left].map(read);
                        if seen.iter().any(|value| *value != seen[0]) {
                            torn.store(true, Ordering::Release);
                        }
                    }
                });
            }
            let committed = commits.into_iter().try_for_each(|commit| commit.commit());
            done.store(true, Ordering::Release);
            committed.unwrap();
        });
        assert!(!torn.load(Ordering::Acquire), "a cut holds half a commit");
    }

    #[cfg(unix)]
    #[test]
    fn rejects_output_alias() {
        let dir = tempfile::tempdir().unwrap();
        let out_dir = dir.path().join("out");
        let tree_dir = dir.path().join("tree");
        std::fs::create_dir_all(&out_dir).unwrap();
        std::fs::create_dir_all(&tree_dir).unwrap();

        let out_file = out_dir.join("out.partial");
        let file = std::fs::File::create(&out_file).unwrap();
        let meta = file.metadata().unwrap();
        std::fs::hard_link(&out_file, tree_dir.join("alias.bundle")).unwrap();

        let mut writer = SnapshotWriter::new(file, 1).unwrap();
        writer.exclude_output(&meta);
        writer.begin_keyspace("content").unwrap();
        let error = writer
            .tree(&tree_dir, |_| false, |_| ())
            .expect_err("output file aliased into captured tree must fail");
        assert!(
            matches!(error, SnapshotError::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidInput),
            "unexpected error: {error}"
        );
    }
}
