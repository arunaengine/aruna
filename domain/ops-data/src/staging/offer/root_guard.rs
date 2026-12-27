//! Tells a synced folder its owner emptied from one whose drive is not mounted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::StagingSourceEffect;
use aruna_core::errors::StagingSourceError;
use aruna_core::events::StagingSourceEvent;
use aruna_core::keyspaces::{NODE_STATE_KEYSPACE, SYNC_BASE_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::synced_folder::SyncBase;
use aruna_core::types::{Key, Value};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

use super::super::offered_directory::OfferedDirectoryError;
use super::run::{source_answer, source_call};

type OfferError = OfferedDirectoryError;

/// The file id kept while no root is remembered; no file system gives it to a directory.
const NO_ROOT: u64 = u64::MAX;

/// The file id of a root and the paths below it that a drive is mounted at.
pub(super) type RootLook = (u64, BTreeSet<String>);

/// What a folder pass knows of its folder before the walk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootGuard {
    pub folder_id: Ulid,
}

/// Runs after a walk and before its result is recorded. An unmounted drive leaves another file id
/// or a mount point less, so only the remembered root may miss synced files. Another is remembered
/// once it holds all of them, the first one, as after an upgrade, once it holds any unchanged.
#[derive(Debug, PartialEq)]
pub(super) struct GuardRootOperation {
    guard: RootGuard,
    root: String,
    /// The root before the walk.
    opened: RootLook,
    /// Whether it was the same after the walk.
    steady: bool,
    /// The remembered root and every drive seen below it since.
    known: RootLook,
    /// Whether the walk found any synced file unchanged, and whether it missed one.
    found: bool,
    missed: bool,
    /// The fingerprint of each file by its path.
    walked: BTreeMap<String, String>,
    bases: PrefixPages,
    step: GuardStep,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GuardStep {
    Identify,
    Remembered,
    Seen,
    Bases,
    Store,
}

type GuardTurn = Result<Next<()>, OfferError>;

impl Operation for GuardRootOperation {
    type Output = ();
    type Error = OfferError;

    /// Only a pass writes the row, under the scope of its folder.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> GuardTurn {
        Ok(Next::Call(root_call(&self.root)))
    }

    fn next(&mut self, result: IoResult) -> GuardTurn {
        match self.step {
            GuardStep::Identify => {
                let closed = root_answer(result)?;
                self.steady = closed == self.opened;
                // Nobody knows what the walk missed while a drive came or went.
                self.missed = closed.1 != self.opened.1;
                self.known.1 = &closed.1 | &self.opened.1;
                self.step = GuardStep::Remembered;
                let key = root_key(self.guard.folder_id);
                Ok(Next::Call(read_row(NODE_STATE_KEYSPACE, key)))
            }
            GuardStep::Remembered => self.remembered(result.value()?.as_deref()),
            GuardStep::Seen => {
                result.done()?;
                self.judge()
            }
            GuardStep::Bases => {
                let away = self.known.1 != self.opened.1;
                let strict = self.known.0 != NO_ROOT || !self.steady || away;
                for (key, base) in self.bases.take(result)? {
                    let Some((path, fingerprint)) = synced_file(&key, &base) else {
                        continue;
                    };
                    match self.walked.get(&path) {
                        Some(walked) if fingerprint.as_ref() == Some(walked) => self.found = true,
                        // Without a remembered directory a changed file may be another one.
                        Some(_) => self.missed |= !strict,
                        None => self.missed = true,
                    }
                }
                match self.bases.done() {
                    _ if self.missed && strict => Err(OfferError::RootReplaced),
                    true if self.missed && !self.found => Err(OfferError::RootReplaced),
                    true => self.remember(),
                    false => Ok(Next::Call(self.bases.call())),
                }
            }
            GuardStep::Store => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl GuardRootOperation {
    pub(super) fn new(
        guard: RootGuard,
        root: String,
        opened: RootLook,
        walked: BTreeMap<String, String>,
    ) -> Self {
        let prefix = Key::from(guard.folder_id.to_bytes().to_vec());
        Self {
            guard,
            root,
            opened,
            steady: false,
            known: RootLook::default(),
            found: false,
            missed: false,
            walked,
            bases: PrefixPages::new(SYNC_BASE_KEYSPACE, prefix, 256),
            step: GuardStep::Identify,
        }
    }

    /// Reads the remembered root. A drive this walk saw for the first time is added before the
    /// walk is judged, so it stays known when the walk is refused.
    fn remembered(&mut self, row: Option<&[u8]>) -> GuardTurn {
        let row = row.and_then(<[u8]>::split_first_chunk);
        self.known.0 = row.map_or(NO_ROOT, |(file_id, _)| u64::from_be_bytes(*file_id));
        let mounts = String::from_utf8_lossy(row.map_or(&[], |(_, mounts)| mounts));
        let mounts: BTreeSet<_> = mounts.split_terminator('\0').map(String::from).collect();
        let seen = !self.known.1.is_subset(&mounts);
        self.known.1.extend(mounts);
        match seen {
            true => self.store(GuardStep::Seen),
            false => self.judge(),
        }
    }

    fn judge(&mut self) -> GuardTurn {
        if self.steady && self.known == self.opened {
            return Ok(Next::Done(()));
        }
        self.step = GuardStep::Bases;
        Ok(Next::Call(self.bases.call()))
    }

    /// Remembers the walked directory; one that changed during the walk proves nothing.
    fn remember(&mut self) -> GuardTurn {
        if !self.steady {
            return Ok(Next::Done(()));
        }
        self.known = self.opened.clone();
        self.store(GuardStep::Store)
    }

    /// Writes the known root: the file id, then the mount points with a NUL between them.
    fn store(&mut self, step: GuardStep) -> GuardTurn {
        self.step = step;
        let mounts = Vec::from_iter(self.known.1.clone()).join("\0");
        let value = Value::from([&self.known.0.to_be_bytes(), mounts.as_bytes()].concat());
        let row = (NODE_STATE_KEYSPACE, root_key(self.guard.folder_id), value);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Path and fingerprint of a base row, keyed by folder and path; `None` for a file that was not
/// synced or not in the folder when it was last looked at.
fn synced_file(key: &[u8], base: &[u8]) -> Option<(String, Option<String>)> {
    let base = SyncBase::from_bytes(base).ok()?;
    let path = std::str::from_utf8(key.get(16..)?).ok()?;
    let local = base.local.filter(|_| base.synced.is_some())?;
    Some((path.to_string(), local.fingerprint))
}

/// The node state row that remembers the directory of one synced folder.
pub(crate) fn root_key(folder_id: Ulid) -> Key {
    [b"sync-root/".as_slice(), &folder_id.to_bytes()]
        .concat()
        .into()
}

/// Asks which directory the path `root` names now.
pub(super) fn root_call(root: &str) -> IoCall {
    source_call(StagingSourceEffect::RootId {
        root: root.to_string(),
    })
}

pub(super) fn root_answer(result: IoResult) -> Result<RootLook, OfferError> {
    match source_answer(result)? {
        StagingSourceEvent::RootId { file_id, mounts } => Ok((file_id, mounts)),
        _ => Err(StagingSourceError::InvalidEffect.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::events::Event;
    use aruna_core::structs::synced_folder::{EntrySide, EntryState, SyncedBytes};

    const FOLDER: Ulid = Ulid::from_bytes([1; 16]);
    const VOLUME: u64 = 2;
    const MOUNT_POINT: u64 = 4711;

    fn look(file_id: u64, mounts: &str) -> RootLook {
        let mounts = mounts.split_terminator('\0').map(String::from);
        (file_id, mounts.collect())
    }

    fn root_id((file_id, mounts): RootLook) -> IoResult {
        let event = StagingSourceEvent::RootId { file_id, mounts };
        IoResult::Event(Box::new(Event::staging(event)))
    }

    /// The base row of a synced file that was in the folder.
    fn base(path: &str) -> (Key, Value) {
        let base = SyncBase {
            synced: Some(SyncedBytes {
                fingerprint: String::new(),
                blake3: [0; 32],
                size: 0,
                remote_version_id: FOLDER,
            }),
            local_version_id: None,
            synced_at_ms: 0,
            entry: EntryState::InSync,
            pending_at: None,
            local: Some(EntrySide {
                size: 0,
                modified_at_ms: None,
                fingerprint: Some(path.to_string()),
                blake3: None,
                version_id: None,
            }),
            remote: None,
        };
        let key = [&FOLDER.to_bytes(), path.as_bytes()].concat();
        (key.into(), base.to_bytes().unwrap().into())
    }

    /// The guard's answer to a walk between two looks at the root, over the synced files `bases`.
    fn judged(
        (opened, closed): (u64, u64),
        remembered: Option<u64>,
        (walked, bases): (&[&str], &[&str]),
    ) -> GuardTurn {
        let guard = RootGuard { folder_id: FOLDER };
        // A changed file is named with a mark, which its fingerprint keeps and its path drops.
        let walked = (walked.iter())
            .map(|path| (path.trim_end_matches('*').to_string(), path.to_string()))
            .collect();
        let (opened, closed) = (look(opened, ""), look(closed, ""));
        let mut operation = GuardRootOperation::new(guard, "/data".to_string(), opened, walked);
        operation.first().unwrap();
        operation.next(root_id(closed)).unwrap();
        let row = remembered.map(|id| Value::from(id.to_be_bytes().to_vec()));
        let turn = operation.next(IoResult::Values(vec![row]));
        if operation.step != GuardStep::Bases {
            return turn;
        }
        let rows = bases.iter().map(|path| base(path)).collect();
        operation.next(IoResult::Page { rows, next: None })
    }

    fn stored(turn: GuardTurn) -> u64 {
        let Ok(Next::Call(IoCall::Write(rows))) = turn else {
            panic!("expected the id to be stored, got {turn:?}");
        };
        assert_eq!(rows[0].1, root_key(FOLDER));
        u64::from_be_bytes(rows[0].2[..].try_into().unwrap())
    }

    // A synced file missing from a mount point is refused, whatever else lies there, and when the
    // drive appears or vanishes in the walk.
    #[test]
    fn refuses_unmounted_root() {
        let files: (&[&str], &[&str]) = (&["a", "stray"], &["a", "b"]);
        for looks in [
            (MOUNT_POINT, MOUNT_POINT),
            (MOUNT_POINT, VOLUME),
            (VOLUME, MOUNT_POINT),
        ] {
            let refused = judged(looks, Some(VOLUME), files);
            assert_eq!(refused, Err(OfferError::RootReplaced));
        }
        let refused = judged((MOUNT_POINT, VOLUME), None, files);
        assert_eq!(refused, Err(OfferError::RootReplaced));
    }

    // The first look after an upgrade knows no directory. One with an unchanged synced file is the
    // folder, and the others were deleted meanwhile; one with none is taken for a missing drive.
    #[test]
    fn first_look_adopts() {
        let turn = judged((VOLUME, VOLUME), None, (&["a"], &["a", "b"]));
        assert_eq!(stored(turn), VOLUME);
        let strays: [(&[&str], &[&str]); 3] = [
            (&["stray"], &["a", "b"]),
            (&["a*"], &["a", "b"]),
            (&["a*"], &["a"]),
        ];
        for files in strays {
            let refused = judged((MOUNT_POINT, MOUNT_POINT), None, files);
            assert_eq!(refused, Err(OfferError::RootReplaced));
        }
    }

    // Deleting files of the same directory, up to the last one, is a deletion like any other.
    #[test]
    fn admits_emptied_folder() {
        let turn = judged((VOLUME, VOLUME), Some(VOLUME), (&[], &["a"]));
        assert_eq!(turn, Ok(Next::Done(())));
    }

    /// The drives a pass leaves remembered and its answer, for the drives before and after its
    /// walk. The files `b` and `ext/a` are synced.
    fn drive_pass(
        (file_id, known): (u64, &str),
        (opened, closed): (&str, &str),
        walked: &[&str],
    ) -> (String, GuardTurn) {
        let guard = RootGuard { folder_id: FOLDER };
        let mut row = Value::from([&file_id.to_be_bytes(), known.as_bytes()].concat());
        let walked = (walked.iter()).map(|path| (path.to_string(), path.to_string()));
        let (root, opened) = ("/data".to_string(), look(VOLUME, opened));
        let mut operation = GuardRootOperation::new(guard, root, opened, walked.collect());
        operation.first().unwrap();
        let mut turn = operation.next(root_id(look(VOLUME, closed)));
        loop {
            let answer = match turn {
                Ok(Next::Call(IoCall::Read(_))) => IoResult::Values(vec![Some(row.clone())]),
                Ok(Next::Call(IoCall::Page { .. })) => IoResult::Page {
                    rows: vec![base("b"), base("ext/a")],
                    next: None,
                },
                Ok(Next::Call(IoCall::Write(rows))) => {
                    row = rows[0].2.clone();
                    IoResult::Done
                }
                turn => return (String::from_utf8(row[8..].to_vec()).unwrap(), turn),
            };
            turn = operation.next(answer);
        }
    }

    // While a drive is away the pass is refused and the drive stays remembered. One that comes or
    // goes during the walk is remembered too, whatever the walk still saw.
    #[test]
    fn refuses_absent_drive() {
        let refused = ("ext".to_string(), Err(OfferError::RootReplaced));
        for file_id in [VOLUME, NO_ROOT] {
            let away = drive_pass((file_id, "ext"), ("", ""), &["b", "ext/stray"]);
            assert_eq!(away, refused);
            for look in [("ext", ""), ("", "ext")] {
                for known in ["", "ext"] {
                    let pass = drive_pass((file_id, known), look, &["b", "ext/a"]);
                    assert_eq!(pass, refused);
                }
            }
        }
    }

    // With its drive mounted a missing file was deleted. A plain folder that holds all the files
    // again takes the place of the drive.
    #[test]
    fn admits_mounted_drive() {
        let admitted = |mounts: &str| (mounts.to_string(), Ok(Next::Done(())));
        for file_id in [VOLUME, NO_ROOT] {
            for known in ["", "ext"] {
                let pass = drive_pass((file_id, known), ("ext", "ext"), &["b"]);
                assert_eq!(pass, admitted("ext"));
            }
            let plain = drive_pass((file_id, "ext"), ("", ""), &["b", "ext/a"]);
            assert_eq!(plain, admitted(""));
        }
    }

    // A directory with every synced file is adopted, unless it changed meanwhile.
    #[test]
    fn remembers_walked_root() {
        for remembered in [None, Some(MOUNT_POINT)] {
            let turn = judged((VOLUME, VOLUME), remembered, (&["a", "new"], &["a"]));
            assert_eq!(stored(turn), VOLUME);
            assert_eq!(
                stored(judged((VOLUME, VOLUME), remembered, (&[], &[]))),
                VOLUME
            );
        }
        let turn = judged((VOLUME, MOUNT_POINT), None, (&["a"], &["a"]));
        assert_eq!(turn, Ok(Next::Done(())));
    }
}
