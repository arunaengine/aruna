//! Tells a synced folder its owner emptied from one whose drive is not mounted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::StagingSourceEffect;
use aruna_core::errors::StagingSourceError;
use aruna_core::events::StagingSourceEvent;
use aruna_core::keyspaces::{NODE_STATE_KEYSPACE, SYNC_BASE_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::synced_folder::SyncBase;
use aruna_core::types::{Key, Value};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

use super::super::offered_directory::OfferedDirectoryError;
use super::run::{source_answer, source_call};

type OfferError = OfferedDirectoryError;

/// What a folder pass knows of its folder before the walk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootGuard {
    pub folder_id: Ulid,
}

/// Runs after a walk and before its result is recorded. An unmounted drive leaves a directory with
/// another file id, so only the remembered one may miss synced files. Another one is remembered
/// once it holds all of them, the first one, as after an upgrade, once it holds any unchanged.
#[derive(Debug, PartialEq)]
pub(super) struct GuardRootOperation {
    guard: RootGuard,
    root: String,
    /// The file id of the root before the walk.
    opened: u64,
    /// The mount points below the root that held a drive before and after the walk.
    mounts: Vec<String>,
    /// The remembered ones that did not, and those of them that miss synced files.
    empty: Vec<String>,
    away: BTreeSet<String>,
    /// Whether the root was the same directory after the walk.
    steady: bool,
    /// Whether an earlier pass remembered a directory, and whether it was this one.
    known: bool,
    same: bool,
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
    Bases,
    Store,
}

/// An admitted walk names the mount points below the root that miss their drive and synced files.
type GuardTurn = Result<Next<BTreeSet<String>>, OfferError>;

impl Operation for GuardRootOperation {
    type Output = BTreeSet<String>;
    type Error = OfferError;

    fn first(&mut self) -> GuardTurn {
        Ok(Next::Call(root_call(&self.root)))
    }

    fn next(&mut self, result: IoResult) -> GuardTurn {
        match self.step {
            GuardStep::Identify => {
                let (closed, mounts) = root_answer(result)?;
                self.steady = closed == self.opened;
                self.mounts.retain(|mount| mounts.contains(mount));
                self.step = GuardStep::Remembered;
                let key = root_key(self.guard.folder_id);
                Ok(Next::Call(read_row(NODE_STATE_KEYSPACE, key)))
            }
            GuardStep::Remembered => self.remembered(result.value()?),
            GuardStep::Bases => {
                let strict = self.known || !self.steady;
                for (key, base) in self.bases.take(result)? {
                    let Some((path, fingerprint)) = synced_file(&key, &base) else {
                        continue;
                    };
                    match self.walked.get(&path) {
                        Some(walked) if fingerprint.as_ref() == Some(walked) => self.found = true,
                        // Without a remembered directory a changed file may be another one.
                        Some(_) => self.missed |= !strict,
                        None if !self.same => self.missed = true,
                        None => {
                            let empty = self.empty.iter().filter(|mount| below_mount(&path, mount));
                            self.away.extend(empty.cloned());
                        }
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
                Ok(Next::Done(std::mem::take(&mut self.away)))
            }
        }
    }
}

impl GuardRootOperation {
    pub(super) fn new(
        guard: RootGuard,
        root: String,
        (opened, mounts): (u64, Vec<String>),
        walked: BTreeMap<String, String>,
    ) -> Self {
        let prefix = Key::from(guard.folder_id.to_bytes().to_vec());
        Self {
            guard,
            root,
            opened,
            mounts,
            empty: Vec::new(),
            away: BTreeSet::new(),
            steady: false,
            known: false,
            same: false,
            found: false,
            missed: false,
            walked,
            bases: PrefixPages::new(SYNC_BASE_KEYSPACE, prefix, 256),
            step: GuardStep::Identify,
        }
    }

    fn remembered(&mut self, row: Option<Value>) -> GuardTurn {
        self.known = row.is_some();
        let row = row.as_deref().unwrap_or_default();
        self.same = self.steady && row.starts_with(&self.opened.to_be_bytes());
        if self.same && *row == self.row()[..] {
            return Ok(Next::Done(BTreeSet::new()));
        }
        let mounts = String::from_utf8_lossy(row.get(8..).unwrap_or_default());
        self.empty = (mounts.split_terminator('\0').map(ToOwned::to_owned))
            .filter(|mount| !self.mounts.contains(mount))
            .collect();
        self.step = GuardStep::Bases;
        Ok(Next::Call(self.bases.call()))
    }

    /// Remembers the walked directory; one that changed during the walk proves nothing.
    fn remember(&mut self) -> GuardTurn {
        if !self.steady {
            return Ok(Next::Done(BTreeSet::new()));
        }
        self.step = GuardStep::Store;
        let value = Value::from(self.row());
        let row = (NODE_STATE_KEYSPACE, root_key(self.guard.folder_id), value);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    /// The remembered value: the file id, then each mount point with a NUL after it.
    fn row(&self) -> Vec<u8> {
        let mounts = self.mounts.iter().chain(&self.away);
        let mounts: String = mounts.map(|mount| format!("{mount}\0")).collect();
        [&self.opened.to_be_bytes(), mounts.as_bytes()].concat()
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

pub(crate) fn below_mount(path: &str, mount: &str) -> bool {
    (path.strip_prefix(mount)).is_some_and(|rest| rest.starts_with('/'))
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

pub(super) fn root_answer(result: IoResult) -> Result<(u64, Vec<String>), OfferError> {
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

    fn root_id(file_id: u64, mounts: &[&str]) -> IoResult {
        let mounts = mounts.iter().map(ToString::to_string).collect();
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
        let opened = (opened, Vec::new());
        let mut operation = GuardRootOperation::new(guard, "/data".to_string(), opened, walked);
        operation.first().unwrap();
        operation.next(root_id(closed, &[])).unwrap();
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
        assert_eq!(turn, Ok(Next::Done(BTreeSet::new())));
    }

    // One pass over a known root that remembers `row`: the mount points it names as away and the
    // row it leaves, over the synced files of a drive at `ext` and one file beside it.
    fn drive_pass(row: &str, mounts: (&[&str], &[&str]), walked: &[&str]) -> (Vec<String>, String) {
        let guard = RootGuard { folder_id: FOLDER };
        let opened = mounts.0.iter().map(ToString::to_string).collect();
        let walked = (walked.iter())
            .map(|path| (path.to_string(), path.to_string()))
            .collect();
        let root = "/data".to_string();
        let mut operation = GuardRootOperation::new(guard, root, (VOLUME, opened), walked);
        operation.first().unwrap();
        operation.next(root_id(VOLUME, mounts.1)).unwrap();
        let known = [&VOLUME.to_be_bytes(), row.as_bytes()].concat();
        let known = IoResult::Values(vec![Some(known.into())]);
        let Next::Call(call) = operation.next(known).unwrap() else {
            return (Vec::new(), row.to_string());
        };
        assert!(matches!(call, IoCall::Page { .. }));
        let rows = ["ext/a", "extra"].map(base).to_vec();
        let Ok(Next::Call(IoCall::Write(rows))) =
            operation.next(IoResult::Page { rows, next: None })
        else {
            panic!("the pass remembers the mount points");
        };
        let left = String::from_utf8(rows[0].2[8..].to_vec()).unwrap();
        let Ok(Next::Done(away)) = operation.next(IoResult::Done) else {
            panic!("the pass is admitted");
        };
        (away.into_iter().collect(), left)
    }

    // Files missing below a mount point whose drive is gone are no deletions, for as many passes
    // as it is away. The drive counts as gone when it was missing at either look.
    #[test]
    fn names_absent_drive() {
        let away = (vec!["ext".to_string()], "ext\0".to_string());
        let looks: [(&[&str], &[&str]); 3] = [(&[], &[]), (&["ext"], &[]), (&[], &["ext"])];
        for look in looks {
            assert_eq!(drive_pass("ext\0", look, &[]), away);
        }
        // With its drive mounted, or never seen with one, a missing file was deleted.
        let kept = drive_pass("", (&["ext"], &["ext"]), &["ext/a"]);
        assert_eq!(kept, (Vec::new(), "ext\0".to_string()));
        let kept = drive_pass("ext\0", (&["ext"], &["ext"]), &[]);
        assert_eq!(kept, (Vec::new(), "ext\0".to_string()));
        assert_eq!(drive_pass("", (&[], &[]), &[]), (Vec::new(), String::new()));
        // A plain folder that holds all the files again took the place of the drive.
        let plain = drive_pass("ext\0", (&[], &[]), &["ext/a"]);
        assert_eq!(plain, (Vec::new(), String::new()));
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
        assert_eq!(turn, Ok(Next::Done(BTreeSet::new())));
    }
}
