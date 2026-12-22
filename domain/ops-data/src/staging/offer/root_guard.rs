//! Tells a synced folder its owner emptied from one whose drive is not mounted.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::StagingSourceEffect;
use aruna_core::errors::StagingSourceError;
use aruna_core::events::StagingSourceEvent;
use aruna_core::keyspaces::{NODE_STATE_KEYSPACE, SYNC_BASE_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::types::{Key, Value};
use ulid::Ulid;

use super::super::offered_directory::OfferedDirectoryError;
use super::run::{source_answer, source_call};

type OfferError = OfferedDirectoryError;

/// What a folder pass knows of its folder before the walk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootGuard {
    pub folder_id: Ulid,
    /// Whether the last pass saw files in the folder.
    pub had_files: bool,
}

/// Runs after a complete walk and before its result is recorded. The path of an unmounted drive
/// is an empty directory with another file id, so an empty walk counts only in the directory
/// remembered from earlier passes; any other walk makes its directory the remembered one.
#[derive(Debug, PartialEq)]
pub(super) struct GuardRootOperation {
    guard: RootGuard,
    root: String,
    /// The file id of the root before the walk.
    opened: u64,
    /// Whether the root was the same directory after the walk.
    steady: bool,
    empty: bool,
    step: GuardStep,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GuardStep {
    Identify,
    Remembered,
    Bases,
    Store,
}

type GuardTurn = Result<Next<()>, OfferError>;

impl Operation for GuardRootOperation {
    type Output = ();
    type Error = OfferError;

    fn first(&mut self) -> GuardTurn {
        Ok(Next::Call(root_call(&self.root)))
    }

    fn next(&mut self, result: IoResult) -> GuardTurn {
        match self.step {
            GuardStep::Identify => {
                self.steady = root_answer(result)? == self.opened;
                self.step = GuardStep::Remembered;
                let key = root_key(self.guard.folder_id);
                Ok(Next::Call(read_row(NODE_STATE_KEYSPACE, key)))
            }
            GuardStep::Remembered => self.remembered(result.value()?),
            GuardStep::Bases => match result.page()?.0.is_empty() {
                true => self.remember(),
                false => Err(OfferError::RootReplaced),
            },
            GuardStep::Store => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl GuardRootOperation {
    pub(super) fn new(guard: RootGuard, root: String, opened: u64, empty: bool) -> Self {
        Self {
            guard,
            root,
            opened,
            steady: false,
            empty,
            step: GuardStep::Identify,
        }
    }

    fn remembered(&mut self, row: Option<Value>) -> GuardTurn {
        let same = (row.as_ref()).is_some_and(|row| row[..] == self.opened.to_be_bytes()[..]);
        if same && self.steady {
            return Ok(Next::Done(()));
        }
        if !self.empty {
            return self.remember();
        }
        if self.guard.had_files {
            return Err(OfferError::RootReplaced);
        }
        // A folder from before the id was kept may have been emptied long ago.
        if row.is_none() && self.steady {
            return self.remember();
        }
        // Files may have been downloaded since the last walk; each one has a base row.
        self.step = GuardStep::Bases;
        Ok(Next::Call(IoCall::Page {
            space: SYNC_BASE_KEYSPACE,
            prefix: self.guard.folder_id.to_bytes().to_vec().into(),
            after: None,
            limit: 1,
        }))
    }

    /// Remembers the walked directory; one that changed during the walk proves nothing.
    fn remember(&mut self) -> GuardTurn {
        if !self.steady {
            return Ok(Next::Done(()));
        }
        self.step = GuardStep::Store;
        let value = Value::from(self.opened.to_be_bytes().to_vec());
        let row = (NODE_STATE_KEYSPACE, root_key(self.guard.folder_id), value);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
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

pub(super) fn root_answer(result: IoResult) -> Result<u64, OfferError> {
    match source_answer(result)? {
        StagingSourceEvent::RootId { file_id } => Ok(file_id),
        _ => Err(StagingSourceError::InvalidEffect.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::events::Event;

    const FOLDER: Ulid = Ulid::from_bytes([1; 16]);
    const VOLUME: u64 = 2;
    const MOUNT_POINT: u64 = 4711;

    fn root_id(file_id: u64) -> IoResult {
        let event = StagingSourceEvent::RootId { file_id };
        IoResult::Event(Box::new(Event::staging(event)))
    }

    /// The guard's answer to a walk between two looks at the root, with the remembered id read.
    fn judged(
        (opened, closed): (u64, u64),
        remembered: Option<u64>,
        (empty, had_files): (bool, bool),
    ) -> (GuardRootOperation, GuardTurn) {
        let guard = RootGuard {
            folder_id: FOLDER,
            had_files,
        };
        let mut operation = GuardRootOperation::new(guard, "/data".to_string(), opened, empty);
        operation.first().unwrap();
        operation.next(root_id(closed)).unwrap();
        let row = remembered.map(|id| Value::from(id.to_be_bytes().to_vec()));
        let turn = operation.next(IoResult::Values(vec![row]));
        (operation, turn)
    }

    fn stored(turn: GuardTurn) -> u64 {
        let Ok(Next::Call(IoCall::Write(rows))) = turn else {
            panic!("expected the id to be stored, got {turn:?}");
        };
        assert_eq!(rows[0].1, root_key(FOLDER));
        u64::from_be_bytes(rows[0].2[..].try_into().unwrap())
    }

    // An empty mount point is refused, also when the drive appears or vanishes during the walk.
    #[test]
    fn refuses_unmounted_root() {
        for looks in [
            (MOUNT_POINT, MOUNT_POINT),
            (MOUNT_POINT, VOLUME),
            (VOLUME, MOUNT_POINT),
        ] {
            let (_, turn) = judged(looks, Some(VOLUME), (true, true));
            assert_eq!(turn, Err(OfferError::RootReplaced));
        }
        // Without a remembered id, as after an upgrade, the files of the last pass decide.
        let (_, turn) = judged((MOUNT_POINT, MOUNT_POINT), None, (true, true));
        assert_eq!(turn, Err(OfferError::RootReplaced));
    }

    // Files that only the last pass downloaded are known by their base rows.
    #[test]
    fn downloaded_files_count() {
        let look = (MOUNT_POINT, MOUNT_POINT);
        let page = |rows| IoResult::Page { rows, next: None };
        let (mut guard, turn) = judged(look, Some(VOLUME), (true, false));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let base = (Key::from(vec![1]), Value::from(Vec::new()));
        let refused = guard.next(page(vec![base]));
        assert_eq!(refused, Err(OfferError::RootReplaced));
        let (mut guard, _) = judged(look, Some(VOLUME), (true, false));
        assert_eq!(stored(guard.next(page(Vec::new()))), MOUNT_POINT);
    }

    // Deleting the last file of the same directory is a deletion like any other.
    #[test]
    fn admits_emptied_folder() {
        let (_, turn) = judged((VOLUME, VOLUME), Some(VOLUME), (true, true));
        assert_eq!(turn, Ok(Next::Done(())));
    }

    // Any walk with files adopts its directory, unless that changed meanwhile.
    #[test]
    fn remembers_walked_root() {
        for remembered in [None, Some(MOUNT_POINT)] {
            let (_, turn) = judged((VOLUME, VOLUME), remembered, (false, true));
            assert_eq!(stored(turn), VOLUME);
        }
        let (_, turn) = judged((VOLUME, VOLUME), None, (true, false));
        assert_eq!(stored(turn), VOLUME);
        let (_, turn) = judged((VOLUME, MOUNT_POINT), None, (false, true));
        assert_eq!(turn, Ok(Next::Done(())));
    }
}
