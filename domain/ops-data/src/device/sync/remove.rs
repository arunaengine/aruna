//! Moves one synced file into its folder's trash. Its synced bytes are forgotten first, so that a
//! stop in between never reads as a file its owner deleted everywhere.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, LocalFileEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, LocalFileEvent, LocalFileRefusal};
use aruna_core::keyspaces::{SYNC_BASE_KEYSPACE, SYNC_UPLOAD_KEYSPACE};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::structs::synced_folder::{
    ActionOutcome, SyncActionRecord, SyncBase, SyncedFolder, WriteGuard,
};
use aruna_core::types::{Key, Value};

use super::actions::ActionError;
use super::folder_scope;
use super::materialize::CommitMaterialize;
use super::repository::{action_entry, base_entry, base_key};

#[derive(Clone, Copy, Debug, PartialEq)]
enum RemoveStep {
    ReadRows,
    TakeRows,
    MoveFile,
    Commit,
}

/// Forgets the synced bytes and the waiting upload of one file, moves it into the folder's trash,
/// and drops its base row with the audit row. The file is never unlinked. After a stop in between
/// the entry still waits for its owner if it did before, and a moved file counts as never synced.
#[derive(Debug, PartialEq)]
pub struct RemoveEntryOperation {
    folder: SyncedFolder,
    relative: String,
    guard: WriteGuard,
    record: SyncActionRecord,
    /// The rows as they were, which a move that did not happen puts back.
    taken: Vec<(&'static str, Key, Value)>,
    step: RemoveStep,
}

impl RemoveEntryOperation {
    pub fn new(
        folder: SyncedFolder,
        relative: String,
        guard: WriteGuard,
        record: SyncActionRecord,
    ) -> Self {
        Self {
            folder,
            relative,
            guard,
            record,
            taken: Vec::new(),
            step: RemoveStep::ReadRows,
        }
    }

    /// The rows of the entry. A late answer to its upload finds none of them after the removal, so
    /// it does not bring the entry back.
    fn keys(&self) -> Vec<(&'static str, Key)> {
        let key = base_key(self.folder.folder_id, &self.relative);
        vec![
            (SYNC_BASE_KEYSPACE, key.clone()),
            (SYNC_UPLOAD_KEYSPACE, key),
        ]
    }

    /// Forgets the synced bytes in the rows that were read, with an audit row that holds until the
    /// move is recorded.
    fn take(&mut self, values: Vec<Option<Value>>) -> Result<CommitMaterialize, ActionError> {
        let rows = self.keys().into_iter().zip(values);
        self.taken = rows
            .filter_map(|((space, key), value)| Some((space, key, value?)))
            .collect();
        let started = SyncActionRecord {
            outcome: ActionOutcome::Failed {
                reason: "interrupted".to_string(),
            },
            ..self.record.clone()
        };
        let mut writes = vec![action_entry(&started).map_err(|_| ActionError::Unavailable)?];
        let mut deletes = self.keys();
        let base = (self.taken.iter()).find(|(space, ..)| *space == SYNC_BASE_KEYSPACE);
        if let Some(base) = base.and_then(|(.., row)| SyncBase::from_bytes(row).ok()) {
            let forgotten = SyncBase {
                synced: None,
                ..base
            };
            let row = base_entry(self.folder.folder_id, &self.relative, &forgotten);
            writes.push(row.map_err(|_| ActionError::Unavailable)?);
            deletes.retain(|(space, _)| *space != SYNC_BASE_KEYSPACE);
        }
        Ok(CommitMaterialize { writes, deletes })
    }

    /// Records what the move did. Without a move the rows of the entry come back as they were.
    fn moved(&mut self, event: Event) -> Result<CommitMaterialize, ActionError> {
        let Event::LocalFile(event) = event else {
            return Err(ActionError::Unavailable);
        };
        let moved = matches!(event, LocalFileEvent::Moved { .. });
        self.record = match event {
            // The trash path is the evidence the bytes still exist.
            LocalFileEvent::Moved { to } => SyncActionRecord {
                trashed_to: Some(to),
                outcome: ActionOutcome::Applied,
                ..self.record.clone()
            },
            LocalFileEvent::Refused { reason } => SyncActionRecord {
                outcome: match reason {
                    LocalFileRefusal::Drifted => ActionOutcome::Stale,
                    other => ActionOutcome::Failed {
                        reason: format!("{other:?}"),
                    },
                },
                ..self.record.clone()
            },
            LocalFileEvent::Error { message } => SyncActionRecord {
                outcome: ActionOutcome::Failed { reason: message },
                ..self.record.clone()
            },
            other => {
                let label = Event::LocalFile(other).label().to_string();
                return Err(ActionError::Storage(StorageError::WriteError(label)));
            }
        };
        let mut writes = vec![action_entry(&self.record).map_err(|_| ActionError::Unavailable)?];
        let mut deletes = Vec::new();
        match moved {
            true => deletes = self.keys(),
            false => writes.append(&mut self.taken),
        }
        Ok(CommitMaterialize { writes, deletes })
    }
}

impl Operation for RemoveEntryOperation {
    type Output = SyncActionRecord;
    type Error = ActionError;

    fn first(&mut self) -> Result<Next<SyncActionRecord>, ActionError> {
        Ok(Next::Call(IoCall::Read(self.keys())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SyncActionRecord>, ActionError> {
        match self.step {
            RemoveStep::ReadRows => {
                let take = self.take(result.values()?)?;
                self.step = RemoveStep::TakeRows;
                Ok(Next::Call(take.call(&self.relative)))
            }
            RemoveStep::TakeRows => {
                result.child::<(), IoError>()??;
                let effect = LocalFileEffect::MoveAside {
                    root: self.folder.root.clone(),
                    relative: self.relative.clone(),
                    guard: self.guard.clone(),
                };
                self.step = RemoveStep::MoveFile;
                Ok(Next::Call(IoCall::Effect(Box::new(Effect::LocalFile(
                    effect,
                )))))
            }
            RemoveStep::MoveFile => {
                let commit = self.moved(result.event()?)?;
                self.step = RemoveStep::Commit;
                Ok(Next::Call(commit.call(&self.relative)))
            }
            RemoveStep::Commit => {
                result.child::<(), IoError>()??;
                Ok(Next::Done(self.record.clone()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::None
    }

    /// The folder's pass scope; a child of an action runs under the action's own hold.
    fn hold_scope(&self) -> Option<HoldScope> {
        Some(folder_scope(self.folder.folder_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::sync::reconcile::pure_tests::folder;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::synced_folder::{
        ActionKind, ActionScope, EntryState, PendingMark, SyncedBytes,
    };
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    fn record() -> SyncActionRecord {
        SyncActionRecord {
            action_id: Ulid::from_bytes([5u8; 16]),
            folder_id: folder().folder_id,
            kind: ActionKind::RemoveLocal,
            scope: ActionScope::Entry {
                relative: "a.txt".to_string(),
            },
            actor: UserId::new(Ulid::nil(), RealmId::from_bytes([7u8; 32])),
            at_ms: 1,
            before: None,
            after: None,
            outcome: ActionOutcome::Applied,
            trashed_to: None,
            entries: 0,
        }
    }

    fn remove() -> RemoveEntryOperation {
        RemoveEntryOperation::new(
            folder(),
            "a.txt".to_string(),
            WriteGuard::MustNotExist,
            record(),
        )
    }

    fn answer(event: LocalFileEvent) -> IoResult {
        IoResult::Event(Box::new(Event::LocalFile(event)))
    }

    fn committed() -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<(), IoError>(())))
    }

    /// An entry that waits for its owner because the realm deleted the file.
    fn base() -> SyncBase {
        let version = Ulid::from_bytes([4u8; 16]);
        SyncBase {
            synced: Some(SyncedBytes {
                fingerprint: "4-1".to_string(),
                blake3: [7; 32],
                size: 4,
                remote_version_id: version,
            }),
            local_version_id: None,
            synced_at_ms: 1,
            entry: EntryState::RemoteDeleted {
                remote_version: version,
            },
            pending_at: Some(PendingMark {
                fingerprint: Some("4-1".to_string()),
                remote_version: Some(Ulid::from_bytes([5u8; 16])),
            }),
            local: None,
            remote: None,
        }
    }

    /// The rows of the entry as a read answers them, only the base.
    fn rows() -> IoResult {
        let base = Value::from(base().to_bytes().unwrap());
        IoResult::Values(vec![Some(base), None])
    }

    fn commit(result: Result<CommitMaterialize, ActionError>) -> Vec<IoCall> {
        let mut commit = result.unwrap();
        assert_eq!(commit.transaction(), TransactionMode::Write);
        let mut calls = Vec::new();
        let mut turn = commit.first();
        while let Ok(Next::Call(call)) = turn {
            calls.push(call);
            turn = commit.next(IoResult::Done);
        }
        assert_eq!(turn, Ok(Next::Done(())));
        calls
    }

    // The synced bytes are gone for good before the file moves, so a stop at any point leaves no
    // base that reads as a file its owner deleted. The entry itself still waits for its owner, and
    // goes only with the record of the move.
    #[test]
    fn synced_goes_first() {
        let mut remove = remove();
        assert_eq!(remove.transaction(), TransactionMode::None);
        let scope = super::super::folder_scope(folder().folder_id);
        assert_eq!(remove.hold_scope(), Some(scope));
        let keys = remove.keys();
        assert_eq!(remove.first(), Ok(Next::Call(IoCall::Read(keys.clone()))));
        let started = SyncActionRecord {
            outcome: ActionOutcome::Failed {
                reason: "interrupted".to_string(),
            },
            ..record()
        };
        let taken = commit(super::tests::remove().take(rows().values().unwrap()));
        let forgotten = SyncBase {
            synced: None,
            ..base()
        };
        let waiting = base_entry(folder().folder_id, "a.txt", &forgotten).unwrap();
        let writes = IoCall::Write(vec![action_entry(&started).unwrap(), waiting]);
        assert_eq!(taken, [writes, IoCall::Delete(vec![keys[1].clone()])]);
        assert!(matches!(
            remove.next(rows()),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(matches!(
            remove.next(committed()),
            Ok(Next::Call(IoCall::Effect(_)))
        ));
        let applied = SyncActionRecord {
            trashed_to: Some(".trash/a.txt".to_string()),
            ..record()
        };
        let moved = || LocalFileEvent::Moved {
            to: ".trash/a.txt".to_string(),
        };
        remove.next(answer(moved())).unwrap();
        assert_eq!(remove.next(committed()), Ok(Next::Done(applied.clone())));
        let recorded = commit(remove.moved(Event::LocalFile(moved())));
        let audit = IoCall::Write(vec![action_entry(&applied).unwrap()]);
        assert_eq!(recorded, [audit, IoCall::Delete(keys)]);
    }

    // A move that did not happen, refused or failed, puts the rows back and records why.
    #[test]
    fn unmoved_keeps_rows() {
        let failed = ActionOutcome::Failed {
            reason: "no space".to_string(),
        };
        for (event, outcome) in [
            (
                LocalFileEvent::Refused {
                    reason: LocalFileRefusal::Drifted,
                },
                ActionOutcome::Stale,
            ),
            (
                LocalFileEvent::Error {
                    message: "no space".to_string(),
                },
                failed,
            ),
        ] {
            let mut remove = remove();
            remove.first().unwrap();
            remove.take(rows().values().unwrap()).unwrap();
            let written = commit(remove.moved(Event::LocalFile(event)));
            assert_eq!(remove.record.outcome, outcome);
            let audit = action_entry(&remove.record).unwrap();
            let kept = base_entry(folder().folder_id, "a.txt", &base()).unwrap();
            assert_eq!(written, [IoCall::Write(vec![audit, kept])]);
        }
    }
}
