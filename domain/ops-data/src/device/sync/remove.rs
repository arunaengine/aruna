//! Moves one synced file into its folder's trash. Its sync rows go first, so that a stop in between
//! never reads as a file its owner deleted everywhere.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, LocalFileEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, LocalFileEvent, LocalFileRefusal};
use aruna_core::keyspaces::{SYNC_BASE_KEYSPACE, SYNC_UPLOAD_KEYSPACE};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::structs::synced_folder::{
    ActionOutcome, SyncActionRecord, SyncedFolder, WriteGuard,
};
use aruna_core::types::{Key, Value};

use super::actions::ActionError;
use super::folder_scope;
use super::materialize::CommitMaterialize;
use super::repository::{action_entry, base_key};

#[derive(Clone, Copy, Debug, PartialEq)]
enum RemoveStep {
    ReadRows,
    TakeRows,
    MoveFile,
    Commit,
}

/// Drops the base row and the waiting upload of one file, moves it into the folder's trash outside
/// any transaction, and writes the audit row. The file is never unlinked. After a stop in between
/// the next pass takes a file that is still there as synced, and a moved one as never synced.
#[derive(Debug, PartialEq)]
pub struct RemoveEntryOperation {
    folder: SyncedFolder,
    relative: String,
    guard: WriteGuard,
    record: SyncActionRecord,
    /// The dropped rows, which a refused move puts back.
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

    /// Drops the rows that were read, with an audit row that holds until the move is recorded.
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
        let row = action_entry(&started).map_err(|_| ActionError::Unavailable)?;
        Ok(CommitMaterialize {
            writes: vec![row],
            deletes: self.keys(),
        })
    }

    /// Records what the move did. A refused move puts the rows of the entry back as they were.
    fn moved(&mut self, event: Event) -> Result<CommitMaterialize, ActionError> {
        let Event::LocalFile(event) = event else {
            return Err(ActionError::Unavailable);
        };
        let refused = matches!(event, LocalFileEvent::Refused { .. });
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
            other => {
                let label = Event::LocalFile(other).label().to_string();
                return Err(ActionError::Storage(StorageError::WriteError(label)));
            }
        };
        let mut writes = vec![action_entry(&self.record).map_err(|_| ActionError::Unavailable)?];
        if refused {
            writes.append(&mut self.taken);
        }
        Ok(CommitMaterialize {
            writes,
            deletes: Vec::new(),
        })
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
    use aruna_core::structs::synced_folder::{ActionKind, ActionScope};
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

    /// The rows of the entry as a read answers them, only the base.
    fn rows() -> IoResult {
        IoResult::Values(vec![Some(Value::from(vec![1])), None])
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

    // The rows are gone for good before the file moves, so a stop at any point leaves no base that
    // reads as a file its owner deleted; the move is recorded last.
    #[test]
    fn rows_go_first() {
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
        let audit = IoCall::Write(vec![action_entry(&started).unwrap()]);
        assert_eq!(taken, [audit, IoCall::Delete(keys)]);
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
        let moved = LocalFileEvent::Moved {
            to: ".trash/a.txt".to_string(),
        };
        remove.next(answer(moved)).unwrap();
        assert_eq!(remove.next(committed()), Ok(Next::Done(applied)));
    }

    // A refused move puts the rows back and records why.
    #[test]
    fn refused_keeps_rows() {
        let mut remove = remove();
        remove.first().unwrap();
        remove.take(rows().values().unwrap()).unwrap();
        let base = remove.taken.clone();
        assert_eq!(base.len(), 1);
        let written = commit(remove.moved(Event::LocalFile(LocalFileEvent::Refused {
            reason: LocalFileRefusal::Drifted,
        })));
        assert_eq!(remove.record.outcome, ActionOutcome::Stale);
        let mut rows = vec![action_entry(&remove.record).unwrap()];
        rows.extend(base);
        assert_eq!(written, [IoCall::Write(rows)]);
    }
}
