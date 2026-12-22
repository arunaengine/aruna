//! Changes a set's local fence row in one transaction and syncs a fence other nodes act on. A
//! write that read the row before conflicts with this commit, and a conflicted change runs again.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{DISTRIBUTION_FENCE_KEYSPACE, DISTRIBUTION_PURGE_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::distribution::fence::{LocalFence, PurgeCursor, RangeFence};
use aruna_core::types::Key;
use thiserror::Error;
use ulid::Ulid;

/// One change of a fence row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FenceChange {
    /// Closes the set to incoming publications.
    Close,
    /// Fences every range for the deletion with this identity and closes the set; the purges of
    /// the named ranges start over, so none ends on progress of an earlier reclaim.
    Delete([u8; 32], Vec<Ulid>),
    /// Fences one range and keeps how many byte copies it had then.
    Range { fence: RangeFence, copies: u32 },
    /// Closes the uploads of one fenced range.
    Uploads(Ulid),
}

impl FenceChange {
    /// Applies the change and says whether it changed anything.
    fn apply(&self, local: &mut LocalFence) -> bool {
        match self {
            FenceChange::Close => !std::mem::replace(&mut local.closed, true),
            FenceChange::Delete(identity, _) => {
                let changed = local.deletion != Some(*identity) || !local.closed;
                local.deletion = Some(*identity);
                local.closed = true;
                changed
            }
            FenceChange::Range { fence, copies } => {
                let fenced = local.fence_range(fence.clone());
                if fenced {
                    local.copies.retain(|(id, _)| *id != fence.range_id);
                    local.copies.push((fence.range_id, *copies));
                }
                fenced
            }
            FenceChange::Uploads(range_id) => local.close_uploads(*range_id),
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum FenceError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("{0}")]
    Failed(String),
}

/// Applies one change to the fence row of `set_id` and outputs the row as it is afterwards. A
/// changed fence is on disk before the answer, since this node states it to others; an unchanged
/// one, and a closed set nobody is told of, costs no sync.
#[derive(Debug, PartialEq)]
pub struct UpdateFenceOperation {
    set_id: Ulid,
    change: FenceChange,
    /// The changed row, while it is synced.
    syncing: Option<LocalFence>,
}

impl Operation for UpdateFenceOperation {
    type Output = LocalFence;
    type Error = FenceError;

    fn first(&mut self) -> Result<Next<LocalFence>, FenceError> {
        let (set_id, change) = (self.set_id, self.change.clone());
        let build = move || WriteFenceOperation::new(set_id, change.clone());
        Ok(Next::Call(IoCall::retry_with(build, &set_id.to_bytes())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LocalFence>, FenceError> {
        if let Some(fence) = self.syncing.take() {
            result.done()?;
            return Ok(Next::Done(fence));
        }
        let (fence, changed) = result.child::<(LocalFence, bool), FenceError>()??;
        if !changed || self.change == FenceChange::Close {
            return Ok(Next::Done(fence));
        }
        self.syncing = Some(fence);
        Ok(Next::Call(IoCall::Sync))
    }
}

impl UpdateFenceOperation {
    pub fn new(set_id: Ulid, change: FenceChange) -> Self {
        Self {
            set_id,
            change,
            syncing: None,
        }
    }
}

/// Writes one change in one transaction and outputs the row and whether it changed.
#[derive(Debug, PartialEq)]
struct WriteFenceOperation {
    set_id: Ulid,
    change: FenceChange,
    /// The changed row, once it is being written.
    written: Option<LocalFence>,
}

impl WriteFenceOperation {
    fn new(set_id: Ulid, change: FenceChange) -> Self {
        Self {
            set_id,
            change,
            written: None,
        }
    }

    fn key(&self) -> Key {
        LocalFence::key(self.set_id).into()
    }
}

impl Operation for WriteFenceOperation {
    type Output = (LocalFence, bool);
    type Error = FenceError;

    fn first(&mut self) -> Result<Next<Self::Output>, FenceError> {
        let row = (DISTRIBUTION_FENCE_KEYSPACE, self.key());
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, FenceError> {
        if let Some(fence) = self.written.take() {
            result.done()?;
            return Ok(Next::Done((fence, true)));
        }
        let value = result.values()?.into_iter().next().flatten();
        let failed =
            |error: aruna_core::errors::ConversionError| FenceError::Failed(error.to_string());
        let mut fence = LocalFence::decode(value.as_deref()).map_err(failed)?;
        if !self.change.apply(&mut fence) {
            return Ok(Next::Done((fence, false)));
        }
        let value = fence.to_bytes().map_err(failed)?;
        let mut writes = vec![(DISTRIBUTION_FENCE_KEYSPACE, self.key(), value.into())];
        // A range fenced for a new transfer is reclaimed from its start: the purge of an earlier
        // transfer away does not cover what the member wrote since it took the range back.
        let restarted = match &self.change {
            FenceChange::Range { fence: range, .. } => vec![range.range_id],
            FenceChange::Delete(_, ranges) => ranges.clone(),
            FenceChange::Close | FenceChange::Uploads(_) => Vec::new(),
        };
        for range_id in restarted {
            let cursor = PurgeCursor::key(self.set_id, range_id);
            let reset = PurgeCursor::default().to_bytes().map_err(failed)?;
            writes.push((DISTRIBUTION_PURGE_KEYSPACE, cursor.into(), reset.into()));
        }
        self.written = Some(fence);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::types::Value;

    fn read(value: Option<&LocalFence>) -> IoResult {
        IoResult::Values(vec![value.map(|fence| fence.to_bytes().unwrap().into())])
    }

    fn set() -> Ulid {
        Ulid::from_bytes([1; 16])
    }

    fn wrote(changed: bool) -> IoResult {
        let answer = Ok::<_, FenceError>((LocalFence::default(), changed));
        IoResult::Child(ChildOutcome::new(answer))
    }

    // Others act on a stated fence, so its change is on disk before this node can state it. An
    // unchanged fence, and a closed set nobody is told of, pays for no sync.
    #[test]
    fn changed_fence_synced() {
        let range = RangeFence {
            range_id: Ulid::from_bytes([2; 16]),
            transfer_id: Ulid::from_bytes([3; 16]),
            epoch: 4,
            since_ms: 0,
            uploads_open: true,
        };
        let stated = [
            FenceChange::Range {
                fence: range.clone(),
                copies: 2,
            },
            FenceChange::Uploads(range.range_id),
            FenceChange::Delete([4; 32], vec![range.range_id]),
        ];
        let done = || Ok(Next::Done(LocalFence::default()));
        for change in stated {
            let mut update = UpdateFenceOperation::new(set(), change.clone());
            assert!(matches!(update.first(), Ok(Next::Call(IoCall::Child(_)))));
            assert_eq!(update.next(wrote(true)), Ok(Next::Call(IoCall::Sync)));
            assert_eq!(update.next(IoResult::Done), done());

            let mut unchanged = UpdateFenceOperation::new(set(), change);
            unchanged.first().unwrap();
            assert_eq!(unchanged.next(wrote(false)), done());
        }
        let mut closed = UpdateFenceOperation::new(set(), FenceChange::Close);
        closed.first().unwrap();
        assert_eq!(closed.next(wrote(true)), done());
    }

    // A change is written in the transaction; the row is answered as it is afterwards.
    #[test]
    fn closes_open_set() {
        let closed = LocalFence {
            closed: true,
            ..LocalFence::default()
        };
        let mut update = WriteFenceOperation::new(set(), FenceChange::Close);
        assert_eq!(
            update.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        let key: Key = LocalFence::key(set()).into();
        let row = (DISTRIBUTION_FENCE_KEYSPACE, key.clone());
        assert_eq!(update.first(), Ok(Next::Call(IoCall::Read(vec![row]))));
        let value = closed.to_bytes().unwrap().into();
        let write = (DISTRIBUTION_FENCE_KEYSPACE, key, value);
        assert_eq!(
            update.next(read(None)),
            Ok(Next::Call(IoCall::Write(vec![write])))
        );
        assert_eq!(update.next(IoResult::Done), Ok(Next::Done((closed, true))));
    }

    // An unchanged row is answered without a write.
    #[test]
    fn unchanged_row_kept() {
        let identity = [4; 32];
        let deleted = LocalFence {
            deletion: Some(identity),
            closed: true,
            ..LocalFence::default()
        };
        let change = FenceChange::Delete(identity, vec![set()]);
        let mut update = WriteFenceOperation::new(set(), change);
        update.first().unwrap();
        assert_eq!(
            update.next(read(Some(&deleted))),
            Ok(Next::Done((deleted, false)))
        );
    }

    // A range fenced anew resets its purge cursor in the fence's write; fencing it again for the
    // same transfer writes nothing.
    #[test]
    fn range_resets_purge() {
        let range_id = Ulid::from_bytes([2; 16]);
        let range = RangeFence {
            range_id,
            transfer_id: Ulid::from_bytes([3; 16]),
            epoch: 4,
            since_ms: 0,
            uploads_open: true,
        };
        let change = FenceChange::Range {
            fence: range.clone(),
            copies: 2,
        };
        let mut update = WriteFenceOperation::new(set(), change.clone());
        update.first().unwrap();
        let Ok(Next::Call(IoCall::Write(writes))) = update.next(read(None)) else {
            panic!("expected the fence write");
        };
        let cursor: Key = PurgeCursor::key(set(), range_id).into();
        let reset = PurgeCursor::default().to_bytes().unwrap().into();
        assert_eq!(writes[1], (DISTRIBUTION_PURGE_KEYSPACE, cursor, reset));
        let Ok(Next::Done((fenced, true))) = update.next(IoResult::Done) else {
            panic!("expected the fenced row");
        };
        assert_eq!(fenced.range(range_id), Some(&range));
        let mut again = WriteFenceOperation::new(set(), change);
        again.first().unwrap();
        assert_eq!(
            again.next(read(Some(&fenced))),
            Ok(Next::Done((fenced, false)))
        );
    }

    // Fencing the set for its deletion restarts the purge of every named range once.
    #[test]
    fn delete_resets_purge() {
        let ranges = vec![Ulid::from_bytes([2; 16]), Ulid::from_bytes([3; 16])];
        let change = FenceChange::Delete([4; 32], ranges.clone());
        let mut update = WriteFenceOperation::new(set(), change);
        update.first().unwrap();
        let Ok(Next::Call(IoCall::Write(writes))) = update.next(read(None)) else {
            panic!("expected the fence write");
        };
        let reset: Value = PurgeCursor::default().to_bytes().unwrap().into();
        let cursors: Vec<_> = (ranges.iter())
            .map(|range_id| Key::from(PurgeCursor::key(set(), *range_id)))
            .map(|key| (DISTRIBUTION_PURGE_KEYSPACE, key, reset.clone()))
            .collect();
        assert_eq!(writes[1..], cursors[..]);
    }

    // The runner's conflict is a conflict to drive again; a failed decode is not.
    #[test]
    fn conflict_retried() {
        assert!(WriteFenceOperation::is_conflict(&IoError::Conflict.into()));
        let failed = FenceError::Failed("the fence row does not decode".to_string());
        assert!(!WriteFenceOperation::is_conflict(&failed));
        let mut update = WriteFenceOperation::new(set(), FenceChange::Uploads(set()));
        update.first().unwrap();
        let garbage = IoResult::Values(vec![Some(vec![0xFF].into())]);
        assert!(matches!(update.next(garbage), Err(FenceError::Failed(_))));
    }
}
