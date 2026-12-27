//! Runs the steps a fenced group authorization write shares: the read, the write, the stale
//! conflict deletes, the bucket fence read and the key epoch marks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::KnownClocks;
use aruna_core::calls::{IoCall, IoError, IoResult};
use aruna_core::errors::StorageError;
use aruna_core::placement::fence::WriteFence;
use aruna_core::types::{GroupId, Key, KeySpace, Value};

use crate::auth::epoch_due::DueMarks;

/// What the write transaction waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Read,
    Write,
    Delete,
    Fence,
    Marks,
}

/// What a fenced group authorization write does with the next answer.
pub enum FencedStep {
    /// The group authorization, its reducer state and the realm config, to build the write from.
    Read([Option<Value>; 3]),
    Call(IoCall),
    /// The bucket fence refused the write.
    Fenced,
    Done,
}

/// The shared state of a fenced group authorization write.
#[derive(Debug, PartialEq)]
pub struct FencedStage {
    stage: Stage,
    deletes: Vec<(KeySpace, Key)>,
    /// Bucket the authorization rows publish onto, read inside the write transaction.
    pub fence: WriteFence,
    /// What the author of the change knows, from the same read as the documents.
    pub known_clocks: KnownClocks,
    pub marks: DueMarks,
}

impl FencedStage {
    pub fn new(group_id: GroupId) -> Self {
        Self {
            stage: Stage::Read,
            deletes: Vec::new(),
            fence: Default::default(),
            known_clocks: Default::default(),
            marks: DueMarks::new(Some(group_id), 0),
        }
    }

    /// Notes the sent write; `deletes` follow it.
    pub fn written(&mut self, deletes: Vec<(KeySpace, Key)>) {
        self.deletes = deletes;
        self.stage = Stage::Write;
    }

    /// The step after `result`; a failed epoch mark is a storage write error.
    pub fn step(&mut self, result: IoResult) -> Result<FencedStep, IoError> {
        match self.stage {
            Stage::Read => {
                let (documents, known) = super::member_rows(result)?;
                self.known_clocks = known;
                Ok(FencedStep::Read(documents))
            }
            Stage::Write if !self.deletes.is_empty() => {
                result.done()?;
                self.stage = Stage::Delete;
                let deletes = std::mem::take(&mut self.deletes);
                Ok(FencedStep::Call(IoCall::Delete(deletes)))
            }
            Stage::Write | Stage::Delete => {
                result.done()?;
                Ok(self.after_writes())
            }
            Stage::Fence => {
                let IoResult::Values(values) = result else {
                    return Err(IoError::Unfinished);
                };
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Ok(FencedStep::Fenced);
                }
                Ok(self.marks())
            }
            Stage::Marks => match self.marks.next(result, true) {
                Ok(Some(call)) => Ok(FencedStep::Call(call)),
                Ok(None) => Ok(FencedStep::Done),
                Err(error) => Err(IoError::Storage(StorageError::WriteError(
                    error.to_string(),
                ))),
            },
        }
    }

    /// Takes the bucket's fence inside the transaction before committing, so a departing
    /// holder's close rejects or conflicts this write.
    fn after_writes(&mut self) -> FencedStep {
        if self.fence.is_empty() {
            return self.marks();
        }
        self.stage = Stage::Fence;
        FencedStep::Call(IoCall::Read(self.fence.reads()))
    }

    fn marks(&mut self) -> FencedStep {
        self.stage = Stage::Marks;
        FencedStep::Call(self.marks.first())
    }
}
