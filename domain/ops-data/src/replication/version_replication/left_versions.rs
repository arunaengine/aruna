//! Gives the versions a scope run could not copy jobs of their own, in the same commit that moves
//! the scope's saved place past them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::replication::ReplicationItemError;
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, ReplicateScopeInput, ReplicateScopeTarget,
};
use aruna_core::types::{Key, KeySpace, Value};
use aruna_ops_identity::queue_backoff::retry_delay_ms;
use ulid::Ulid;

type Row = (KeySpace, Key, Value);

/// A version of a scope run's window that failed, or that waits for a locked source key when it
/// carries no error.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct LeftVersion {
    pub(super) key: String,
    pub(super) version_id: Ulid,
    pub(super) error: Option<ReplicationItemError>,
}

impl LeftVersion {
    /// The job that goes on with this version alone, under the scope job's request. A failed one
    /// has spent its first attempt; a waiting one is due now and parks for its key.
    pub(super) fn job(self, scope: &BlobJobRecord, now_ms: u64, job_id: Ulid) -> BlobJobRecord {
        let attempts = u32::from(self.error.is_some());
        let delay = self.error.as_ref().map_or(0, |_| retry_delay_ms(attempts));
        BlobJobRecord {
            input: ReplicateScopeInput {
                target: ReplicateScopeTarget::Version {
                    key: self.key,
                    version_id: self.version_id,
                },
                ..scope.input.clone()
            },
            due_at_ms: now_ms.saturating_add(delay),
            attempts,
            last_error: self.error.map(|error| error.message),
            job_id,
            ..scope.clone()
        }
    }
}

/// Saves a scope job's place together with the jobs of the versions left before it. A job already
/// queued for one of them stays: it owes the same copy.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct MovePlaceOperation {
    place: Row,
    /// Each job row with the rows that go with it.
    jobs: Vec<(Row, Option<Row>)>,
    writing: bool,
}

impl Operation for MovePlaceOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let rows = self
            .jobs
            .iter()
            .map(|((space, key, _), _)| (*space, key.clone()));
        Ok(Next::Call(IoCall::Read(rows.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        self.writing = true;
        let mut writes = vec![self.place.clone()];
        for ((job, consent), stored) in self.jobs.drain(..).zip(result.values()?) {
            if stored.is_none() {
                writes.push(job);
                writes.extend(consent);
            }
        }
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

impl MovePlaceOperation {
    pub(super) fn new(place: Row, jobs: Vec<(Row, Option<Row>)>) -> Self {
        Self {
            place,
            jobs,
            writing: false,
        }
    }
}
