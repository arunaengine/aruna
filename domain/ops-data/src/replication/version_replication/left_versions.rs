//! Gives the versions a scope run could not copy jobs of their own, in the same commit that moves
//! the scope's saved place past them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::replication::plaintext::job_consent;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::PLAINTEXT_COPY_KEYSPACE;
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
/// queued for one of them stays: it owes the same copy. A new one asks for plaintext only as the
/// scope job does now, and nothing is written once that job was replaced.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct MovePlaceOperation {
    /// The scope job as its run read it, then the version jobs.
    jobs: Vec<Row>,
    /// What is written, with the place first.
    writes: Vec<Row>,
}

impl Operation for MovePlaceOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let rows = (self.jobs.iter())
            .flat_map(|(space, key, _)| [(*space, key.clone()), consent_key(key)]);
        Ok(Next::Call(IoCall::Read(rows.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.jobs.is_empty() {
            result.done()?;
            return Ok(match std::mem::take(&mut self.writes) {
                writes if writes.is_empty() => Next::Done(()),
                writes => Next::Call(IoCall::Write(writes)),
            });
        }
        let stored = result.values()?;
        let mut jobs = self.jobs.drain(..).zip(stored.as_chunks::<2>().0);
        let consent = match jobs.next() {
            Some((scope, [stored, consent])) if stored.as_ref() == Some(&scope.2) => consent,
            _ => return Ok(Next::Done(())),
        };
        let mut withdrawn = Vec::new();
        for (job, stored) in jobs {
            if let Some(queued) = &stored[0] {
                // Another request may fail for good, so the copy keeps its place and tries again.
                if foreign(queued, &job.2) || stored[1].is_some() != consent.is_some() {
                    return Err(IoError::Unfinished);
                }
                continue;
            }
            let (space, key) = consent_key(&job.1);
            match consent {
                Some(consent) => self.writes.push((space, key, consent.clone())),
                None => withdrawn.push((space, key)),
            }
            self.writes.push(job);
        }
        Ok(Next::Call(IoCall::Delete(withdrawn)))
    }
}

impl MovePlaceOperation {
    pub(super) fn new(place: Row, jobs: Vec<Row>) -> Self {
        let writes = vec![place];
        Self { jobs, writes }
    }
}

/// Whether a queued job acts for another requester or writer than `job`, or for another login of
/// one, which may be allowed less.
fn foreign(queued: &[u8], job: &[u8]) -> bool {
    let [queued, job] = [queued, job].map(|job| {
        let job = BlobJobRecord::from_bytes(job).ok()?;
        Some((job.input.auth_context, job.writer_auth_context))
    });
    queued.is_some() && queued != job
}

fn consent_key(job: &Key) -> (KeySpace, Key) {
    (PLAINTEXT_COPY_KEYSPACE, job_consent(job).into())
}
