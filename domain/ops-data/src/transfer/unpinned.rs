//! Permanently deletes chosen object versions that no release pins, a bounded batch at a time,
//! for table collection and query result expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::structs::storage::table_bucket::TableWrite;
use aruna_core::types::{Key, Value};
use thiserror::Error;

use crate::s3::object::delete::DeleteObjectError;
use crate::s3::object::delete::bulk::{
    BulkDeleteEntry, BulkDeleteInput, BulkDeleteOperation, BulkDeleteOutcome,
};
use crate::transfer::pinned::{PinnedError, ReleaseGuards, VersionPinsOperation};
use crate::transfer::release::BucketScope;

/// Versions one pin check and its deletes cover at most.
pub const PURGE_BATCH: usize = 1000;

/// What happened to one candidate version.
#[derive(Debug, PartialEq)]
pub enum PurgeOutcome {
    /// Deleted now, or already gone.
    Purged,
    /// A release pins it, so it stays.
    Pinned,
    /// Its delete failed, for example because a fence row changed; a later pass retries it.
    Failed(DeleteObjectError),
}

#[derive(Debug, Error, PartialEq)]
pub enum PurgeVersionsError {
    /// The releases could not all be checked, so nothing of the batch was deleted.
    #[error(transparent)]
    Pins(#[from] PinnedError),
    #[error(transparent)]
    Delete(#[from] DeleteObjectError),
    #[error(transparent)]
    Io(#[from] aruna_core::calls::IoError),
}

#[derive(Debug, PartialEq)]
pub struct PurgeVersionsInput {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub info: BucketInfo,
    /// The purge runs as this principal; scheduled sweeps pass the realm's nil user, which is
    /// never authorized for anything and only names the deleter.
    pub auth: AuthContext,
    pub candidates: Vec<MembershipQuery>,
    /// Rows each delete transaction must still read as given, such as a pointer head.
    pub fences: Vec<(&'static str, Key, Option<Value>)>,
    /// The class the deletes take in a table bucket, which refuses unclassed ones.
    pub table: Option<TableWrite>,
}

#[derive(Debug, PartialEq)]
enum Step {
    Pins,
    Deletes(Vec<MembershipQuery>),
}

/// Checks every batch against the bucket's releases in retention mode, then deletes the
/// unpinned versions with the release guards and the caller's fences in each transaction.
#[derive(Debug, PartialEq)]
pub struct PurgeVersionsOperation {
    input: PurgeVersionsInput,
    pending: VecDeque<MembershipQuery>,
    batch: Vec<MembershipQuery>,
    step: Step,
    outcomes: Vec<(MembershipQuery, PurgeOutcome)>,
    stops: bool,
}

type Turn = Result<Next<Vec<(MembershipQuery, PurgeOutcome)>>, PurgeVersionsError>;

impl PurgeVersionsOperation {
    pub fn new(mut input: PurgeVersionsInput) -> Self {
        let pending = std::mem::take(&mut input.candidates).into();
        Self {
            input,
            pending,
            batch: Vec::new(),
            step: Step::Pins,
            outcomes: Vec::new(),
            stops: false,
        }
    }

    /// Ends the purge at its first failed delete, so no delete follows a known fault.
    pub fn stop_on_failure(mut self) -> Self {
        self.stops = true;
        self
    }

    fn next_batch(&mut self) -> Turn {
        let size = self.pending.len().min(PURGE_BATCH);
        if size == 0 {
            return Ok(Next::Done(std::mem::take(&mut self.outcomes)));
        }
        self.batch = self.pending.drain(..size).collect();
        self.step = Step::Pins;
        let scope = BucketScope {
            realm_id: self.input.realm_id,
            node_id: self.input.node_id,
            bucket: &self.input.bucket,
            info: &self.input.info,
        };
        let pins = VersionPinsOperation::new(scope, &self.input.auth, self.batch.clone());
        Ok(Next::Call(IoCall::child(pins)))
    }

    fn pins_checked(&mut self, pinned: Vec<bool>, guards: ReleaseGuards) -> Turn {
        let batch = std::mem::take(&mut self.batch);
        let (kept, free): (Vec<_>, Vec<_>) =
            (batch.into_iter().zip(pinned)).partition(|pair| pair.1);
        self.outcomes.extend(
            kept.into_iter()
                .map(|(query, _)| (query, PurgeOutcome::Pinned)),
        );
        let free: Vec<MembershipQuery> = free.into_iter().map(|(query, _)| query).collect();
        if free.is_empty() {
            return self.next_batch();
        }
        let input = &self.input;
        let mut fences = guards;
        fences.extend(input.fences.iter().cloned());
        let delete = BulkDeleteOperation::new(BulkDeleteInput {
            bucket: input.bucket.clone(),
            entries: (free.iter())
                .map(|query| BulkDeleteEntry {
                    key: query.key.clone(),
                    version_id: Some(query.version_id),
                    if_match: None,
                })
                .collect(),
            group_id: input.info.group_id,
            realm_id: input.realm_id,
            node_id: input.node_id,
            deleted_by: input.auth.user_id,
            restrictions: None,
            guards: fences,
            table: input.table,
        });
        let delete = match self.stops {
            true => delete.stop_on_failure(),
            false => delete,
        };
        self.step = Step::Deletes(free);
        Ok(Next::Call(IoCall::child(delete)))
    }

    fn deleted(&mut self, queries: Vec<MembershipQuery>, results: Vec<BulkDeleteOutcome>) -> Turn {
        for (query, outcome) in queries.into_iter().zip(results) {
            let outcome = match outcome.result {
                Ok(_) | Err(DeleteObjectError::NoSuchVersion) => PurgeOutcome::Purged,
                Err(error) => PurgeOutcome::Failed(error),
            };
            self.outcomes.push((query, outcome));
        }
        let failed =
            (self.outcomes.iter()).any(|(_, outcome)| matches!(outcome, PurgeOutcome::Failed(_)));
        if self.stops && failed {
            return Ok(Next::Done(std::mem::take(&mut self.outcomes)));
        }
        self.next_batch()
    }
}

impl Operation for PurgeVersionsOperation {
    type Output = Vec<(MembershipQuery, PurgeOutcome)>;
    type Error = PurgeVersionsError;

    fn first(&mut self) -> Turn {
        self.next_batch()
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Pins) {
            Step::Pins => {
                let (pinned, guards) =
                    result.child::<(Vec<bool>, ReleaseGuards), PinnedError>()??;
                self.pins_checked(pinned, guards)
            }
            Step::Deletes(queries) => {
                let results = result.child::<Vec<BulkDeleteOutcome>, DeleteObjectError>()??;
                self.deleted(queries, results)
            }
        }
    }
}

#[cfg(test)]
#[path = "unpinned_tests.rs"]
mod tests;
