//! Moves a table pointer once: the files the next metadata adds must be stored and live, and
//! the move writes the retirement of the replaced metadata and an optional job receipt with it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, JOB_COMMIT_KEYSPACE, JOB_KEYSPACE, TABLE_RETIREMENT_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::query::{
    GrantOwner, IcebergInput, QueryEffect, QueryError, QueryGrant, QueryOutput, QueryTask,
    ReadReach, ReadScope, WorkClass,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::{BlobHeadKey, BucketInfo};
use aruna_core::structs::storage::table_bucket::{RetirementEntry, TablePointer};
use aruna_core::structs::storage::table_job::{FinishError, claimed_row};
use aruna_core::types::{Key, Value};
use thiserror::Error;
use ulid::Ulid;

use crate::s3::bucket::table::{HeadRowOperation, ReadTableError};
use crate::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use crate::s3::object::put::{PutObjectError, PutObjectOperation, PutObjectResult};

/// How long a table read grant lasts: twice the longest maintenance slot.
const READ_GRANT_MS: u64 = 2 * 300 * 1000;

/// The table bucket a catalog change works in, and whom its worker reads act for.
#[derive(Clone, Debug, PartialEq)]
pub struct TableScope {
    pub bucket: String,
    pub info: BucketInfo,
    pub incarnation: u128,
    pub auth: AuthContext,
    pub owner: GrantOwner,
}

impl TableScope {
    /// The key of an `s3://` location in this bucket.
    pub fn key_of<'l>(&self, location: &'l str) -> Option<&'l str> {
        let rest = location.strip_prefix("s3://")?;
        rest.strip_prefix(self.bucket.as_str())?.strip_prefix('/')
    }

    /// A worker read of the files below `root`, never past a caller's request token; a job's
    /// reads outlive the token that admitted it.
    pub fn grant(&self, root: &str, now_ms: u64) -> QueryGrant {
        let end = now_ms.saturating_add(READ_GRANT_MS);
        let expires_at_ms = match &self.owner {
            GrantOwner::Caller(token) => end.min(token.expires_at_secs.saturating_mul(1000)),
            GrantOwner::Job(_) | GrantOwner::Node => end,
        };
        QueryGrant {
            auth: self.auth.clone(),
            reads: vec![ReadScope {
                group_id: self.info.group_id,
                bucket: self.bucket.clone(),
                incarnation: self.incarnation,
                reach: ReadReach::Folder(root.to_string()),
            }],
            write: None,
            expires_at_ms,
            owner: self.owner.clone(),
        }
    }

    /// Every file each snapshot of the metadata at `location` reaches, read by a worker.
    pub(crate) fn files_call(&self, root: &str, location: &str, now_ms: u64) -> IoCall {
        let task = QueryTask::TableFiles {
            input: IcebergInput {
                bucket: self.bucket.clone(),
                metadata_location: location.to_string(),
                snapshot_id: None,
            },
            all_snapshots: true,
        };
        IoCall::Effect(Box::new(Effect::Query(QueryEffect::Run {
            class: WorkClass::Maintenance,
            grant: Box::new(self.grant(root, now_ms)),
            task: Box::new(task),
        })))
    }

    /// The keys a worker's file answer names, each refused unless it lies below `root`.
    pub(crate) fn files_read(
        &self,
        root: &str,
        result: IoResult,
    ) -> Result<BTreeSet<String>, CommitTableError> {
        let Event::Query(answer) = result.event().map_err(retry)? else {
            return Err(CommitTableError::Retry(
                "the worker sent another event".into(),
            ));
        };
        let files = match *answer {
            Ok(QueryOutput::Files { files }) => files,
            Ok(_) => {
                return Err(CommitTableError::Retry(
                    "the worker answered another task".into(),
                ));
            }
            Err(error) => return Err(worker_error(error)),
        };
        let mut keys = BTreeSet::new();
        for file in files {
            let key = self.key_of(&file).filter(|key| key.starts_with(root));
            let key =
                key.ok_or_else(|| CommitTableError::Invalid(format!("{file} lies outside")))?;
            keys.insert(key.to_string());
        }
        Ok(keys)
    }
}

/// Why a pointer move did not happen.
#[derive(Debug, Error, PartialEq)]
pub enum CommitTableError {
    /// The pointer or a guarded row moved first; the caller rebuilds on fresh metadata.
    #[error("the table changed during the commit")]
    Conflict,
    /// A file the commit names is outside the table, unreadable or not stored: never retried.
    #[error("the commit is not valid: {0}")]
    Invalid(String),
    /// A busy worker pool, a deadline or storage; the same commit may succeed later.
    #[error("the commit may succeed later: {0}")]
    Retry(String),
    #[error(transparent)]
    Put(PutObjectError),
    /// The job the commit finishes lost its claim or was cancelled before the move.
    #[error(transparent)]
    Released(FinishError),
}

fn retry(error: impl ToString) -> CommitTableError {
    CommitTableError::Retry(error.to_string())
}

impl From<IoError> for CommitTableError {
    fn from(error: IoError) -> Self {
        retry(error)
    }
}

/// A worker's refusal or failure names files that cannot be read; capacity and time do not.
pub(crate) fn worker_error(error: QueryError) -> CommitTableError {
    match error {
        QueryError::Busy | QueryError::Deadline | QueryError::Unavailable(_) => retry(error),
        QueryError::Conflict(_) => CommitTableError::Conflict,
        QueryError::Refused(_)
        | QueryError::Failed(_)
        | QueryError::Taken(_)
        | QueryError::InlineTooLarge { .. } => CommitTableError::Invalid(format!(
            "the table names files that cannot be read: {error}"
        )),
    }
}

/// What one pointer move writes and requires besides the files it adds.
#[derive(Debug, PartialEq)]
pub struct CommitTable {
    /// The pointer version the next one replaces.
    pub head: Ulid,
    /// The metadata location `head` names.
    pub before: String,
    pub next_pointer: TablePointer,
    pub retired: RetirementEntry,
    /// The job commit receipt, written with the move under the job's key.
    pub receipt: Option<(Key, Value)>,
    /// Rows the move requires as read.
    pub guards: Vec<(String, Key, Option<Value>)>,
    /// The job the move finishes, its row read after every file check and fenced as read.
    pub claim: Option<ClaimFence>,
}

/// A job row the move requires to stay claimed by one attempt and not cancelled.
#[derive(Clone, Debug, PartialEq)]
pub struct ClaimFence {
    pub key: Key,
    pub token: Ulid,
}

#[derive(Debug, PartialEq)]
enum Step {
    Before,
    Next,
    Row(String),
    Head(String, Option<Value>),
    Claim(ClaimFence),
    Move,
}

/// Checks the files the next metadata adds and moves the pointer with the prepared `put`.
#[derive(Debug, PartialEq)]
pub struct CommitTableOperation {
    scope: TableScope,
    root: String,
    commit: CommitTable,
    put: Option<PutObjectOperation>,
    now_ms: u64,
    ids: IdMint,
    step: Step,
    known: BTreeSet<String>,
    added: VecDeque<String>,
    guards: Vec<(String, Key, Option<Value>)>,
}

type Turn = Result<Next<PutObjectResult>, CommitTableError>;

impl CommitTableOperation {
    /// `put` writes the next pointer's bytes; it is shaped here and runs last.
    pub fn new(
        (scope, root): (TableScope, String),
        commit: CommitTable,
        put: PutObjectOperation,
    ) -> Self {
        Self {
            scope,
            root,
            commit,
            put: Some(put),
            now_ms: 0,
            ids: IdMint::default(),
            step: Step::Before,
            known: BTreeSet::new(),
            added: VecDeque::new(),
            guards: Vec::new(),
        }
    }

    fn files(&mut self, step: Step, location: &str) -> Turn {
        self.step = step;
        let call = self.scope.files_call(&self.root, location, self.now_ms);
        Ok(Next::Call(call))
    }

    /// The head row of the next added file, read before its live check.
    fn next_file(&mut self) -> Turn {
        let Some(key) = self.added.pop_front() else {
            return self.read_claim();
        };
        let row = HeadRowOperation::new(&self.scope.bucket, &key);
        let row = row.map_err(|error| CommitTableError::Invalid(error.to_string()))?;
        self.step = Step::Row(key);
        Ok(Next::Call(IoCall::child(row)))
    }

    fn row_read(&mut self, key: String, row: Option<Value>) -> Turn {
        let Some(row) = row else {
            let message = format!("the commit names {key}, which is not stored");
            return Err(CommitTableError::Invalid(message));
        };
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: self.scope.bucket.clone(),
            key: key.clone(),
            version_id: None,
        });
        self.step = Step::Head(key, Some(row));
        Ok(Next::Call(IoCall::child(head)))
    }

    /// A live head is guarded as read; a delete after the read moves the row and fails the move.
    fn head_read(&mut self, key: String, row: Option<Value>, live: bool) -> Turn {
        if !live {
            let message = format!("the commit names {key}, which is not stored");
            return Err(CommitTableError::Invalid(message));
        }
        let head_key = BlobHeadKey::new(&self.scope.bucket, &key).to_bytes();
        let head_key = head_key.map_err(|error| CommitTableError::Invalid(error.to_string()))?;
        self.guards
            .push((BLOB_HEAD_KEYSPACE.to_string(), head_key.into(), row));
        self.next_file()
    }

    /// Reads the job row just before the move, so a lease heartbeat during the checks is fine.
    fn read_claim(&mut self) -> Turn {
        let Some(claim) = self.commit.claim.take() else {
            return self.move_pointer();
        };
        let read = IoCall::Read(vec![(JOB_KEYSPACE.to_string(), claim.key.clone())]);
        self.step = Step::Claim(claim);
        Ok(Next::Call(read))
    }

    fn move_pointer(&mut self) -> Turn {
        let put = self.put.take();
        let put = put.ok_or_else(|| retry("the pointer write already ran"))?;
        let entry_id = self.ids.mint(self.now_ms).to_bytes();
        let retired = &self.commit.retired;
        let mut rows = vec![(
            TABLE_RETIREMENT_KEYSPACE.to_string(),
            Key::from(retired.key(&self.scope.bucket, entry_id)),
            Value::from(retired.to_bytes().map_err(retry)?),
        )];
        let mut guards = std::mem::take(&mut self.commit.guards);
        if let Some((key, receipt)) = self.commit.receipt.take() {
            guards.push((JOB_COMMIT_KEYSPACE.to_string(), key.clone(), None));
            rows.push((JOB_COMMIT_KEYSPACE.to_string(), key, receipt));
        }
        guards.append(&mut self.guards);
        let put = put.with_expected_head(Some(self.commit.head));
        let put = put.with_fence(guards, Vec::new()).with_rows(rows);
        self.step = Step::Move;
        Ok(Next::Call(IoCall::child(put)))
    }
}

impl Operation for CommitTableOperation {
    type Output = PutObjectResult;
    type Error = CommitTableError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Turn {
        let before = self.commit.before.clone();
        self.files(Step::Before, &before)
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Move) {
            Step::Before => {
                self.known = self.scope.files_read(&self.root, result)?;
                let next = self.commit.next_pointer.metadata_location.clone();
                self.files(Step::Next, &next)
            }
            Step::Next => {
                let reached = self.scope.files_read(&self.root, result)?;
                let added = reached.into_iter().filter(|key| !self.known.contains(key));
                self.added = added.collect();
                self.next_file()
            }
            Step::Row(key) => {
                let row = result
                    .child::<Option<Value>, ReadTableError>()
                    .map_err(retry)?;
                self.row_read(key, row.map_err(retry)?)
            }
            Step::Head(key, row) => {
                match result
                    .child::<HeadObjectResult, HeadObjectError>()
                    .map_err(retry)?
                {
                    Ok(_) => self.head_read(key, row, true),
                    Err(
                        HeadObjectError::NoSuchKey
                        | HeadObjectError::NoSuchVersion
                        | HeadObjectError::DeleteMarker,
                    ) => self.head_read(key, row, false),
                    Err(error) => Err(retry(error)),
                }
            }
            Step::Claim(claim) => {
                let read = <[Option<Value>; 1]>::try_from(result.values()?);
                let [row] = read.map_err(|_| retry("the job row read answered another shape"))?;
                let row = claimed_row(row, claim.token).map_err(CommitTableError::Released)?;
                self.guards
                    .push((JOB_KEYSPACE.to_string(), claim.key, Some(row)));
                self.move_pointer()
            }
            Step::Move => match result
                .child::<PutObjectResult, PutObjectError>()
                .map_err(retry)?
            {
                Ok(stored) => Ok(Next::Done(stored)),
                Err(PutObjectError::HeadChanged | PutObjectError::FenceTaken) => {
                    Err(CommitTableError::Conflict)
                }
                Err(error) => Err(CommitTableError::Put(error)),
            },
        }
    }
}

#[cfg(test)]
#[path = "commit_tests.rs"]
pub(crate) mod tests;
