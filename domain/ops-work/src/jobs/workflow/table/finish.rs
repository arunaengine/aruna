//! Finishes a table job on its owner node: rechecks what admission captured as the job's caller,
//! copies the job's files into the table and moves the pointer once, fenced on the job's claim.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::JOB_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::query::{
    GrantOwner, IcebergInput, ManifestBytes, QueryEffect, QueryError, QueryOutput, QueryTask,
    WorkClass,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::table_bucket::{
    RetiredKind, RetirementEntry, TABLES_PREFIX, TableBucket, TablePointer, pointer_key,
    removed_lists, table_root,
};
use aruna_core::structs::storage::table_job::{FinishError, TableFinish, TableReceipt};
use aruna_core::types::Value;
use aruna_ops_data::s3::bucket::commit::{
    CommitTable, CommitTableError, CommitTableOperation, TableScope,
};
use aruna_ops_data::s3::bucket::encryption::{ModeReadError, ReadModeOperation};
use aruna_ops_data::s3::bucket::table::{ReadTableError, ReadTableOperation};
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};
use aruna_ops_data::s3::object::put::PutObjectResult;
use aruna_ops_identity::auth::bearer_token::{AccountDeactivatedOperation, UserCutoffOperation};
use aruna_ops_identity::auth::error::{ArunaBearerError, AuthorizeError};
use ulid::Ulid;

use super::super::receipt::{ReceiptRows, ReceiptRowsOperation};
use super::copy::{CopiedFiles, CopyFilesOperation};
use super::store::{
    FinishScope, StoreObjectOperation, authorize_error, collect, collected, complete_call,
    read_failure, refused, retry, table_read,
};

/// Pointer moves that lose to another writer are built again on its metadata this often.
const COMMIT_TRIES: usize = 5;

#[derive(Debug, PartialEq)]
enum Step {
    Rows,
    Account,
    Cutoff,
    Registration,
    Mode,
    Bucket,
    AllowTable,
    Copy,
    Pointer,
    PointerBytes(Ulid),
    Metadata(Ulid, TablePointer),
    MetadataBytes(Ulid, TablePointer),
    Query,
    Stored,
    Guard,
    Commit,
    Recorded,
}

/// What the worker built on the current metadata: the next metadata file and its manifests.
#[derive(Debug, PartialEq)]
struct Built {
    head: Ulid,
    current: TablePointer,
    before: String,
    location: String,
    json: String,
    snapshot_id: i64,
    files: VecDeque<(String, Vec<u8>)>,
}

/// Commits the finished table job of `finish`, at most once across all its attempts. Only a
/// refusal the caller can never fix is permanent; outages and lost races stay retryable.
#[derive(Debug, PartialEq)]
pub struct FinishTableOperation {
    finish: TableFinish,
    ids: (RealmId, NodeId),
    routing: NodeRouting,
    now_ms: u64,
    step: Step,
    scope: Option<FinishScope>,
    copied: Option<CopiedFiles>,
    built: Option<Built>,
    tries: usize,
}

type FinishNext = Result<Next<()>, FinishError>;

impl FinishTableOperation {
    pub fn new(finish: TableFinish, ids: (RealmId, NodeId), routing: NodeRouting) -> Self {
        Self {
            finish,
            ids,
            routing,
            now_ms: 0,
            step: Step::Rows,
            scope: None,
            copied: None,
            built: None,
            tries: 0,
        }
    }

    fn call(&mut self, step: Step, call: IoCall) -> FinishNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scope(&self) -> Result<&FinishScope, FinishError> {
        self.scope
            .as_ref()
            .ok_or_else(|| retry("the table bucket was not read"))
    }

    fn root(&self) -> String {
        let job = &self.finish.job;
        table_root(&job.namespace, &job.table, &job.table_uuid)
    }

    fn read_pointer(&mut self) -> FinishNext {
        let job = &self.finish.job;
        let key = pointer_key(&job.namespace, &job.table);
        let scope = self.scope()?;
        let read = scope.read((scope.table.group_id, &scope.bucket, &key), None);
        self.call(Step::Pointer, read)
    }

    /// Asks a worker for the next snapshot of the table from the copied files.
    fn build(&mut self, head: Ulid, current: TablePointer, before: String) -> FinishNext {
        let scope = self.scope()?;
        let files = self
            .copied
            .as_ref()
            .map(|copied| copied.files.clone())
            .unwrap_or_default();
        let job = &self.finish.job;
        let task = QueryTask::FinishCommit {
            input: IcebergInput {
                bucket: scope.bucket.clone(),
                metadata_location: current.metadata_location.clone(),
                snapshot_id: None,
            },
            files,
            base_snapshot_id: job.base_snapshot_id,
            replaced: job.replaced.clone(),
        };
        let grant = table_read(scope, self.root(), self.now_ms);
        self.built = Some(Built {
            head,
            current,
            before,
            location: String::new(),
            json: String::new(),
            snapshot_id: 0,
            files: VecDeque::new(),
        });
        let effect = Effect::Query(QueryEffect::Run {
            class: WorkClass::Maintenance,
            grant: Box::new(grant),
            task: Box::new(task),
        });
        self.call(Step::Query, IoCall::Effect(Box::new(effect)))
    }

    /// The worker's next metadata, each of its files checked to lie in the table's metadata.
    fn built(&mut self, answer: Result<QueryOutput, QueryError>) -> FinishNext {
        let output = answer.map_err(|error| match error {
            QueryError::Busy | QueryError::Deadline | QueryError::Unavailable(_) => retry(error),
            QueryError::Conflict(reason) => {
                refused(format!("the compaction base no longer holds: {reason}"))
            }
            QueryError::Refused(_) | QueryError::Failed(_) | QueryError::Taken(_) => {
                refused(error.to_string())
            }
        })?;
        let QueryOutput::Committed {
            location,
            json,
            snapshot_id,
            manifests,
        } = output
        else {
            return Err(retry("the worker answered another task"));
        };
        let metadata = format!("s3://{}/{}metadata/", self.scope()?.bucket, self.root());
        let inside = |location: &str| {
            let key = location.strip_prefix(&metadata)?;
            Some(format!("{}metadata/{key}", self.root()))
        };
        let mut files = VecDeque::new();
        for ManifestBytes { location, bytes } in manifests {
            let key = inside(&location).ok_or_else(|| retry("a manifest lies outside"))?;
            files.push_back((key, bytes));
        }
        let key = inside(&location).ok_or_else(|| retry("the metadata lies outside"))?;
        files.push_back((key, json.clone().into_bytes()));
        let built = self
            .built
            .as_mut()
            .ok_or_else(|| retry("nothing was built"))?;
        (built.location, built.json, built.snapshot_id, built.files) =
            (location, json, snapshot_id, files);
        self.store_next()
    }

    /// Stores the manifests and then the metadata file create-only, before the pointer moves.
    fn store_next(&mut self) -> FinishNext {
        let built = self
            .built
            .as_mut()
            .ok_or_else(|| retry("nothing was built"))?;
        let Some((key, bytes)) = built.files.pop_front() else {
            return self.call(
                Step::Guard,
                IoCall::child(ReceiptRowsOperation::new(self.finish.job_id)),
            );
        };
        let scope = self.scope()?;
        let plan = &self
            .copied
            .as_ref()
            .ok_or_else(|| retry("nothing was copied"))?
            .plan;
        let store = StoreObjectOperation::bytes(scope, plan, &key, bytes);
        self.call(Step::Stored, IoCall::child(store))
    }

    /// Moves the pointer with the receipt, guarded on the job row as read just now.
    fn commit(&mut self, job_row: Value) -> FinishNext {
        let built = self
            .built
            .take()
            .ok_or_else(|| retry("nothing was built"))?;
        let (scope, finish) = (self.scope()?.clone(), &self.finish);
        let job = &finish.job;
        let next = TablePointer {
            sequence_number: built.current.sequence_number + 1,
            metadata_location: built.location.clone(),
            updated_at_ms: self.now_ms,
            ..built.current.clone()
        };
        let retired = RetirementEntry {
            kind: RetiredKind::ReplacedMetadata,
            namespace: job.namespace.clone(),
            table: job.table.clone(),
            table_uuid: built.current.table_uuid.clone(),
            metadata_location: built.current.metadata_location.clone(),
            removed_manifest_lists: removed_lists(&built.before, &built.json).map_err(retry)?,
            retired_at_ms: self.now_ms,
        };
        let receipt = TableReceipt {
            attempt: finish.attempt,
            bucket: scope.bucket.clone(),
            incarnation: job.incarnation,
            namespace: job.namespace.clone(),
            table: job.table.clone(),
            table_uuid: job.table_uuid.clone(),
            metadata_location: built.location.clone(),
            snapshot_id: built.snapshot_id,
            output_summary: format!("{} files", self.copied_count()),
        };
        let key = TableReceipt::key(finish.job_id);
        let commit = CommitTable {
            head: built.head,
            before: built.current.metadata_location.clone(),
            next_pointer: next.clone(),
            retired,
            receipt: Some((key.clone(), receipt.to_bytes().map_err(retry)?.into())),
            guards: vec![(JOB_KEYSPACE.to_string(), key, Some(job_row))],
        };
        let plan = &self
            .copied
            .as_ref()
            .ok_or_else(|| retry("nothing was copied"))?
            .plan;
        let bytes = next.to_json().map_err(retry)?;
        let pointer = pointer_key(&job.namespace, &job.table);
        let size = bytes.len() as u64;
        let body = aruna_core::stream::BackendStream::once(bytes::Bytes::from(bytes));
        let put = plan.put(&scope, &pointer, body, size);
        let table = TableScope {
            bucket: scope.bucket.clone(),
            info: scope.table.clone(),
            incarnation: scope.incarnation,
            auth: scope.auth.clone(),
            owner: GrantOwner::Node,
        };
        let operation = CommitTableOperation::new((table, self.root()), commit, put);
        self.call(Step::Commit, IoCall::child(operation))
    }

    fn copied_count(&self) -> usize {
        self.copied.as_ref().map_or(0, |copied| copied.files.len())
    }
}

impl Operation for FinishTableOperation {
    type Output = ();
    type Error = FinishError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> FinishNext {
        let rows = ReceiptRowsOperation::new(self.finish.job_id);
        self.call(Step::Rows, IoCall::child(rows))
    }

    fn next(&mut self, result: IoResult) -> FinishNext {
        let job = self.finish.job.clone();
        let (realm_id, node_id) = self.ids;
        match std::mem::replace(&mut self.step, Step::Commit) {
            Step::Rows => {
                let rows = result.child::<ReceiptRows, FinishError>()??;
                if rows.receipt.is_some() {
                    return Ok(Next::Done(()));
                }
                rows.fenced(self.finish.token)?;
                // The finish acts as the caller was admitted: its restrictions and session hold.
                if job.auth.user_id != self.finish.created_by || job.auth.realm_id != realm_id {
                    return Err(refused("the job's admitted caller is not its creator"));
                }
                let check = AccountDeactivatedOperation::new(&job.auth.user_id);
                self.call(Step::Account, IoCall::child(check))
            }
            Step::Account => match result.child::<bool, ArunaBearerError>()? {
                Ok(false) => {
                    let cutoff = UserCutoffOperation::new(realm_id, &job.auth.user_id);
                    self.call(Step::Cutoff, IoCall::child(cutoff))
                }
                Ok(true) => Err(refused("the job's owner is deactivated")),
                Err(error) => Err(retry(error)),
            },
            // A cutoff after the admitting token revokes the job; its lifetime alone does not.
            Step::Cutoff => match result.child::<Option<u64>, ArunaBearerError>()? {
                Ok(Some(cutoff)) if job.grant.issued_at_secs < cutoff => {
                    Err(refused("the token that admitted the job was revoked"))
                }
                Ok(_) => {
                    let read = ReadTableOperation::new(job.bucket.clone());
                    self.call(Step::Registration, IoCall::child(read))
                }
                Err(error) => Err(retry(error)),
            },
            Step::Registration => {
                let row = result.child::<Option<TableBucket>, ReadTableError>()?;
                match row.map_err(retry)? {
                    Some(row) if row.incarnation == job.incarnation => {
                        let read = ReadModeOperation::new(&job.bucket);
                        self.call(Step::Mode, IoCall::child(read))
                    }
                    Some(_) => Err(refused("the table bucket was recreated after admission")),
                    None => Err(refused("the bucket is no table bucket")),
                }
            }
            Step::Mode => match result.child::<EncryptionMode, ModeReadError>()? {
                Ok(EncryptionMode::VaultLocked) => Err(refused("the table bucket is vault locked")),
                Ok(_) => {
                    let read = GetBucketOperation::new(job.bucket.clone());
                    self.call(Step::Bucket, IoCall::child(read))
                }
                Err(error) => Err(retry(error)),
            },
            Step::Bucket => {
                let table = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => info,
                    Err(GetBucketError::NotFound) => return Err(refused("the bucket is gone")),
                    Err(error) => return Err(retry(error)),
                };
                let scope = FinishScope {
                    ids: (realm_id, node_id),
                    auth: job.auth.clone(),
                    bucket: job.bucket.clone(),
                    incarnation: job.incarnation,
                    table,
                };
                let path = format!("{TABLES_PREFIX}{}/{}", job.namespace, job.table);
                let call = scope.authorize((scope.table.group_id, &job.bucket, &path), true);
                self.scope = Some(scope);
                self.call(Step::AllowTable, call)
            }
            Step::AllowTable => {
                result
                    .child::<(), AuthorizeError>()?
                    .map_err(authorize_error)?;
                let copy = CopyFilesOperation::new(
                    self.scope()?.clone(),
                    &self.finish,
                    self.routing.clone(),
                );
                self.call(Step::Copy, IoCall::child(copy))
            }
            Step::Copy => {
                self.copied = Some(result.child::<CopiedFiles, FinishError>()??);
                self.read_pointer()
            }
            Step::Pointer => match result.child::<GetObjectResult, GetObjectError>()? {
                Ok(read) => {
                    let head = read.resolved_version_id.or(read.version_id);
                    let head = head.ok_or_else(|| retry("the pointer read named no version"))?;
                    self.call(Step::PointerBytes(head), collect(read))
                }
                Err(
                    GetObjectError::NoSuchKey
                    | GetObjectError::NoSuchVersion
                    | GetObjectError::DeleteMarker,
                ) => Err(refused("the table was dropped")),
                Err(error) => Err(read_failure(error, (&job.bucket, "the pointer"))),
            },
            Step::PointerBytes(head) => {
                let current = TablePointer::from_json(&collected(result)?).map_err(retry)?;
                if current.table_uuid != job.table_uuid {
                    return Err(refused("the table was replaced after admission"));
                }
                let prefix = format!("s3://{}/", job.bucket);
                let key = current
                    .metadata_location
                    .strip_prefix(&prefix)
                    .map(str::to_string);
                let key = key.ok_or_else(|| refused("the pointer names another bucket"))?;
                let scope = self.scope()?;
                let read = scope.read((scope.table.group_id, &job.bucket, &key), None);
                self.call(Step::Metadata(head, current), read)
            }
            Step::Metadata(head, current) => {
                let read = result.child::<GetObjectResult, GetObjectError>()?;
                let read =
                    read.map_err(|error| read_failure(error, (&job.bucket, "the metadata")))?;
                self.call(Step::MetadataBytes(head, current), collect(read))
            }
            Step::MetadataBytes(head, current) => {
                let before = String::from_utf8(collected(result)?).map_err(retry)?;
                self.build(head, current, before)
            }
            Step::Query => match result.event()? {
                Event::Query(answer) => self.built(*answer),
                _ => Err(retry("the worker sent another event")),
            },
            Step::Stored => {
                result.child::<PutObjectResult, FinishError>()??;
                self.store_next()
            }
            Step::Guard => {
                let rows = result.child::<ReceiptRows, FinishError>()??;
                if rows.receipt.is_some() {
                    return Ok(Next::Done(()));
                }
                let job_row = rows.fenced(self.finish.token)?;
                self.commit(job_row)
            }
            Step::Commit => match result.child::<PutObjectResult, CommitTableError>()? {
                Ok(stored) => {
                    let job = &self.finish.job;
                    let pointer = pointer_key(&job.namespace, &job.table);
                    let complete = complete_call(self.scope()?, &pointer, &stored);
                    self.call(Step::Recorded, complete)
                }
                // A heartbeat or another writer came first: the receipt or a fresh build decides.
                Err(CommitTableError::Conflict) if self.tries + 1 < COMMIT_TRIES => {
                    self.tries += 1;
                    self.read_pointer()
                }
                Err(CommitTableError::Conflict) => Err(retry("the table kept changing")),
                Err(CommitTableError::Invalid(reason)) => Err(refused(reason)),
                Err(CommitTableError::Retry(reason)) => Err(retry(reason)),
                Err(CommitTableError::Put(error)) => Err(retry(error)),
            },
            // The pointer moved with the receipt; an unrecorded write only delays its events.
            Step::Recorded => {
                if let Err(error) = result.child::<(), aruna_core::calls::IoError>()? {
                    tracing::warn!(job_id = %self.finish.job_id, %error, "A moved table pointer was not recorded");
                }
                Ok(Next::Done(()))
            }
        }
    }
}

#[cfg(test)]
#[path = "finish_tests.rs"]
mod tests;
