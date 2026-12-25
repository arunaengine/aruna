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
use aruna_ops_data::s3::bucket::commit::{
    ClaimFence, CommitTable, CommitTableError, CommitTableOperation,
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
        match std::mem::replace(&mut self.step, Step::Commit) {
            Step::Rows => self.receipt_rows_read(result),
            Step::Account => self.account_checked(result),
            Step::Cutoff => self.cutoff_checked(result),
            Step::Registration => self.registration_read(result),
            Step::Mode => self.mode_read(result),
            Step::Bucket => self.bucket_read(result),
            Step::AllowTable => self.table_allowed(result),
            Step::Copy => self.files_copied(result),
            Step::Pointer => self.pointer_read(result),
            Step::PointerBytes(head) => self.pointer_collected(result, head),
            Step::Metadata(pointer) => self.metadata_read(result, pointer),
            Step::MetadataBytes(pointer) => self.metadata_collected(result, pointer),
            Step::Query => self.query_answered(result),
            Step::Stored => self.file_stored(result),
            Step::Commit => self.commit_answered(result),
            Step::Recorded => self.pointer_recorded(result),
        }
    }
}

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

    /// Whom the worker reads act for: the job's caller, rechecked on every request.
    fn owner(&self) -> GrantOwner {
        GrantOwner::Job(self.finish.job.grant.clone())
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
        let grant = table_read(scope, &self.root(), self.owner(), self.now_ms);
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
            QueryError::Refused(_)
            | QueryError::Failed(_)
            | QueryError::Taken(_)
            | QueryError::InlineTooLarge { .. } => refused(error.to_string()),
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
            return self.commit();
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

    /// Moves the pointer with the receipt, fenced on the job row the commit reads last.
    fn commit(&mut self) -> FinishNext {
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
            guards: Vec::new(),
            claim: Some(ClaimFence {
                key: key.clone(),
                token: finish.token,
            }),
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
        let table = scope.table_scope(self.owner());
        let operation = CommitTableOperation::new((table, self.root()), commit, put);
        self.call(Step::Commit, IoCall::child(operation))
    }

    fn copied_count(&self) -> usize {
        self.copied.as_ref().map_or(0, |copied| copied.files.len())
    }

    fn receipt_rows_read(&mut self, result: IoResult) -> FinishNext {
        let rows = result.child::<ReceiptRows, FinishError>()??;
        if rows.committed()? {
            return Ok(Next::Done(()));
        }
        rows.fenced(self.finish.token)?;
        // The finish acts as the caller was admitted: its restrictions and session hold.
        let (job, (realm_id, _)) = (&self.finish.job, self.ids);
        if job.auth.user_id != self.finish.created_by || job.auth.realm_id != realm_id {
            return Err(refused("the job's admitted caller is not its creator"));
        }
        let check = AccountDeactivatedOperation::new(&job.auth.user_id);
        self.call(Step::Account, IoCall::child(check))
    }

    fn account_checked(&mut self, result: IoResult) -> FinishNext {
        match result.child::<bool, ArunaBearerError>()? {
            Ok(false) => {
                let (realm_id, _) = self.ids;
                let cutoff = UserCutoffOperation::new(realm_id, &self.finish.job.auth.user_id);
                self.call(Step::Cutoff, IoCall::child(cutoff))
            }
            Ok(true) => Err(refused("the job's owner is deactivated")),
            Err(error) => Err(retry(error)),
        }
    }

    /// An end of all access after the admitting token revokes the job; its lifetime and other
    /// sign-outs do not.
    fn cutoff_checked(&mut self, result: IoResult) -> FinishNext {
        let job = &self.finish.job;
        match result.child::<Option<u64>, ArunaBearerError>()? {
            Ok(Some(cutoff)) if job.grant.issued_at_secs < cutoff => {
                Err(refused("the token that admitted the job was revoked"))
            }
            Ok(_) => {
                let read = ReadTableOperation::new(job.bucket.clone());
                self.call(Step::Registration, IoCall::child(read))
            }
            Err(error) => Err(retry(error)),
        }
    }

    fn registration_read(&mut self, result: IoResult) -> FinishNext {
        let row = result.child::<Option<TableBucket>, ReadTableError>()?;
        let job = &self.finish.job;
        match row.map_err(retry)? {
            Some(row) if row.incarnation == job.incarnation => {
                let read = ReadModeOperation::new(&job.bucket);
                self.call(Step::Mode, IoCall::child(read))
            }
            Some(_) => Err(refused("the table bucket was recreated after admission")),
            None => Err(refused("the bucket is no table bucket")),
        }
    }

    fn mode_read(&mut self, result: IoResult) -> FinishNext {
        match result.child::<EncryptionMode, ModeReadError>()? {
            Ok(EncryptionMode::VaultLocked) => Err(refused("the table bucket is vault locked")),
            Ok(_) => {
                let read = GetBucketOperation::new(self.finish.job.bucket.clone());
                self.call(Step::Bucket, IoCall::child(read))
            }
            Err(error) => Err(retry(error)),
        }
    }

    fn bucket_read(&mut self, result: IoResult) -> FinishNext {
        let table = match result.child::<BucketInfo, GetBucketError>()? {
            Ok(info) => info,
            Err(GetBucketError::NotFound) => return Err(refused("the bucket is gone")),
            Err(error) => return Err(retry(error)),
        };
        let job = &self.finish.job;
        let scope = FinishScope {
            ids: self.ids,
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

    fn table_allowed(&mut self, result: IoResult) -> FinishNext {
        result
            .child::<(), AuthorizeError>()?
            .map_err(authorize_error)?;
        let copy =
            CopyFilesOperation::new(self.scope()?.clone(), &self.finish, self.routing.clone());
        self.call(Step::Copy, IoCall::child(copy))
    }

    fn files_copied(&mut self, result: IoResult) -> FinishNext {
        self.copied = Some(result.child::<CopiedFiles, FinishError>()??);
        self.read_pointer()
    }

    fn pointer_read(&mut self, result: IoResult) -> FinishNext {
        match result.child::<GetObjectResult, GetObjectError>()? {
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
            Err(error) => Err(read_failure(
                error,
                (&self.finish.job.bucket, "the pointer"),
            )),
        }
    }

    fn pointer_collected(&mut self, result: IoResult, head: Ulid) -> FinishNext {
        let current = TablePointer::from_json(&collected(result)?).map_err(retry)?;
        let job = &self.finish.job;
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
        self.call(Step::Metadata(PointerHead { head, current }), read)
    }

    fn metadata_read(&mut self, result: IoResult, pointer: PointerHead) -> FinishNext {
        let read = result.child::<GetObjectResult, GetObjectError>()?;
        let bucket = &self.finish.job.bucket;
        let read = read.map_err(|error| read_failure(error, (bucket, "the metadata")))?;
        self.call(Step::MetadataBytes(pointer), collect(read))
    }

    fn metadata_collected(&mut self, result: IoResult, pointer: PointerHead) -> FinishNext {
        let before = String::from_utf8(collected(result)?).map_err(retry)?;
        self.build(pointer.head, pointer.current, before)
    }

    fn query_answered(&mut self, result: IoResult) -> FinishNext {
        match result.event()? {
            Event::Query(answer) => self.built(*answer),
            _ => Err(retry("the worker sent another event")),
        }
    }

    fn file_stored(&mut self, result: IoResult) -> FinishNext {
        result.child::<PutObjectResult, FinishError>()??;
        self.store_next()
    }

    fn commit_answered(&mut self, result: IoResult) -> FinishNext {
        match result.child::<PutObjectResult, CommitTableError>()? {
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
            Err(CommitTableError::Released(error)) => Err(error),
        }
    }

    /// The pointer moved with the receipt; an unrecorded write only delays its events.
    fn pointer_recorded(&mut self, result: IoResult) -> FinishNext {
        if let Err(error) = result.child::<(), aruna_core::calls::IoError>()? {
            tracing::warn!(job_id = %self.finish.job_id, %error, "A moved table pointer was not recorded");
        }
        Ok(Next::Done(()))
    }
}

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
    Metadata(PointerHead),
    MetadataBytes(PointerHead),
    Query,
    Stored,
    Commit,
    Recorded,
}

/// The pointer a commit is built on: its version and the pointer it names.
#[derive(Debug, PartialEq)]
struct PointerHead {
    head: Ulid,
    current: TablePointer,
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

#[cfg(test)]
#[path = "finish_tests.rs"]
mod tests;
