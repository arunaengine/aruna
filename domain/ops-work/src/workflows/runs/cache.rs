//! The task cache of workflow runs: the scope a task may use, the lookup that checks the caller's
//! READ and every cached output, and the store of a result, shared once the workflow accepted it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::{RUN_LOG_KEYSPACE, WORKFLOW_CACHE_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, RunFile, WorkflowCacheRecord, WorkflowRunRecord, cache_row, run_key, waiting_key,
};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_workflow_contract::host::StartTask;
use byteview::ByteView;
use tracing::warn;
use ulid::Ulid;

use super::creator_auth;
use super::data::{ObjectAccessOperation, STAGING_SCHEME, Target};
use super::remote;
use crate::workflows::CatalogError;

/// Whether a task's result depends only on what its key names: no network, no secrets, an image
/// pinned to a digest and every direct input by content digest and exact version.
pub fn deterministic(request: &StartTask) -> bool {
    let pinned_image = (request.image.as_deref()).is_some_and(|image| image.contains("@sha256:"));
    let pinned_inputs = request.direct_inputs.iter().all(|input| {
        !input.digest.trim().is_empty()
            && (input.address.starts_with(STAGING_SCHEME) || input.address.contains("?version="))
    });
    !request.network_allowed
        && request.secret_placeholders.is_empty()
        && pinned_image
        && pinned_inputs
}

/// The scope a task uses: the run's own, narrowed to the run when non-deterministic or restricted.
pub fn task_scope(run: &WorkflowRunRecord, request: &StartTask) -> CacheScope {
    result_scope(run, deterministic(request))
}

fn result_scope(run: &WorkflowRunRecord, deterministic: bool) -> CacheScope {
    match deterministic && run.path_restrictions.is_none() {
        true => run.cache_scope,
        false => CacheScope::Run,
    }
}

/// The namespaces a scope reads in order and writes to; the group comes before the realm, so a
/// hit of the own group is preferred.
pub fn namespaces(run: &WorkflowRunRecord, scope: CacheScope) -> Vec<String> {
    let group = format!("group:{}", run.group_id);
    match scope {
        CacheScope::Run => vec![format!("run:{}", run.run_id)],
        CacheScope::Group => vec![group],
        CacheScope::Realm => vec![group, "realm".to_owned()],
    }
}

/// The places of a scope in the cache. The ones shared with other runs also name the storage rules
/// their results were written with, so no result brings a rule into a run or loses one.
fn shelves(
    run: &WorkflowRunRecord,
    scope: CacheScope,
    rules: &[PlacementPolicyRef],
) -> Vec<String> {
    let mut shelves = namespaces(run, scope);
    if scope != CacheScope::Run && !rules.is_empty() {
        let mut hasher = blake3::Hasher::new();
        for rule in rules {
            hasher.update(&rule.policy_id.to_bytes());
            hasher.update(&rule.digest);
        }
        let mark = format!("+rules:{}", hasher.finalize().to_hex());
        shelves.iter_mut().for_each(|shelf| shelf.push_str(&mark));
    }
    shelves
}

/// A cached result the caller may reuse. `foreign` marks a result of another group, whose
/// outputs must be copied so that nothing of the producer shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheHit {
    pub record: WorkflowCacheRecord,
    pub foreign: bool,
}

#[derive(Debug, PartialEq)]
enum LookupStep {
    Row,
    Access(RunFile),
    Head(RunFile),
    Remote,
}

/// Finds a reusable result of a task. Every output of a candidate must still exist in its stored
/// version and be readable by the run's creator; otherwise the candidate is a miss.
#[derive(Debug, PartialEq)]
pub struct LookupCacheOperation {
    run: WorkflowRunRecord,
    task_key: String,
    /// The rows to ask, the last one first.
    pending: Vec<(KeySpace, Key)>,
    candidate: Option<WorkflowCacheRecord>,
    checks: Vec<RunFile>,
    /// Results on other nodes count as not found, since one of these did not answer before.
    pub nearby: bool,
    step: LookupStep,
}

type LookupNext = Result<Next<Option<CacheHit>>, CatalogError>;

impl LookupCacheOperation {
    pub fn new(run: &WorkflowRunRecord, scope: CacheScope, task_key: &str) -> Self {
        let rows = shelves(run, scope, &run.storage_rules).into_iter().rev();
        Self {
            run: run.clone(),
            task_key: task_key.to_owned(),
            pending: rows
                .map(|name| (WORKFLOW_CACHE_KEYSPACE, cache_row(&name, task_key)))
                .collect(),
            candidate: None,
            checks: Vec::new(),
            nearby: false,
            step: LookupStep::Row,
        }
    }

    /// Asks first for the result of an earlier attempt that still waits for its verdict at `row`.
    pub fn waiting(mut self, row: Key) -> Self {
        self.pending.push((RUN_LOG_KEYSPACE, row));
        self
    }

    fn next_namespace(&mut self) -> LookupNext {
        self.candidate = None;
        let Some(row) = self.pending.pop() else {
            return Ok(Next::Done(None));
        };
        self.step = LookupStep::Row;
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    fn next_check(&mut self) -> LookupNext {
        let Some(file) = self.checks.pop() else {
            let Some(record) = self.candidate.take() else {
                return self.next_namespace();
            };
            let foreign = record.producer_group_id != self.run.group_id;
            return Ok(Next::Done(Some(CacheHit { record, foreign })));
        };
        let (Some(bucket), Some(key)) = (file.bucket.clone(), file.key.clone()) else {
            return self.next_namespace();
        };
        if let Some(holder) = file.node_id.filter(|node| *node != self.run.node_id) {
            if self.nearby {
                return self.next_namespace();
            }
            let version = file.version_id.as_deref().and_then(|v| v.parse().ok());
            let target = Target {
                bucket,
                key,
                version,
                owned: false,
                node: Some(holder),
            };
            let Some(read) = remote::read_call(&self.run, &target, holder, (true, None)) else {
                return self.next_namespace();
            };
            self.step = LookupStep::Remote;
            return Ok(Next::Call(read));
        }
        let access = ObjectAccessOperation::new(
            &creator_auth(&self.run),
            self.run.node_id,
            (&bucket, &key),
            Permission::READ,
        );
        self.step = LookupStep::Access(file);
        Ok(Next::Call(IoCall::child(access)))
    }
}

impl Operation for LookupCacheOperation {
    type Output = Option<CacheHit>;
    type Error = CatalogError;

    fn first(&mut self) -> LookupNext {
        self.next_namespace()
    }

    fn next(&mut self, result: IoResult) -> LookupNext {
        match std::mem::replace(&mut self.step, LookupStep::Row) {
            LookupStep::Row => {
                let Some(value) = result.value()? else {
                    return self.next_namespace();
                };
                let record = match WorkflowCacheRecord::from_bytes(&value) {
                    Ok(record) => record,
                    Err(error) => {
                        warn!(%error, run = %self.run.run_id, "an unreadable cache row is skipped");
                        return self.next_namespace();
                    }
                };
                // A result that waits for its verdict names no place, and is one of this run too.
                let place = &record.scope_namespace;
                let shared = !place.is_empty() && !place.starts_with("run:");
                if record.exit_code != 0
                    || record.task_key != self.task_key
                    || (shared && (record.has_secrets || !record.deterministic))
                {
                    return self.next_namespace();
                }
                self.checks = record.outputs.iter().rev().cloned().collect();
                self.candidate = Some(record);
                self.next_check()
            }
            // A refused or failed check is a miss: the task then runs as if nothing was cached.
            LookupStep::Access(file) => match result.child::<BucketInfo, CatalogError>()? {
                Ok(_) => {
                    let version = (file.version_id.as_deref()).and_then(|v| v.parse().ok());
                    let head = HeadObjectOperation::new(HeadObjectInput {
                        bucket: file.bucket.clone().unwrap_or_default(),
                        key: file.key.clone().unwrap_or_default(),
                        version_id: version,
                    });
                    self.step = LookupStep::Head(file);
                    Ok(Next::Call(IoCall::child(head)))
                }
                Err(_) => self.next_namespace(),
            },
            LookupStep::Head(file) => match result.child::<HeadObjectResult, HeadObjectError>()? {
                Ok(head) if same_version(&file, &head) => self.next_check(),
                _ => self.next_namespace(),
            },
            LookupStep::Remote => match result.child::<BaoReadOutput, BaoReadError>()? {
                Ok(BaoReadOutput::Metadata { .. }) => self.next_check(),
                // The node did not answer, which the caller has to know for its next lookups.
                Err(error @ (BaoReadError::Blob(_) | BaoReadError::NotFinished))
                    if self.pending.is_empty() =>
                {
                    Err(CatalogError::Storage(error.to_string()))
                }
                _ => self.next_namespace(),
            },
        }
    }
}

/// Whether a head names the version a cached output records.
fn same_version(file: &RunFile, head: &HeadObjectResult) -> bool {
    let found = head.resolved_version_id.or(head.version_id);
    match (file.version_id.as_deref(), found) {
        (Some(recorded), Some(found)) => recorded == found.to_string(),
        _ => false,
    }
}

#[derive(Debug, PartialEq)]
enum StoreStep {
    Head(RunFile),
    Write,
}

/// Pins the outputs of a task that ended with exit code 0 to their written versions, and lets the
/// result wait for its verdict once every output is a pinned file. Answers the pinned files.
#[derive(Debug, PartialEq)]
pub struct StoreCacheOperation {
    /// Where the result waits; `None` when it is not saved.
    row: Option<Key>,
    record: WorkflowCacheRecord,
    pending: Vec<RunFile>,
    pinned: Vec<RunFile>,
    complete: bool,
    step: StoreStep,
}

/// The facts of a successful attempt that a cache row keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEntry {
    pub task_key: String,
    pub outputs: Vec<RunFile>,
    pub stdout_tail: Vec<u8>,
    pub stderr_tail: Vec<u8>,
    pub deterministic: bool,
    pub has_secrets: bool,
    pub storage_rules: Vec<PlacementPolicyRef>,
}

impl StoreCacheOperation {
    /// Keeps the result of the attempt `(task number, attempt)` of the current start.
    pub fn new(run: &WorkflowRunRecord, attempt: (u64, u32), entry: CacheEntry) -> Self {
        let (stdout_tail, stderr_tail) = match entry.has_secrets {
            true => (Vec::new(), Vec::new()),
            false => (entry.stdout_tail, entry.stderr_tail),
        };
        let record = WorkflowCacheRecord {
            task_key: entry.task_key,
            scope_namespace: String::new(),
            exit_code: 0,
            outputs: Vec::new(),
            stdout_tail,
            stderr_tail,
            created_at_ms: 0,
            producer_group_id: run.group_id,
            producer_run_id: run.run_id,
            deterministic: entry.deterministic,
            has_secrets: entry.has_secrets,
            storage_rules: entry.storage_rules,
        };
        Self {
            row: Some(waiting_key(run.run_id, run.attempts, attempt.0, attempt.1)),
            record,
            pending: entry.outputs.into_iter().rev().collect(),
            pinned: Vec::new(),
            complete: true,
            step: StoreStep::Write,
        }
    }

    /// Pins the outputs and saves no result.
    pub fn unsaved(mut self) -> Self {
        self.row = None;
        self
    }

    fn next_head(&mut self) -> Result<Next<Vec<RunFile>>, CatalogError> {
        let Some(file) = self.pending.pop() else {
            return self.write();
        };
        // An output the child's records name by its exact version, possibly on another node.
        if file.version_id.is_some() {
            self.pinned.push(file);
            return self.next_head();
        }
        let (Some(bucket), Some(key)) = (file.bucket.clone(), file.key.clone()) else {
            self.complete = false;
            self.pinned.push(file);
            return self.next_head();
        };
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket,
            key,
            version_id: None,
        });
        self.step = StoreStep::Head(file);
        Ok(Next::Call(IoCall::child(head)))
    }

    fn write(&mut self) -> Result<Next<Vec<RunFile>>, CatalogError> {
        let Some(row) = self.row.take().filter(|_| self.complete) else {
            return Ok(Next::Done(std::mem::take(&mut self.pinned)));
        };
        self.record.outputs = self.pinned.clone();
        let value = ByteView::from(self.record.to_bytes()?);
        self.step = StoreStep::Write;
        Ok(Next::Call(IoCall::Write(vec![(
            RUN_LOG_KEYSPACE,
            row,
            value,
        )])))
    }
}

impl Operation for StoreCacheOperation {
    type Output = Vec<RunFile>;
    type Error = CatalogError;

    /// The row belongs to one attempt, and only that attempt writes it.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<Vec<RunFile>>, CatalogError> {
        self.next_head()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<RunFile>>, CatalogError> {
        match std::mem::replace(&mut self.step, StoreStep::Write) {
            StoreStep::Head(mut file) => {
                match result.child::<HeadObjectResult, HeadObjectError>()? {
                    Ok(head) => {
                        let version: Option<Ulid> = head.resolved_version_id.or(head.version_id);
                        file.version_id = version.map(|version| version.to_string());
                        if let Some(location) = &head.location {
                            file.size = Some(location.blob_size);
                            file.digest = location.get_blake3().map(hex::encode);
                        }
                        self.complete &= file.version_id.is_some();
                    }
                    // A folder or a missing file has no single version, so the result is not kept.
                    Err(_) => self.complete = false,
                }
                self.pinned.push(file);
                self.next_head()
            }
            StoreStep::Write => {
                result.done()?;
                Ok(Next::Done(std::mem::take(&mut self.pinned)))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum VerdictStep {
    Waiting,
    /// The saved result that answered the refused attempt, as it was read then.
    Shared(Key, Value),
    Write,
    Delete,
}

/// Ends the wait of the result of one attempt. An accepted new result is saved for its scope, and
/// a refused one that was saved before is removed, unless another run replaced it meanwhile.
#[derive(Clone, Debug, PartialEq)]
pub struct VerdictOperation {
    run: WorkflowRunRecord,
    row: Key,
    accepted: bool,
    now_ms: u64,
    step: VerdictStep,
}

type VerdictNext = Result<Next<()>, CatalogError>;

impl Operation for VerdictOperation {
    type Output = ();
    type Error = CatalogError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> VerdictNext {
        let run = (WORKFLOW_RUN_KEYSPACE, run_key(self.run.run_id));
        let row = (RUN_LOG_KEYSPACE, self.row.clone());
        Ok(Next::Call(IoCall::Read(vec![row, run])))
    }

    fn next(&mut self, result: IoResult) -> VerdictNext {
        match std::mem::replace(&mut self.step, VerdictStep::Delete) {
            VerdictStep::Waiting => {
                let mut rows = result.values()?.into_iter();
                let Some(value) = rows.next().flatten() else {
                    return Ok(Next::Done(()));
                };
                if let Some(run) = rows.next().flatten() {
                    self.run.storage_rules = WorkflowRunRecord::from_bytes(&run)?.storage_rules;
                }
                self.judge(value)
            }
            VerdictStep::Shared(key, read) => {
                let same = result.value()?.is_some_and(|value| value == read);
                self.delete(same.then_some((WORKFLOW_CACHE_KEYSPACE, key)))
            }
            VerdictStep::Write => {
                result.done()?;
                self.delete(None)
            }
            VerdictStep::Delete => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl VerdictOperation {
    pub fn new(run: &WorkflowRunRecord, (task, attempt): (u64, u32), accepted: bool) -> Self {
        Self {
            run: run.clone(),
            row: waiting_key(run.run_id, run.attempts, task, attempt),
            accepted,
            now_ms: 0,
            step: VerdictStep::Waiting,
        }
    }

    fn judge(&mut self, value: Value) -> VerdictNext {
        let record = WorkflowCacheRecord::from_bytes(&value)?;
        // Only a result that was saved before names where.
        match (record.scope_namespace.is_empty(), self.accepted) {
            (true, true) => self.share(record),
            (false, false) => {
                let key = cache_row(&record.scope_namespace, &record.task_key);
                let row = (WORKFLOW_CACHE_KEYSPACE, key.clone());
                self.step = VerdictStep::Shared(key, value);
                Ok(Next::Call(IoCall::Read(vec![row])))
            }
            _ => self.delete(None),
        }
    }

    fn share(&mut self, mut record: WorkflowCacheRecord) -> VerdictNext {
        // A run that got another rule meanwhile keeps the result to itself.
        let same = record.storage_rules == self.run.storage_rules;
        let sound = record.deterministic && !record.has_secrets && same;
        let scope = result_scope(&self.run, sound);
        record.created_at_ms = self.now_ms;
        let mut writes = Vec::new();
        for namespace in shelves(&self.run, scope, &record.storage_rules) {
            let key = cache_row(&namespace, &record.task_key);
            record.scope_namespace = namespace;
            let value = ByteView::from(record.to_bytes()?);
            writes.push((WORKFLOW_CACHE_KEYSPACE, key, value));
        }
        self.step = VerdictStep::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Deletes the waiting row, and the saved result beside it.
    fn delete(&mut self, saved: Option<(KeySpace, Key)>) -> VerdictNext {
        let waiting = (RUN_LOG_KEYSPACE, self.row.clone());
        self.step = VerdictStep::Delete;
        Ok(Next::Call(IoCall::Delete(
            saved.into_iter().chain([waiting]).collect(),
        )))
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;
