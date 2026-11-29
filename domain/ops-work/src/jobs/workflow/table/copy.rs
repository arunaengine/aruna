//! Copies the files a table job wrote from its workspace into its table, each read as the exact
//! version the attempt stored and authorized for the job's caller.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::query::CommitFile;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::structs::storage::table_bucket::table_root;
use aruna_core::structs::storage::table_job::{FinishError, TableFinish, TableJob};
use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};
use aruna_ops_data::s3::object::put::PutObjectResult;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::groups::routing::{BucketRules, RoutingInputsError, SnapshotOperation};
use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError, GateOperation};
use serde::Deserialize;
use ulid::Ulid;

use super::store::{
    FinishScope, PutPlan, StoreObjectOperation, authorize_error, collect, collected, read_failure,
    refused, retry,
};

/// The file a job leaves beside its Parquet files; only the paths and sizes are read here.
pub const COMMIT_SPEC: &str = "commit-spec.json";

#[derive(Deserialize)]
struct CommitSpec {
    files: Vec<WrittenFile>,
}

#[derive(Debug, PartialEq, Deserialize)]
struct WrittenFile {
    path: String,
    bytes: u64,
}

#[derive(Debug, PartialEq)]
enum CopyStep {
    Workspace,
    AllowSpec,
    ReadSpec,
    Spec,
    Config,
    Routing(Option<u64>),
    Gate(Option<u64>, Box<RoutingSnapshot>),
    Allow,
    Read,
    Store,
}

/// The file in flight: its workspace key, its key in the table and its size.
#[derive(Clone, Debug, PartialEq)]
struct Copying {
    source: String,
    target: String,
    bytes: u64,
}

/// What a copy hands the commit: the stored data files and the plan its catalog writes share.
#[derive(Debug, PartialEq)]
pub struct CopiedFiles {
    pub files: Vec<CommitFile>,
    pub plan: PutPlan,
}

/// Copies every file the job's commit spec names into the table's data folder under names of
/// this attempt, each source authorized and read at the version the attempt stored.
#[derive(Debug, PartialEq)]
pub struct CopyFilesOperation {
    scope: FinishScope,
    job: TableJob,
    stem: String,
    outputs: BTreeMap<String, Ulid>,
    routing: NodeRouting,
    now_ms: u64,
    step: CopyStep,
    workspace: Option<BucketInfo>,
    pending: VecDeque<WrittenFile>,
    current: Option<Copying>,
    plan: Option<PutPlan>,
    files: Vec<CommitFile>,
}

type CopyNext = Result<Next<CopiedFiles>, FinishError>;

impl CopyFilesOperation {
    pub fn new(scope: FinishScope, finish: &TableFinish, routing: NodeRouting) -> Self {
        let job_id = finish.job_id.to_string().to_lowercase();
        Self {
            scope,
            job: finish.job.clone(),
            stem: format!("{job_id}-{}", finish.attempt),
            outputs: finish.outputs.clone(),
            routing,
            now_ms: 0,
            step: CopyStep::Workspace,
            workspace: None,
            pending: VecDeque::new(),
            current: None,
            plan: None,
            files: Vec::new(),
        }
    }

    fn call(&mut self, step: CopyStep, call: IoCall) -> CopyNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// The version of `key` the attempt stored; a file it did not store refuses the commit.
    fn version(&self, key: &str) -> Result<Ulid, FinishError> {
        let stored = self.outputs.get(key).copied();
        stored.ok_or_else(|| refused(format!("{key} is no output of this run")))
    }

    fn source(&self, key: &str) -> Result<(Ulid, String), FinishError> {
        let info = self
            .workspace
            .as_ref()
            .ok_or_else(|| retry("no workspace was read"))?;
        Ok((info.group_id, key.to_string()))
    }

    fn spec_key(&self) -> String {
        format!("{}{COMMIT_SPEC}", self.job.prefix)
    }

    fn next_file(&mut self) -> CopyNext {
        let Some(file) = self.pending.pop_front() else {
            let plan = self.plan.take().ok_or_else(|| retry("no write plan"))?;
            let files = std::mem::take(&mut self.files);
            return Ok(Next::Done(CopiedFiles { files, plan }));
        };
        let name = file.path.rsplit('/').next().unwrap_or_default();
        if name.is_empty() || !name.ends_with(".parquet") {
            return Err(refused(format!(
                "the job wrote an unexpected file {}",
                file.path
            )));
        }
        let root = table_root(&self.job.namespace, &self.job.table, &self.job.table_uuid);
        let target = format!("{root}data/{}-{name}", self.stem);
        let source = format!("{}{}", self.job.prefix, file.path);
        let (group, key) = self.source(&source)?;
        self.current = Some(Copying {
            source,
            target,
            bytes: file.bytes,
        });
        let call = self
            .scope
            .authorize((group, &self.job.workspace, &key), false);
        self.call(CopyStep::Allow, call)
    }
}

impl Operation for CopyFilesOperation {
    type Output = CopiedFiles;
    type Error = FinishError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CopyNext {
        let read = GetBucketOperation::new(self.job.workspace.clone());
        self.call(CopyStep::Workspace, IoCall::child(read))
    }

    fn next(&mut self, result: IoResult) -> CopyNext {
        let workspace = self.job.workspace.clone();
        match std::mem::replace(&mut self.step, CopyStep::Store) {
            CopyStep::Workspace => {
                let info = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => info,
                    Err(GetBucketError::NotFound) => return Err(refused("the workspace is gone")),
                    Err(error) => return Err(retry(error)),
                };
                self.workspace = Some(info.clone());
                let key = self.spec_key();
                let call = self
                    .scope
                    .authorize((info.group_id, &workspace, &key), false);
                self.call(CopyStep::AllowSpec, call)
            }
            CopyStep::AllowSpec => {
                result
                    .child::<(), AuthorizeError>()?
                    .map_err(authorize_error)?;
                let key = self.spec_key();
                let (group, _) = self.source(&key)?;
                let read = self
                    .scope
                    .read((group, &workspace, &key), Some(self.version(&key)?));
                self.call(CopyStep::ReadSpec, read)
            }
            CopyStep::ReadSpec => {
                let key = self.spec_key();
                let read = result.child::<GetObjectResult, GetObjectError>()?;
                let read = read.map_err(|error| read_failure(error, (&workspace, &key)))?;
                self.call(CopyStep::Spec, collect(read))
            }
            CopyStep::Spec => {
                let spec: CommitSpec = serde_json::from_slice(&collected(result)?)
                    .map_err(|error| refused(format!("the commit spec does not parse: {error}")))?;
                self.pending = spec.files.into();
                let read = GetConfigOperation::new(self.scope.ids.0);
                self.call(CopyStep::Config, IoCall::child(read))
            }
            CopyStep::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(retry)?;
                let quota = config
                    .quota
                    .effective_group_ceiling(&self.scope.table.group_id);
                let rules = BucketRules::of(&self.scope.table);
                let routing =
                    SnapshotOperation::new(&self.routing, self.scope.table.group_id, rules);
                self.call(CopyStep::Routing(quota), IoCall::child(routing))
            }
            CopyStep::Routing(quota) => {
                let routing = result.child::<RoutingSnapshot, RoutingInputsError>()?;
                let gate = GateOperation::new(self.scope.ids.0, self.now_ms);
                let step = CopyStep::Gate(quota, Box::new(routing.map_err(retry)?));
                self.call(step, IoCall::child(gate))
            }
            CopyStep::Gate(quota, routing) => {
                let gate = result.child::<Option<GateContext>, GateContextError>()?;
                let gate = gate.map_err(retry)?;
                if gate.as_ref().is_some_and(|gate| !gate.admitting) {
                    return Err(retry("placement admits no writes now"));
                }
                self.plan = Some(PutPlan {
                    quota,
                    routing: *routing,
                    gate,
                });
                self.next_file()
            }
            CopyStep::Allow => {
                result
                    .child::<(), AuthorizeError>()?
                    .map_err(authorize_error)?;
                let Copying { source, .. } =
                    self.current.clone().ok_or_else(|| retry("no file"))?;
                let (group, key) = self.source(&source)?;
                let read = self
                    .scope
                    .read((group, &workspace, &key), Some(self.version(&key)?));
                self.call(CopyStep::Read, read)
            }
            CopyStep::Read => {
                let Copying {
                    source,
                    target,
                    bytes,
                } = self.current.clone().ok_or_else(|| retry("no file"))?;
                let read = result.child::<GetObjectResult, GetObjectError>()?;
                let read = read.map_err(|error| read_failure(error, (&workspace, &source)))?;
                let plan = self.plan.as_ref().ok_or_else(|| retry("no write plan"))?;
                let store =
                    StoreObjectOperation::new(&self.scope, plan, &target, (read.blob, bytes));
                self.call(CopyStep::Store, IoCall::child(store))
            }
            CopyStep::Store => {
                result.child::<PutObjectResult, FinishError>()??;
                let Copying { target, bytes, .. } =
                    self.current.take().ok_or_else(|| retry("no file"))?;
                let location = format!("s3://{}/{target}", self.scope.bucket);
                self.files.push(CommitFile { location, bytes });
                self.next_file()
            }
        }
    }
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
