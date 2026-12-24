//! Reads the wrapper's control files of one task attempt back from the run's area.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::jobs::workflow::outputs::CONTROL_LIMIT;
use crate::workflows::CatalogError;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEffect, JobEvent};
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::workflow_run::WorkflowRunRecord;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_ops_data::s3::object::get::{
    GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult,
};
use std::collections::BTreeMap;
use tracing::warn;
use ulid::Ulid;

/// Bytes of each output stream a finished task keeps.
pub const TAIL_BYTES: u64 = 64 * 1024;

/// The control files the uwe wrapper writes, read back after an attempt.
const CONTROL_FILES: [&str; 6] = ["exit", "start", "end", "manifest", "stdout", "stderr"];

/// Stands beside the control files read when the list of results is longer than [`CONTROL_LIMIT`].
pub(super) const LONG_LIST: &str = "long list";

#[derive(Debug, PartialEq)]
enum ControlStep {
    Bucket,
    Get(&'static str),
    Collect(&'static str, Box<GetObjectResult>),
}

/// Reads the wrapper's control files of one attempt from the run's area; a missing file is left
/// out, and the two output streams keep only their tails. An unread exit code or list is an error.
#[derive(Debug, PartialEq)]
pub struct ControlFilesOperation {
    run_id: Ulid,
    created_by: aruna_core::user::id::UserId,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    node_id: NodeId,
    bucket: String,
    folder: String,
    pending: Vec<&'static str>,
    group: Option<BucketInfo>,
    files: BTreeMap<String, Vec<u8>>,
    step: ControlStep,
}

impl ControlFilesOperation {
    pub fn new(run: &WorkflowRunRecord, bucket: String, folder: String) -> Self {
        Self {
            run_id: run.run_id,
            created_by: run.created_by,
            realm_id: run.realm_id,
            node_id: run.node_id,
            bucket,
            folder,
            pending: CONTROL_FILES.iter().rev().copied().collect(),
            group: None,
            files: BTreeMap::new(),
            step: ControlStep::Bucket,
        }
    }

    fn get_next(&mut self) -> Result<Next<BTreeMap<String, Vec<u8>>>, CatalogError> {
        let Some(name) = self.pending.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.files)));
        };
        let group = self.group.as_ref().ok_or(IoError::Unfinished)?.group_id;
        let range = matches!(name, "stdout" | "stderr")
            .then_some(ObjectRangeRequest::Suffix { length: TAIL_BYTES });
        let get = GetObjectOperation::new(GetObjectInput {
            bucket: self.bucket.clone(),
            key: format!("{}{name}", self.folder),
            version_id: None,
            range,
            group_id: group,
            user_identity: self.created_by,
            realm_id: self.realm_id,
            node_id: self.node_id,
        });
        self.step = ControlStep::Get(name);
        Ok(Next::Call(IoCall::child(get)))
    }
}

impl Operation for ControlFilesOperation {
    type Output = BTreeMap<String, Vec<u8>>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        Ok(Next::Call(IoCall::child(GetBucketOperation::new(
            self.bucket.clone(),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        match std::mem::replace(&mut self.step, ControlStep::Bucket) {
            ControlStep::Bucket => {
                let info = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => info,
                    Err(GetBucketError::NotFound) => return Ok(Next::Done(BTreeMap::new())),
                    Err(error) => return Err(CatalogError::Storage(error.to_string())),
                };
                self.group = Some(info);
                self.get_next()
            }
            ControlStep::Get(name) => match result.child::<GetObjectResult, GetObjectError>()? {
                Ok(mut object) => {
                    let stream = std::mem::replace(&mut object.blob, BackendStream::empty());
                    let limit = match name {
                        "manifest" => CONTROL_LIMIT,
                        _ => TAIL_BYTES,
                    };
                    let collect = JobEffect::CollectUpTo { stream, limit };
                    self.step = ControlStep::Collect(name, Box::new(object));
                    Ok(Next::Call(IoCall::Effect(Box::new(Effect::Job(collect)))))
                }
                Err(
                    GetObjectError::NoSuchKey
                    | GetObjectError::NoSuchVersion
                    | GetObjectError::InvalidRange,
                ) => self.get_next(),
                Err(error) if matches!(name, "exit" | "manifest") => Err(unread(name, error)),
                Err(error) => {
                    warn!(%error, run = %self.run_id, file = name, "a control file was not read");
                    self.get_next()
                }
            },
            ControlStep::Collect(name, _) => {
                match result.event()? {
                    Event::Job(JobEvent::CollectedUpTo(Ok(Some(bytes)))) => {
                        self.files.insert(name.to_owned(), bytes);
                    }
                    Event::Job(JobEvent::CollectedUpTo(Ok(None))) if name == "manifest" => {
                        self.files.insert(LONG_LIST.to_owned(), Vec::new());
                    }
                    Event::Job(JobEvent::CollectedUpTo(Err(error)))
                        if matches!(name, "exit" | "manifest") =>
                    {
                        return Err(unread(name, error));
                    }
                    Event::Job(JobEvent::CollectedUpTo(_)) => {}
                    _ => return Err(crate::workflows::unexpected("JobEvent::CollectedUpTo")),
                }
                self.get_next()
            }
        }
    }
}

fn unread(name: &str, error: impl std::fmt::Display) -> CatalogError {
    CatalogError::Storage(format!("the control file `{name}` was not read: {error}"))
}
