//! Creates a directory marker `d/` after the name, collision and pending deletion checks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::Held;
use super::super::path::{NameUse, check_component, check_key, marker_key, split_parent};
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::publish::refusal;
use super::super::{VfsError, head_key, head_of, live_life, unexpected, vfs_call, vfs_event};
use super::{bucket_of, head_range, scope_of};
use crate::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectOperation, PutObjectResult, RowFence,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::CurrentVersionPointer;
use aruna_core::structs::storage::vfs::BucketScope;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent};
use ulid::Ulid;

/// One new directory marker `d/`.
#[derive(Debug, PartialEq)]
pub struct MkdirInput {
    pub context: VfsAccessContext,
    /// The directory key without its trailing slash.
    pub key: String,
    /// The prepared zero-length write of the marker key `d/`.
    pub put: PutObjectConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MkdirStep {
    Authorize,
    Permit,
    Rows,
    Staged,
    Put,
    Synced,
}

type MkdirTurn = Result<Next<Ulid>, VfsError>;

/// Creates a live `d/` marker after checking the name, collisions with a file, a directory or
/// a staged name, and pending deletion. Answers the marker's version id.
#[derive(Debug, PartialEq)]
pub struct VfsMkdirOperation {
    context: VfsAccessContext,
    key: String,
    put: Option<PutObjectConfig>,
    step: MkdirStep,
    grant: Option<VfsGrant>,
    held: Held,
    marker: Option<CurrentVersionPointer>,
    version_id: Option<Ulid>,
}

impl VfsMkdirOperation {
    pub fn new(input: MkdirInput) -> Self {
        Self {
            context: input.context,
            key: input.key,
            put: Some(input.put),
            step: MkdirStep::Authorize,
            grant: None,
            held: Held::default(),
            marker: None,
            version_id: None,
        }
    }

    fn call(&mut self, step: MkdirStep, call: IoCall) -> MkdirTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        scope_of(&self.context, self.grant.as_ref())
    }

    fn rows_read(&mut self, result: IoResult) -> MkdirTurn {
        let [file, marker] = aruna_core::rows::values::<2>(result)?;
        let (file, marker) = (head_of(file.as_ref())?, head_of(marker.as_ref())?);
        if live_life(file.as_ref()).is_some() || live_life(marker.as_ref()).is_some() {
            return Err(VfsError::Exists);
        }
        self.marker = marker;
        let (scope, prefix) = (self.scope()?, self.key.clone());
        let list = VfsEffect::ListStaged {
            scope,
            prefix,
            after: None,
            limit: None,
        };
        self.call(MkdirStep::Staged, vfs_call(list))
    }

    fn staged_read(&mut self, result: IoResult) -> MkdirTurn {
        let entries = match vfs_event(result)? {
            VfsEvent::StagedList { entries, .. } => entries,
            other => return Err(unexpected(&other)),
        };
        let below = marker_key(&self.key);
        for entry in entries {
            if entry.key == self.key || entry.key.starts_with(&below) {
                return match entry.delete_pending {
                    true => Err(VfsError::DeletePending),
                    false => Err(VfsError::Exists),
                };
            }
        }
        let config = self.put.take().ok_or(VfsError::Conflict)?;
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let bucket = bucket_of(&self.context)?;
        let range = head_range(&bucket, &below, None)?;
        let fence = RowFence::new(Vec::new(), Vec::new()).with_range_guards(vec![range]);
        let expected = self.marker.as_ref().map(|marker| marker.version_id);
        let put = PutObjectOperation::new(config)
            .with_bucket_guard(grant.bucket.clone())
            .with_expected_life(None)
            .with_expected_head(expected)
            .with_row_fence(fence);
        self.call(MkdirStep::Put, IoCall::child(put))
    }

    fn put_done(&mut self, result: IoResult) -> MkdirTurn {
        match result.child::<PutObjectResult, PutObjectError>()? {
            Ok(written) => {
                self.version_id = Some(written.version_id);
                self.call(MkdirStep::Synced, IoCall::Sync)
            }
            Err(
                PutObjectError::HeadChanged
                | PutObjectError::ObjectExists
                | PutObjectError::FenceTaken,
            ) => Err(VfsError::Exists),
            Err(error) => Err(refusal(&error).unwrap_or(VfsError::Unavailable(error.to_string()))),
        }
    }
}

impl Operation for VfsMkdirOperation {
    type Output = Ulid;
    type Error = VfsError;

    fn first(&mut self) -> MkdirTurn {
        let (parent, name) = split_parent(&self.key).ok_or(VfsError::InvalidName)?;
        check_component(
            name,
            self.context.protocol,
            NameUse::Create,
            parent.is_empty(),
        )?;
        let marker = marker_key(&self.key);
        check_key(&marker)?;
        let bucket = bucket_of(&self.context)?;
        let mut request = VfsRequest::new(VfsAccess::Put, &bucket, Some(&marker));
        request.length = Some(0);
        let call = authorize_call(&self.context, request);
        self.call(MkdirStep::Authorize, call)
    }

    fn next(&mut self, result: IoResult) -> MkdirTurn {
        match self.step {
            MkdirStep::Authorize => {
                self.grant = Some(grant_of(result)?);
                let scope = self.scope()?;
                self.call(
                    MkdirStep::Permit,
                    vfs_call(VfsEffect::AcquirePermit { scope }),
                )
            }
            MkdirStep::Permit => {
                self.held.permit_taken(result)?;
                let bucket = bucket_of(&self.context)?;
                let space = || BLOB_HEAD_KEYSPACE;
                let reads = vec![
                    (space(), head_key(&bucket, &self.key)?),
                    (space(), head_key(&bucket, &marker_key(&self.key))?),
                ];
                self.call(MkdirStep::Rows, IoCall::Read(reads))
            }
            MkdirStep::Rows => self.rows_read(result),
            MkdirStep::Staged => self.staged_read(result),
            MkdirStep::Put => self.put_done(result),
            MkdirStep::Synced => {
                result.done()?;
                let output = self.version_id.ok_or(VfsError::Conflict)?;
                Ok(Next::Then {
                    output,
                    calls: self.held.release(),
                })
            }
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.held.release()
    }
}
