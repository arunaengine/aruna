//! Staged writes and resizes of one shared file instance under its file guard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::Held;
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{VfsError, unexpected, vfs_call, vfs_event};
use super::{CommitInput, VfsCommitOperation, WriteStable};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::vfs::BucketScope;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent};

/// A staged write or resize of one shared instance.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteInput {
    pub context: VfsAccessContext,
    pub key: String,
    pub instance_id: u64,
    pub owner_id: u64,
    pub change: StageChange,
    pub stable: WriteStable,
    /// A size change with no active writer publishes before it succeeds.
    pub anonymous: bool,
    /// The durable checkpoint a stable NFS change writes; SMB leaves it out.
    pub checkpoint: Option<CommitInput>,
}

/// The byte change itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageChange {
    Write {
        offset: u64,
        data: Vec<u8>,
        append: bool,
    },
    /// Appends at an explicit offset only when it lies at or behind the guarded end of file.
    Append {
        offset: u64,
        data: Vec<u8>,
    },
    Truncate {
        size: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteResult {
    pub written: u32,
    pub new_size: u64,
    pub change: u64,
    pub verifier: [u8; 8],
    /// The change is durable in a checkpoint.
    pub committed: bool,
    /// The frontend publishes before it reports success.
    pub publish: bool,
}

/// Writes or resizes the stage of one instance under its file guard, after live
/// `s3.PutObject` admission with the logical length the guarded size leaves.
#[derive(Debug, PartialEq)]
pub struct VfsWriteOperation {
    input: WriteInput,
    step: WriteStep,
    grant: Option<VfsGrant>,
    held: Held,
    result: Option<WriteResult>,
}

/// A resize is a write of no bytes; see [`VfsWriteOperation`].
pub type VfsTruncateOperation = VfsWriteOperation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteStep {
    Guard,
    Wait,
    Instance,
    Authorize,
    Staged,
    Released,
    Commit,
    Verifier,
}

type WriteTurn = Result<Next<WriteResult>, VfsError>;

impl Operation for VfsWriteOperation {
    type Output = WriteResult;
    type Error = VfsError;

    fn first(&mut self) -> WriteTurn {
        self.guard()
    }

    fn next(&mut self, result: IoResult) -> WriteTurn {
        match self.step {
            WriteStep::Guard => self.guarded(result),
            WriteStep::Wait => {
                vfs_event(result)?;
                self.guard()
            }
            WriteStep::Instance => self.instance_read(result),
            WriteStep::Authorize => {
                self.grant = Some(grant_of(result)?);
                self.stage()
            }
            WriteStep::Staged => self.staged(result),
            WriteStep::Released => self.released(result),
            WriteStep::Commit => {
                let verifier = result.child::<[u8; 8], VfsError>()??;
                self.finish(verifier, true)
            }
            WriteStep::Verifier => match vfs_event(result)? {
                VfsEvent::Verifier { verifier } => self.finish(verifier, self.is_empty()),
                other => Err(unexpected(&other)),
            },
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.held.release()
    }
}

impl VfsWriteOperation {
    pub fn new(input: WriteInput) -> Self {
        Self {
            input,
            step: WriteStep::Guard,
            grant: None,
            held: Held::default(),
            result: None,
        }
    }

    fn call(&mut self, step: WriteStep, call: IoCall) -> WriteTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        let bucket = (self.input.context.bucket_scope()).ok_or(VfsError::Denied)?;
        match &self.grant {
            Some(grant) => Ok(BucketScope::new(bucket.0, grant.incarnation)),
            None => Ok(BucketScope::new(bucket.0, bucket.1)),
        }
    }

    /// The logical length the change leaves under the guard, checked as the content length; a
    /// vault transition cannot pass a held guard, so the admission sees the final mode.
    fn instance_read(&mut self, result: IoResult) -> WriteTurn {
        let summary = match vfs_event(result)? {
            VfsEvent::Instance(Some(summary)) => summary,
            VfsEvent::Instance(None) => return Err(VfsError::StaleHandle),
            other => return Err(unexpected(&other)),
        };
        if summary.detached.is_some() {
            return Err(VfsError::StaleHandle);
        }
        if summary.delete_pending {
            return Err(VfsError::DeletePending);
        }
        // A rename may have ended while this write waited for the guard.
        self.input.key = summary.key.clone();
        if let StageChange::Append { offset, .. } = &self.input.change
            && *offset < summary.logical_size
        {
            return Err(VfsError::Denied);
        }
        if self.is_empty() {
            self.result = Some(WriteResult {
                written: 0,
                new_size: summary.logical_size,
                change: summary.change,
                verifier: [0; 8],
                committed: false,
                publish: false,
            });
        }
        let length = match &self.input.change {
            StageChange::Write { data, .. } | StageChange::Append { data, .. }
                if data.is_empty() =>
            {
                Some(summary.logical_size)
            }
            StageChange::Write {
                data, append: true, ..
            } => summary.logical_size.checked_add(data.len() as u64),
            StageChange::Write { offset, data, .. } | StageChange::Append { offset, data } => {
                offset
                    .checked_add(data.len() as u64)
                    .map(|end| end.max(summary.logical_size))
            }
            StageChange::Truncate { size } => Some(*size),
        };
        let length = length.ok_or(VfsError::Vfs(aruna_core::vfs_effects::VfsFailure::Overflow))?;
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let mut request = VfsRequest::new(VfsAccess::Put, bucket, Some(&self.input.key));
        request.length = Some(length);
        let call = authorize_call(&self.input.context, request);
        self.call(WriteStep::Authorize, call)
    }

    fn guard(&mut self) -> WriteTurn {
        let scope = self.scope()?;
        let instances = vec![self.input.instance_id];
        self.call(
            WriteStep::Guard,
            vfs_call(VfsEffect::AcquireGuards { scope, instances }),
        )
    }

    fn guarded(&mut self, result: IoResult) -> WriteTurn {
        // An unfinished namespace change is waited for without holding the guard.
        if let Some(attempt_id) = self.held.guard_taken(result)? {
            return self.call(
                WriteStep::Wait,
                vfs_call(VfsEffect::WaitAttempt { attempt_id }),
            );
        }
        let (scope, instance_id) = (self.scope()?, self.input.instance_id);
        self.call(
            WriteStep::Instance,
            vfs_call(VfsEffect::LookupById { scope, instance_id }),
        )
    }

    fn stage(&mut self) -> WriteTurn {
        // An empty write stages nothing; after its checks it answers with the current size.
        if self.is_empty() {
            return self.unguard();
        }
        let (scope, instance_id, owner_id) =
            (self.scope()?, self.input.instance_id, self.input.owner_id);
        let group_id = (self.grant.as_ref())
            .ok_or(VfsError::Denied)?
            .bucket
            .group_id;
        let append = matches!(self.input.change, StageChange::Write { append: true, .. });
        let effect = match self.input.change.clone() {
            StageChange::Write { offset, data, .. } | StageChange::Append { offset, data } => {
                VfsEffect::WriteStage {
                    scope,
                    instance_id,
                    owner_id,
                    offset,
                    data,
                    append,
                    group_id,
                }
            }
            StageChange::Truncate { size } => VfsEffect::TruncateStage {
                scope,
                instance_id,
                owner_id,
                new_size: size,
                group_id,
            },
        };
        self.call(WriteStep::Staged, vfs_call(effect))
    }

    fn staged(&mut self, result: IoResult) -> WriteTurn {
        let (written, new_size, change) = match vfs_event(result)? {
            VfsEvent::StageWritten {
                written,
                new_size,
                change,
                ..
            } => (written, new_size, change),
            other => return Err(unexpected(&other)),
        };
        let resize = matches!(self.input.change, StageChange::Truncate { .. });
        self.result = Some(WriteResult {
            written,
            new_size,
            change,
            verifier: [0; 8],
            committed: false,
            publish: self.input.anonymous && resize,
        });
        self.unguard()
    }

    fn unguard(&mut self) -> WriteTurn {
        let release = self.held.release();
        let release = release.into_iter().next().ok_or(VfsError::Conflict)?;
        self.call(WriteStep::Released, release)
    }

    /// A stable NFS write or resize is durable in a checkpoint before it is acknowledged.
    fn released(&mut self, result: IoResult) -> WriteTurn {
        vfs_event(result)?;
        let resize = matches!(self.input.change, StageChange::Truncate { .. });
        let durable = (self.input.stable != WriteStable::Unstable || resize) && !self.is_empty();
        match (durable, self.input.checkpoint.clone()) {
            (true, Some(mut checkpoint)) => {
                if let Some(result) = &self.result {
                    checkpoint.record.logical_size = result.new_size;
                }
                let commit = VfsCommitOperation::new(checkpoint);
                self.call(WriteStep::Commit, IoCall::child(commit))
            }
            _ => self.call(WriteStep::Verifier, vfs_call(VfsEffect::WriteVerifier)),
        }
    }

    fn is_empty(&self) -> bool {
        matches!(
            &self.input.change,
            StageChange::Write { data, .. } | StageChange::Append { data, .. } if data.is_empty()
        )
    }

    fn finish(&mut self, verifier: [u8; 8], committed: bool) -> WriteTurn {
        let mut output = self.result.take().ok_or(VfsError::Conflict)?;
        output.verifier = verifier;
        output.committed = committed;
        Ok(Next::Done(output))
    }
}
