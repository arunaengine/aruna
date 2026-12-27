//! Exact-version file image reads combining staged slices with base object ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{VfsError, unexpected, vfs_call, vfs_event};
use super::{chunked, collected, range_read, read_error};
use crate::s3::object::get::{GetObjectError, GetObjectResult};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::BlobEvent;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_core::structs::storage::vfs::BucketScope;
use aruna_core::vfs_effects::{ByteRange, ReadLockCheck, StageSlice, VfsEffect, VfsEvent};
use ulid::Ulid;

/// One read of a file's effective image.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadInput {
    pub context: VfsAccessContext,
    pub key: String,
    /// The shared instance whose stage overlays the base; `None` reads the committed head.
    pub instance_id: Option<u64>,
    /// The exact version the base bytes come from.
    pub version_id: Option<Ulid>,
    pub offset: u64,
    pub length: u32,
    /// Which exclusive byte-range locks over the range refuse the read.
    pub lock_check: ReadLockCheck,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadResult {
    /// The name the bytes were served under, which a rename may have changed meanwhile.
    pub key: String,
    pub data: Vec<u8>,
    pub eof: bool,
    /// The committed version the base bytes come from; `None` for an unpublished name.
    pub version_id: Option<Ulid>,
    /// The ranges whose bytes came from `version_id`, as read; empty when none did.
    pub base_ranges: Vec<ByteRange>,
}

/// Reads one range: live `s3.GetObject` admission, a live unlock of a `vault_locked` bucket,
/// staged slices and exact-version base bytes, checked on every read and never cached.
#[derive(Debug, PartialEq)]
pub struct VfsReadOperation {
    input: ReadInput,
    step: ReadStep,
    grant: Option<VfsGrant>,
    slices: Vec<StageSlice>,
    parts: Vec<Option<Vec<u8>>>,
    pending: Vec<(usize, ByteRange)>,
    size: u64,
    /// The exact committed version that served the read.
    version_id: Option<Ulid>,
    /// True once staged slices are captured and only re-authorized for a newer name or version.
    staged: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadStep {
    Authorize,
    Unlocked,
    Stage,
    Base,
    Collect,
}

type ReadTurn = Result<Next<ReadResult>, VfsError>;

impl Operation for VfsReadOperation {
    type Output = ReadResult;
    type Error = VfsError;

    fn first(&mut self) -> ReadTurn {
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let mut request = VfsRequest::new(VfsAccess::Get, bucket, Some(&self.input.key));
        request.version_id = self.input.version_id;
        let (offset, length) = (self.input.offset, u64::from(self.input.length));
        request.range = (length > 0).then(|| (offset, offset.saturating_add(length - 1)));
        let call = authorize_call(&self.input.context, request);
        self.call(ReadStep::Authorize, call)
    }

    fn next(&mut self, result: IoResult) -> ReadTurn {
        match self.step {
            ReadStep::Authorize => self.authorized(result),
            ReadStep::Unlocked => self.unlocked(result),
            ReadStep::Stage => self.stage_read(result),
            ReadStep::Base => self.base_read(result),
            ReadStep::Collect => self.base_collected(result),
        }
    }
}

impl VfsReadOperation {
    pub fn new(input: ReadInput) -> Self {
        Self {
            version_id: input.version_id,
            input,
            step: ReadStep::Authorize,
            grant: None,
            slices: Vec::new(),
            parts: Vec::new(),
            pending: Vec::new(),
            size: u64::MAX,
            staged: false,
        }
    }

    fn call(&mut self, step: ReadStep, call: IoCall) -> ReadTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn authorized(&mut self, result: IoResult) -> ReadTurn {
        let grant = grant_of(result)?;
        let locked = grant.encryption.mode == EncryptionMode::VaultLocked;
        let bucket_id = grant.encryption.bucket_id;
        self.grant = Some(grant);
        match (locked, bucket_id) {
            (true, Some(bucket_id)) => {
                let status = Effect::blob(BlobEffect::ReadKeyStatus { bucket_id });
                self.call(ReadStep::Unlocked, status.into())
            }
            (true, None) => Err(VfsError::VaultLocked),
            (false, _) => self.read_stage(),
        }
    }

    /// A `vault_locked` bucket serves reads only while its active key is unlocked here.
    fn unlocked(&mut self, result: IoResult) -> ReadTurn {
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let active = grant.encryption.active_key();
        match result.blob()? {
            BlobEvent::KeyStatus { generations }
                if generations
                    .iter()
                    .any(|status| Some(status.key) == active && status.active) =>
            {
                self.read_stage()
            }
            _ => Err(VfsError::VaultLocked),
        }
    }

    fn read_stage(&mut self) -> ReadTurn {
        if self.staged {
            let slices = std::mem::take(&mut self.slices);
            return self.plan(slices);
        }
        let (offset, length) = (self.input.offset, self.input.length);
        let Some(instance_id) = self.input.instance_id else {
            let base = StageSlice::Base {
                offset,
                length: u64::from(length),
            };
            return self.plan(vec![base]);
        };
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let bucket = (self.input.context.bucket_scope())
            .ok_or(VfsError::Denied)?
            .0;
        let scope = BucketScope::new(bucket, grant.incarnation);
        let read = VfsEffect::ReadStage {
            scope,
            instance_id,
            offset,
            length,
            lock_check: self.input.lock_check,
        };
        self.call(ReadStep::Stage, vfs_call(read))
    }

    fn stage_read(&mut self, result: IoResult) -> ReadTurn {
        match vfs_event(result)? {
            VfsEvent::StageRead {
                key,
                slices,
                logical_size,
                base_version,
                ..
            } => {
                self.size = logical_size;
                let needs_base = slices
                    .iter()
                    .any(|slice| matches!(slice, StageSlice::Base { .. }));
                if key != self.input.key || (needs_base && base_version != self.input.version_id) {
                    self.input.key = key;
                    self.input.version_id = base_version;
                    self.version_id = base_version;
                    self.slices = slices;
                    self.staged = true;
                    return self.first();
                }
                self.plan(slices)
            }
            other => Err(unexpected(&other)),
        }
    }

    fn plan(&mut self, slices: Vec<StageSlice>) -> ReadTurn {
        self.parts = vec![None; slices.len()];
        for (index, slice) in slices.iter().enumerate() {
            if let StageSlice::Base { offset, length } = slice {
                let range = ByteRange {
                    offset: *offset,
                    length: *length,
                };
                self.pending
                    .extend(chunked(&[range]).into_iter().map(|chunk| (index, chunk)));
            }
        }
        self.slices = slices;
        self.next_base()
    }

    fn next_base(&mut self) -> ReadTurn {
        let Some((_, range)) = self.pending.first().copied() else {
            return self.assemble();
        };
        let version_id = self.input.version_id.ok_or(VfsError::StaleHandle)?;
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let call = range_read(
            &self.input.context,
            grant,
            &self.input.key,
            version_id,
            range,
        );
        self.call(ReadStep::Base, call)
    }

    fn base_read(&mut self, result: IoResult) -> ReadTurn {
        let (_, range) = self.pending.first().copied().ok_or(VfsError::Conflict)?;
        match result.child::<GetObjectResult, GetObjectError>()? {
            Ok(read) => {
                // Every base chunk comes from the one version the read reports.
                if let Some(served) = read.version_id {
                    if self.version_id.is_some_and(|known| known != served) {
                        return Err(VfsError::Conflict);
                    }
                    self.version_id = Some(served);
                }
                let collect = BlobEffect::CollectStream {
                    blob: read.blob,
                    limit: Some(range.length),
                };
                self.call(ReadStep::Collect, Effect::blob(collect).into())
            }
            // Past the end of the base: nothing more is there.
            Err(GetObjectError::InvalidRange) => {
                self.pending.clear();
                self.assemble()
            }
            Err(error) => Err(read_error(error)),
        }
    }

    fn base_collected(&mut self, result: IoResult) -> ReadTurn {
        let bytes = collected(result)?;
        let (index, range) = self.pending.remove(0);
        let short = (bytes.len() as u64) < range.length;
        let part = self.parts[index].get_or_insert_with(Vec::new);
        part.extend_from_slice(&bytes);
        if short {
            self.pending.retain(|(at, _)| *at != index);
        }
        self.next_base()
    }

    fn assemble(&mut self) -> ReadTurn {
        let mut data = Vec::new();
        let mut base_ranges = Vec::new();
        for (index, slice) in std::mem::take(&mut self.slices).into_iter().enumerate() {
            match slice {
                StageSlice::Written { data: bytes, .. } => data.extend_from_slice(&bytes),
                StageSlice::Zero { length, .. } => {
                    data.resize(data.len() + usize::try_from(length).unwrap_or(0), 0)
                }
                StageSlice::Base { offset, .. } => {
                    let Some(part) = self.parts.get_mut(index).and_then(Option::take) else {
                        break;
                    };
                    if !part.is_empty() {
                        let length = part.len() as u64;
                        base_ranges.push(ByteRange { offset, length });
                    }
                    data.extend_from_slice(&part);
                }
            }
        }
        let end = self.input.offset.saturating_add(data.len() as u64);
        let eof = end >= self.size || data.len() < self.input.length as usize;
        let version_id = self.version_id;
        Ok(Next::Done(ReadResult {
            key: self.input.key.clone(),
            data,
            eof,
            version_id,
            base_ranges,
        }))
    }
}
