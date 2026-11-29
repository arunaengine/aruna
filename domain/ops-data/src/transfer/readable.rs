//! Reads a bucket a query may read or write: one this node holds that is not vault locked,
//! with the incarnation every worker grant pins.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::EncryptionMode;
use thiserror::Error;

use crate::s3::bucket::encryption::{ModeReadError, ReadModeOperation};
use crate::s3::bucket::metadata::ReadIncarnationOperation;

#[derive(Debug, Error, PartialEq)]
pub enum ReadableError {
    #[error("bucket not found")]
    NotFound,
    #[error("server-side SQL and inspection do not read vault locked buckets")]
    Locked,
    #[error("the bucket state is unavailable: {0}")]
    Storage(String),
}

impl From<IoError> for ReadableError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.to_string())
    }
}

#[derive(Debug, PartialEq)]
enum Step {
    Bucket,
    Incarnation(Box<BucketInfo>),
    Mode(Box<BucketInfo>, u128),
}

/// The bucket and its incarnation, refused while vault locked.
#[derive(Debug, PartialEq)]
pub struct ReadableBucketOperation {
    bucket: String,
    step: Step,
}

impl ReadableBucketOperation {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            step: Step::Bucket,
        }
    }
}

fn storage(error: impl ToString) -> ReadableError {
    ReadableError::Storage(error.to_string())
}

impl Operation for ReadableBucketOperation {
    type Output = (BucketInfo, u128);
    type Error = ReadableError;

    fn first(&mut self) -> Result<Next<(BucketInfo, u128)>, ReadableError> {
        let read = GetBucketOperation::new(self.bucket.clone());
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<(BucketInfo, u128)>, ReadableError> {
        match std::mem::replace(&mut self.step, Step::Bucket) {
            Step::Bucket => {
                let info = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => info,
                    Err(GetBucketError::NotFound) => return Err(ReadableError::NotFound),
                    Err(error) => return Err(storage(error)),
                };
                self.step = Step::Incarnation(Box::new(info));
                let read = ReadIncarnationOperation::new(self.bucket.clone());
                Ok(Next::Call(IoCall::child(read)))
            }
            Step::Incarnation(info) => {
                let incarnation = result.child::<u128, IoError>()?.map_err(storage)?;
                self.step = Step::Mode(info, incarnation);
                let read = ReadModeOperation::new(self.bucket.clone());
                Ok(Next::Call(IoCall::child(read)))
            }
            Step::Mode(info, incarnation) => {
                match result.child::<EncryptionMode, ModeReadError>()? {
                    Ok(EncryptionMode::VaultLocked) => Err(ReadableError::Locked),
                    Ok(_) => Ok(Next::Done((*info, incarnation))),
                    Err(error) => Err(storage(error)),
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use aruna_core::calls::ChildOutcome;

    use super::*;

    pub(crate) fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: std::fmt::Debug + PartialEq + Send + 'static,
        E: std::fmt::Debug + PartialEq + Send + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    pub(crate) fn info() -> BucketInfo {
        BucketInfo {
            group_id: ulid::Ulid(3),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: aruna_core::user::id::UserId::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: None,
        }
    }

    #[test]
    fn locked_buckets_refused() {
        // The bucket, its incarnation and its mode are read in turn; a vault lock refuses.
        let mut read = ReadableBucketOperation::new("data");
        read.first().unwrap();
        read.next(child(Ok::<_, GetBucketError>(info()))).unwrap();
        read.next(child(Ok::<_, IoError>(9u128))).unwrap();
        let open = child(Ok::<_, ModeReadError>(EncryptionMode::Off));
        assert_eq!(read.next(open), Ok(Next::Done((info(), 9))));
        let mut locked = ReadableBucketOperation::new("data");
        locked.first().unwrap();
        locked.next(child(Ok::<_, GetBucketError>(info()))).unwrap();
        locked.next(child(Ok::<_, IoError>(9u128))).unwrap();
        let mode = child(Ok::<_, ModeReadError>(EncryptionMode::VaultLocked));
        assert_eq!(locked.next(mode), Err(ReadableError::Locked));
        let mut gone = ReadableBucketOperation::new("data");
        gone.first().unwrap();
        let missing = child(Err::<BucketInfo, _>(GetBucketError::NotFound));
        assert_eq!(gone.next(missing), Err(ReadableError::NotFound));
    }
}
