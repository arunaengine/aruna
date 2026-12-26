//! Seals the copies that the holders of one bucket still miss: reads who holds it, looks up their
//! published keys and hands both to the sealing of the unlocked key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use std::collections::BTreeSet;

use super::key_status::{KeySnapshot, KeyStatusError, KeyStatusOperation};
use crate::s3::bucket::holders::{LookupError, LookupKeysOperation, Lookups};
use crate::s3::bucket::key::rows::SettingsError;
use crate::s3::bucket::seal_missing::{SealMissingError, SealMissingInput, SealMissingOperation};

type Step = Result<Next<Vec<UserId>>, SealMissingError>;

/// Reads holders, looks up their published keys and seals missing copies of `key`.
#[derive(Debug, PartialEq)]
pub struct SealBucketOperation {
    bucket: String,
    group_id: Option<GroupId>,
    origin: (RealmId, NodeId),
    key: BucketKeyRef,
    step: BucketStep,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BucketStep {
    ReadGroup,
    Status,
    Lookup,
    Seal,
}

impl Operation for SealBucketOperation {
    type Output = Vec<UserId>;
    type Error = SealMissingError;

    fn first(&mut self) -> Step {
        match self.group_id {
            Some(group_id) => self.read_status(group_id),
            None => Ok(Next::Call(read_row(
                S3_BUCKET_KEYSPACE,
                self.bucket.as_bytes().to_vec(),
            ))),
        }
    }

    fn next(&mut self, result: IoResult) -> Step {
        match self.step {
            BucketStep::ReadGroup => {
                let bytes = result.value()?.ok_or(SettingsError::NoSuchBucket)?;
                let group_id = BucketInfo::from_bytes(&bytes)?.group_id;
                self.group_id = Some(group_id);
                self.read_status(group_id)
            }
            BucketStep::Status => {
                let snap = result.child::<KeySnapshot, KeyStatusError>()??;
                let users: BTreeSet<_> = (snap.info.as_ref().map(|info| info.created_by))
                    .into_iter()
                    .chain(snap.admins.iter().copied())
                    .chain(snap.grants.iter().map(|grant| grant.user_id))
                    .collect();
                self.step = BucketStep::Lookup;
                let (realm_id, node_id) = self.origin;
                Ok(Next::Call(IoCall::child(LookupKeysOperation::new(
                    realm_id, node_id, users,
                ))))
            }
            BucketStep::Lookup => {
                let lookups = result.child::<Lookups, LookupError>()?.unwrap_or_default();
                let group_id = self.group_id.ok_or(IoError::Unfinished)?;
                let (realm_id, node_id) = self.origin;
                self.step = BucketStep::Seal;
                let input = SealMissingInput {
                    bucket: self.bucket.clone(),
                    group_id,
                    realm_id,
                    node_id,
                    key: self.key,
                    lookups,
                };
                Ok(Next::Call(IoCall::child(SealMissingOperation::new(input))))
            }
            BucketStep::Seal => Ok(Next::Done(
                result.child::<Vec<UserId>, SealMissingError>()??,
            )),
        }
    }
}

impl SealBucketOperation {
    pub fn new(
        bucket: String,
        group_id: Option<GroupId>,
        origin: (RealmId, NodeId),
        key: BucketKeyRef,
    ) -> Self {
        Self {
            bucket,
            group_id,
            origin,
            key,
            step: BucketStep::ReadGroup,
        }
    }

    fn read_status(&mut self, group_id: GroupId) -> Step {
        self.step = BucketStep::Status;
        let status = KeyStatusOperation::new(self.bucket.clone(), self.origin.0, group_id);
        Ok(Next::Call(IoCall::child(status)))
    }
}

impl From<KeyStatusError> for SealMissingError {
    fn from(error: KeyStatusError) -> Self {
        match error {
            KeyStatusError::Storage(e) => Self::Storage(e),
            KeyStatusError::Conversion(e) => Self::Conversion(e),
            KeyStatusError::Settings(e) => Self::Settings(e),
            KeyStatusError::Blob(e) => Self::Blob(e),
            KeyStatusError::Io(e) => Self::Io(e),
            KeyStatusError::NotFinished => Self::Io(IoError::Unfinished),
        }
    }
}
