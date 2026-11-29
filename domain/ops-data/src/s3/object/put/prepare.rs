//! Prepares a quota-bounded, routed S3 PutObject configuration from bucket, realm config and
//! routing inputs without performing any I/O outside the operation loop.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::stream::ByteStream;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::groups::routing::{BucketRules, RoutingInputsError, SnapshotOperation};
use thiserror::Error;
use ulid::Ulid;

use super::{PutObjectConfig, PutObjectInput};

/// Inputs needed to resolve group, quota ceiling and routing snapshot for a write.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparePutInput {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub user_id: UserId,
    pub bucket: String,
    pub key: String,
    pub content_length: u64,
    pub exists: bool,
    pub preassigned_version_id: Option<Ulid>,
    pub routing: NodeRouting,
}

/// Cloneable prepared write metadata ready to pair with a body stream.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedPut {
    pub user_id: UserId,
    pub group_id: GroupId,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub key: String,
    pub content_length: u64,
    pub exists: bool,
    pub preassigned_version_id: Option<Ulid>,
    pub quota_ceiling: Option<u64>,
    pub routing: RoutingSnapshot,
}

impl PreparedPut {
    /// Converts this prepared write metadata into a [`PutObjectConfig`] with `body`.
    pub fn into_config(self, body: Option<ByteStream>) -> PutObjectConfig {
        PutObjectConfig {
            user_id: self.user_id,
            group_id: self.group_id,
            realm_id: self.realm_id,
            node_id: self.node_id,
            request: PutObjectInput {
                bucket: self.bucket,
                key: self.key,
                content_length: Some(self.content_length),
                body,
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: self.exists,
            version_source: None,
            preassigned_version_id: self.preassigned_version_id,
            quota_ceiling: self.quota_ceiling,
            routing: self.routing,
        }
    }
}

/// Why a write could not be prepared.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum PreparePutError {
    #[error("bucket not found")]
    BucketNotFound,
    #[error("write preparation failed: {0}")]
    Unavailable(String),
}

impl From<IoError> for PreparePutError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrepareStep {
    Bucket,
    Realm,
    Routing,
}

/// Loads bucket metadata (unless already known), realm quota ceiling and routing snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparePutOperation {
    input: PreparePutInput,
    bucket: Option<BucketInfo>,
    quota_ceiling: Option<u64>,
    step: PrepareStep,
}

impl PreparePutOperation {
    pub fn new(input: PreparePutInput) -> Self {
        Self {
            input,
            bucket: None,
            quota_ceiling: None,
            step: PrepareStep::Bucket,
        }
    }

    /// Reuses an already-loaded [`BucketInfo`] and skips the bucket storage read.
    pub fn with_bucket(mut self, bucket: BucketInfo) -> Self {
        self.bucket = Some(bucket);
        self
    }

    fn read_realm(&mut self) -> Result<Next<PreparedPut>, PreparePutError> {
        self.step = PrepareStep::Realm;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.input.realm_id,
        ))))
    }
}

impl Operation for PreparePutOperation {
    type Output = PreparedPut;
    type Error = PreparePutError;

    fn first(&mut self) -> Result<Next<PreparedPut>, PreparePutError> {
        if self.bucket.is_some() {
            return self.read_realm();
        }
        self.step = PrepareStep::Bucket;
        Ok(Next::Call(IoCall::child(GetBucketOperation::new(
            self.input.bucket.clone(),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PreparedPut>, PreparePutError> {
        match self.step {
            PrepareStep::Bucket => {
                let info = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => info,
                    Err(GetBucketError::NotFound) => return Err(PreparePutError::BucketNotFound),
                    Err(error) => return Err(PreparePutError::Unavailable(error.to_string())),
                };
                self.bucket = Some(info);
                self.read_realm()
            }
            PrepareStep::Realm => {
                let realm = result
                    .child::<RealmConfigDocument, GetConfigError>()?
                    .map_err(|error| PreparePutError::Unavailable(error.to_string()))?;
                let info = self
                    .bucket
                    .as_ref()
                    .ok_or_else(|| PreparePutError::Unavailable("missing bucket".to_string()))?;
                self.quota_ceiling = realm.quota.effective_group_ceiling(&info.group_id);
                let rules = BucketRules::of(info);
                let snapshot = SnapshotOperation::new(&self.input.routing, info.group_id, rules);
                self.step = PrepareStep::Routing;
                Ok(Next::Call(IoCall::child(snapshot)))
            }
            PrepareStep::Routing => {
                let routing = result
                    .child::<RoutingSnapshot, RoutingInputsError>()?
                    .map_err(|error| PreparePutError::Unavailable(error.to_string()))?;
                let info = self
                    .bucket
                    .as_ref()
                    .ok_or_else(|| PreparePutError::Unavailable("missing bucket".to_string()))?;
                Ok(Next::Done(PreparedPut {
                    user_id: self.input.user_id,
                    group_id: info.group_id,
                    realm_id: self.input.realm_id,
                    node_id: self.input.node_id,
                    bucket: self.input.bucket.clone(),
                    key: self.input.key.clone(),
                    content_length: self.input.content_length,
                    exists: self.input.exists,
                    preassigned_version_id: self.input.preassigned_version_id,
                    quota_ceiling: self.quota_ceiling,
                    routing,
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::storage::format::Compression;

    fn node() -> NodeId {
        iroh::SecretKey::from_bytes(&[3; 32]).public()
    }

    fn realm() -> RealmId {
        RealmId::from_bytes([1; 32])
    }

    fn group() -> GroupId {
        Ulid::from_bytes([2; 16])
    }

    fn bucket() -> BucketInfo {
        BucketInfo {
            group_id: group(),
            created_at: std::time::UNIX_EPOCH,
            created_by: UserId::new(Ulid::from_bytes([4; 16]), realm()),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
    }

    fn input() -> PreparePutInput {
        PreparePutInput {
            realm_id: realm(),
            node_id: node(),
            user_id: UserId::new(Ulid::from_bytes([4; 16]), realm()),
            bucket: "data".to_string(),
            key: "a.bin".to_string(),
            content_length: 42,
            exists: true,
            preassigned_version_id: Some(Ulid::from_bytes([5; 16])),
            routing: NodeRouting::default(),
        }
    }

    #[test]
    fn loads_bucket_routing() {
        let mut op = PreparePutOperation::new(input());
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
        let bucket_res = IoResult::Child(ChildOutcome::new(Ok::<_, GetBucketError>(bucket())));
        assert!(matches!(
            op.next(bucket_res),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
        config.quota.default_quota_bytes = Some(1024);
        config.quota.grace_factor_percent = 100;
        let expected_ceiling = config.quota.effective_group_ceiling(&group());
        let realm_res = IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(config)));
        assert!(matches!(
            op.next(realm_res),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let snap = NodeRouting::default().snapshot(group());
        let snap_res = IoResult::Child(ChildOutcome::new(Ok::<_, RoutingInputsError>(snap)));
        let Ok(Next::Done(prepared)) = op.next(snap_res) else {
            panic!("expected prepared write");
        };
        assert_eq!(prepared.quota_ceiling, expected_ceiling);
        assert!(prepared.quota_ceiling.is_some());
        assert_eq!(prepared.group_id, group());
        let put = prepared.into_config(None);
        assert_eq!(put.request.key, "a.bin");
        assert_eq!(put.request.content_length, Some(42));
        assert!(put.exists);
        assert_eq!(put.preassigned_version_id, Some(Ulid::from_bytes([5; 16])));
    }

    #[test]
    fn missing_bucket_fails() {
        let mut op = PreparePutOperation::new(input());
        op.first().unwrap();
        let missing = IoResult::Child(ChildOutcome::new(Err::<BucketInfo, _>(
            GetBucketError::NotFound,
        )));
        assert_eq!(op.next(missing), Err(PreparePutError::BucketNotFound));
    }

    #[test]
    fn known_bucket_skips() {
        let mut op = PreparePutOperation::new(input()).with_bucket(bucket());
        // First call goes straight to GetConfigOperation rather than GetBucketOperation.
        assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
        let realm_res = IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(
            RealmConfigDocument::default_for_realm(realm(), Vec::new()),
        )));
        assert!(matches!(
            op.next(realm_res),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let snap = NodeRouting::default().snapshot(group());
        let snap_res = IoResult::Child(ChildOutcome::new(Ok::<_, RoutingInputsError>(snap)));
        assert!(matches!(op.next(snap_res), Ok(Next::Done(_))));
    }
}
