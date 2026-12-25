//! Defines a bucket's sync relationship: mode, state, counters and its storage keys.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::structs::storage::replication::{ArunaArn, ArunaArnType};
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::time::SystemTime;
use ulid::Ulid;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Once,
    Reference,
    Continuous,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceHandling {
    #[default]
    Materialize,
    Preserve,
    Skip,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    Enabled,
    Paused,
    Failed {
        reason: String,
    },
    /// Serving stub retained after reference deletion because existing `BlobVersion::Reference` rows still
    /// authorize native reads. It is API-hidden and cannot queue or mirror new work.
    Detached,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncCounters {
    pub versions_synced: u64,
    pub bytes_synced: u64,
    pub failures: u64,
    pub consecutive_failures: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncStatusSnapshot {
    pub last_synced_at: Option<SystemTime>,
    pub last_error: Option<String>,
    pub counters: SyncCounters,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
/// Target conflicts follow the head order: only a strictly greater
/// `(epoch, generation)` replaces the current version; ties keep the existing head.
pub struct SyncRelationship {
    pub id: Ulid,
    pub source: ArunaArn,
    pub target: ArunaArn,
    pub mode: SyncMode,
    pub reference_handling: ReferenceHandling,
    pub reference_serving: bool,
    pub replicate_deletes: bool,
    pub created_by: UserId,
    pub created_at: SystemTime,
    pub state: SyncState,
    pub status: SyncStatusSnapshot,
}

impl SyncRelationship {
    pub fn serves_references(&self) -> bool {
        self.reference_serving
    }

    pub fn set_reference_handling(&mut self, handling: ReferenceHandling) {
        self.reference_serving |= handling == ReferenceHandling::Preserve;
        self.reference_handling = handling;
    }

    pub fn validate(&self) -> Result<(), ConversionError> {
        validate_endpoint(&self.source, "source")?;
        validate_endpoint(&self.target, "target")?;
        if self.source == self.target {
            return Err(ConversionError::FromStrError(
                "sync source and target must differ".to_string(),
            ));
        }
        if self.mode == SyncMode::Reference
            && self.reference_handling != ReferenceHandling::Preserve
        {
            return Err(ConversionError::FromStrError(
                "reference sync mode requires preserve reference handling".to_string(),
            ));
        }
        if (self.mode == SyncMode::Reference
            || self.reference_handling == ReferenceHandling::Preserve)
            && !self.reference_serving
        {
            return Err(ConversionError::FromStrError(
                "preserved references require serving capability".to_string(),
            ));
        }
        Ok(())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        self.validate()?;
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        let relationship: Self = postcard::from_bytes(bytes)?;
        relationship.validate()?;
        Ok(relationship)
    }
}

/// What `key` has beyond the source `prefix` of a sync, or `None` when it is no part of it. A source
/// without a slash at its end is one object or one folder: `reads.bam` takes no `reads.bam.bai`.
pub fn source_suffix<'a>(prefix: &str, key: &'a str) -> Option<&'a str> {
    key.strip_prefix(prefix)
        .filter(|rest| prefix.ends_with('/') || rest.is_empty() || rest.starts_with('/'))
}

pub fn sync_relationship_prefix(bucket: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(bucket.len() + 1);
    key.extend_from_slice(bucket.as_bytes());
    key.push(0);
    key
}

pub fn sync_relationship_key(bucket: &str, id: Ulid) -> Vec<u8> {
    let mut key = sync_relationship_prefix(bucket);
    key.extend_from_slice(&id.to_bytes());
    key
}

pub fn sync_state_key(
    relationship_id: Ulid,
    bucket: &str,
    key: &str,
    version_id: Ulid,
) -> Result<Vec<u8>, ConversionError> {
    let version_key =
        crate::structs::storage::blob::VersionKey::new(bucket, key, version_id).to_bytes()?;
    let mut key = Vec::with_capacity(16 + version_key.len());
    key.extend_from_slice(&relationship_id.to_bytes());
    key.extend_from_slice(&version_key);
    Ok(key)
}

fn validate_endpoint(arn: &ArunaArn, endpoint: &str) -> Result<(), ConversionError> {
    if arn.resource_type != ArunaArnType::S3 || arn.bucket().is_none_or(str::is_empty) {
        return Err(ConversionError::FromStrError(format!(
            "sync {endpoint} must be a canonical S3 ARN"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::NodeId;
    use crate::structs::identity::realm::RealmId;
    use crate::user::id::UserId;

    fn test_node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn relationship() -> SyncRelationship {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        SyncRelationship {
            id: Ulid::from_bytes([2u8; 16]),
            source: ArunaArn::s3_object_prefix(
                realm_id,
                test_node(3),
                "source-bucket",
                "nested/prefix/",
            )
            .unwrap(),
            target: ArunaArn::s3_bucket(realm_id, test_node(4), "target-bucket").unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: ReferenceHandling::Materialize,
            reference_serving: false,
            replicate_deletes: true,
            created_by: UserId::local(Ulid::from_bytes([5u8; 16]), realm_id),
            created_at: SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        }
    }

    #[test]
    fn relationship_roundtrips() {
        let relationship = relationship();
        let restored = SyncRelationship::from_bytes(&relationship.to_bytes().unwrap()).unwrap();

        assert_eq!(restored, relationship);
        assert_eq!(
            ArunaArn::parse(&restored.source.to_string()).unwrap(),
            restored.source
        );
        assert_eq!(
            ArunaArn::parse(&restored.target.to_string()).unwrap(),
            restored.target
        );
    }

    #[test]
    fn preserve_serves_references() {
        let mut relationship = relationship();
        assert!(!relationship.serves_references());

        relationship.set_reference_handling(ReferenceHandling::Preserve);
        assert!(relationship.serves_references());

        relationship.set_reference_handling(ReferenceHandling::Materialize);
        assert!(relationship.serves_references());
    }

    #[test]
    fn rejects_non_s3() {
        let mut relationship = relationship();
        relationship.source = ArunaArn::new(
            relationship.source.realm_id,
            relationship.source.node_id,
            ArunaArnType::ContentHash,
            "abc123",
        )
        .unwrap();

        assert!(relationship.to_bytes().is_err());
    }

    #[test]
    fn rejects_same_endpoint() {
        let mut relationship = relationship();
        relationship.target = relationship.source.clone();

        assert!(relationship.to_bytes().is_err());
    }

    #[test]
    fn reference_requires_preserve() {
        let mut relationship = relationship();
        relationship.mode = SyncMode::Reference;

        assert!(relationship.to_bytes().is_err());
        relationship.set_reference_handling(ReferenceHandling::Preserve);
        assert!(relationship.to_bytes().is_ok());
    }

    #[test]
    fn keys_group_bucket() {
        let first = Ulid::from_bytes([1u8; 16]);
        let second = Ulid::from_bytes([2u8; 16]);
        let prefix = sync_relationship_prefix("bucket");

        assert!(sync_relationship_key("bucket", first).starts_with(&prefix));
        assert!(sync_relationship_key("bucket", second).starts_with(&prefix));
        assert!(!sync_relationship_key("bucket-other", first).starts_with(&prefix));
    }
}
