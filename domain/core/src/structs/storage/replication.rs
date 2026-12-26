//! Defines Aruna resource names and w3id identifiers for replicated buckets and objects.
//! Also defines the replication negotiation results and the per-item failure reasons.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::structs::identity::realm::RealmId;
use crate::structs::storage::encryption::{BucketKeyRef, SealPlan};
use crate::structs::storage::global_id::GlobalId;
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
use ulid::Ulid;

pub const ARUNA_DATA_PREFIX: &str = "https://w3id.org/aruna/data/";

const KEY_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'!')
    .add(b'"')
    .add(b'#')
    .add(b'$')
    .add(b'%')
    .add(b'&')
    .add(b'\'')
    .add(b'(')
    .add(b')')
    .add(b'*')
    .add(b'+')
    .add(b',')
    .add(b':')
    .add(b';')
    .add(b'<')
    .add(b'=')
    .add(b'>')
    .add(b'?')
    .add(b'@')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArunaArn {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub resource_type: ArunaArnType,
    pub path: String,
}

impl ArunaArn {
    pub fn new(
        realm_id: RealmId,
        node_id: NodeId,
        resource_type: ArunaArnType,
        path: impl Into<String>,
    ) -> Result<Self, ConversionError> {
        let path = path.into();
        if path.is_empty() {
            return Err(ConversionError::FromStrError(
                "ARN path must not be empty".to_string(),
            ));
        }

        Ok(Self {
            realm_id,
            node_id,
            resource_type,
            path,
        })
    }

    pub fn s3_bucket(
        realm_id: RealmId,
        node_id: NodeId,
        bucket: impl Into<String>,
    ) -> Result<Self, ConversionError> {
        Self::new(realm_id, node_id, ArunaArnType::S3, bucket)
    }

    pub fn s3_object_prefix(
        realm_id: RealmId,
        node_id: NodeId,
        bucket: impl Into<String>,
        prefix: impl Into<String>,
    ) -> Result<Self, ConversionError> {
        Self::new(
            realm_id,
            node_id,
            ArunaArnType::S3,
            format!("{}/{}", bucket.into(), prefix.into()),
        )
    }

    pub fn bucket(&self) -> Option<&str> {
        if self.resource_type != ArunaArnType::S3 {
            return None;
        }
        Some(
            self.path
                .split_once('/')
                .map_or(self.path.as_str(), |(bucket, _)| bucket),
        )
    }

    pub fn key_prefix(&self) -> Option<&str> {
        if self.resource_type != ArunaArnType::S3 {
            return None;
        }
        self.path.split_once('/').map(|(_, prefix)| prefix)
    }

    pub fn parse(input: &str) -> Result<Self, ConversionError> {
        let prefix = "arn:aruna:";
        let remainder = input.strip_prefix(prefix).ok_or_else(|| {
            ConversionError::FromStrError("ARN must start with `arn:aruna:`".to_string())
        })?;

        let (realm_id, resource_remainder) = remainder
            .split_once(':')
            .ok_or_else(|| ConversionError::FromStrError("ARN missing node id".to_string()))?;
        let realm_id = RealmId::from_base64(realm_id)?;

        let (node_id, resource) = resource_remainder.split_once(':').ok_or_else(|| {
            ConversionError::FromStrError("ARN missing resource path".to_string())
        })?;

        let node_id = NodeId::from_str(node_id)
            .map_err(|err| ConversionError::FromStrError(err.to_string()))?;

        let mut resource_parts = resource.splitn(2, '/');
        let resource_type = resource_parts
            .next()
            .ok_or_else(|| ConversionError::FromStrError("ARN missing resource type".to_string()))
            .and_then(ArunaArnType::parse)?;
        let path = resource_parts
            .next()
            .ok_or_else(|| ConversionError::FromStrError("ARN missing path".to_string()))?
            .to_string();

        if path.is_empty() {
            return Err(ConversionError::FromStrError(
                "ARN path must not be empty".to_string(),
            ));
        }

        Self::new(realm_id, node_id, resource_type, path)
    }
}

impl fmt::Display for ArunaArn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "arn:aruna:{}:{}:{}/{}",
            self.realm_id, self.node_id, self.resource_type, self.path
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VersionedObjectArn {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub key: String,
    pub version: Ulid,
}

impl VersionedObjectArn {
    pub fn new(
        realm_id: RealmId,
        node_id: NodeId,
        bucket: impl Into<String>,
        key: impl Into<String>,
        version: Ulid,
    ) -> Result<Self, ConversionError> {
        let bucket = bucket.into();
        let key = key.into();
        if bucket.is_empty() || bucket.contains(['/', '@']) {
            return Err(ConversionError::FromStrError(
                "versioned ARN bucket is invalid".to_string(),
            ));
        }
        if key.is_empty() {
            return Err(ConversionError::FromStrError(
                "versioned ARN key must not be empty".to_string(),
            ));
        }
        Ok(Self {
            realm_id,
            node_id,
            bucket,
            key,
            version,
        })
    }

    pub fn parse(input: &str) -> Result<Self, ConversionError> {
        let arn = ArunaArn::parse(input)?;
        if arn.resource_type != ArunaArnType::S3 {
            return Err(ConversionError::FromStrError(
                "versioned object ARN must use the s3 resource type".to_string(),
            ));
        }
        let (bucket, object) = arn.path.split_once('/').ok_or_else(|| {
            ConversionError::FromStrError("versioned object ARN is missing a key".to_string())
        })?;
        let (encoded_key, version) = object.rsplit_once('@').ok_or_else(|| {
            ConversionError::FromStrError("versioned object ARN is missing a version".to_string())
        })?;
        let key = percent_decode_str(encoded_key)
            .decode_utf8()
            .map_err(|_| {
                ConversionError::FromStrError(
                    "versioned object ARN key is not valid UTF-8".to_string(),
                )
            })?
            .into_owned();
        if encode_object_key(&key) != encoded_key {
            return Err(ConversionError::FromStrError(
                "versioned object ARN key is not canonically encoded".to_string(),
            ));
        }
        if version.len() != 26
            || !version
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'A'..=b'H' | b'J'..=b'K' | b'M'..=b'N' | b'P'..=b'T' | b'V'..=b'Z'))
        {
            return Err(ConversionError::FromStrError(
                "versioned object ARN has an invalid ULID".to_string(),
            ));
        }
        let version = Ulid::from_string(version)?;
        Self::new(arn.realm_id, arn.node_id, bucket, key, version)
    }

    pub fn to_w3id(&self) -> String {
        format!("{ARUNA_DATA_PREFIX}{self}")
    }
}

impl FromStr for VersionedObjectArn {
    type Err = ConversionError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl fmt::Display for VersionedObjectArn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "arn:aruna:{}:{}:s3/{}/{}@{}",
            self.realm_id,
            self.node_id,
            self.bucket,
            encode_object_key(&self.key),
            self.version
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum W3idIdentifier {
    ContentHash([u8; 32]),
    VersionedObject(VersionedObjectArn),
    /// A distributed bucket's version, bucket or prefix, named by realm and never by node.
    Global(GlobalId),
}

impl W3idIdentifier {
    pub fn parse(input: &str) -> Result<Self, ConversionError> {
        let suffix = input.strip_prefix(ARUNA_DATA_PREFIX).ok_or_else(|| {
            ConversionError::FromStrError("identifier is not an Aruna data W3ID".to_string())
        })?;
        if suffix.len() == 64
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            let mut hash = [0; 32];
            hex::decode_to_slice(suffix, &mut hash)
                .map_err(|error| ConversionError::FromStrError(error.to_string()))?;
            return Ok(Self::ContentHash(hash));
        }
        if suffix.starts_with("arn:") {
            return Ok(Self::VersionedObject(VersionedObjectArn::parse(suffix)?));
        }
        GlobalId::parse_url(input)
            .map(Self::Global)
            .map_err(|error| ConversionError::FromStrError(error.to_string()))
    }

    pub fn to_w3id(&self) -> String {
        match self {
            Self::ContentHash(hash) => format!("{ARUNA_DATA_PREFIX}{}", hex::encode(hash)),
            Self::VersionedObject(arn) => arn.to_w3id(),
            Self::Global(id) => id.to_url(),
        }
    }
}

fn encode_object_key(key: &str) -> String {
    utf8_percent_encode(key, KEY_ENCODE_SET).to_string()
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArunaArnType {
    S3,
    ContentHash,
}

impl ArunaArnType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::ContentHash => "ch",
        }
    }

    fn parse(input: &str) -> Result<Self, ConversionError> {
        match input {
            "s3" => Ok(Self::S3),
            "ch" => Ok(Self::ContentHash),
            other => Err(ConversionError::FromStrError(format!(
                "Unsupported ARN resource type `{other}`"
            ))),
        }
    }
}

impl fmt::Display for ArunaArnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplicationItemKind {
    Materialized,
    DeleteMarker,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplicationNegotiationResult {
    AlreadyReplicatedVersion,
    NeedVersionOnly,
    #[serde(rename = "NeedBlobAndVersion")]
    NeedBlobVersion,
    Rejected(String),
    /// An encrypting target needs the bytes sealed to its key: a sealed source grants its
    /// archive to this plan, a plain source sends plaintext the target seals.
    NeedSealedBlob(SealPlan),
    /// Like `NeedSealedBlob`, and the archive is also granted to this target object key.
    NeedAbeBlob(SealPlan, [u8; 32]),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplicationSuboperationResult {
    Replicated,
    Skipped,
    ReplicatedBytes(u64),
    /// The source key is locked here; the item runs again after its next unlock.
    AwaitingKey(BucketKeyRef),
    /// A linked file that was left out: its source gives nothing to compare it with.
    Unverified,
}

/// Stable failure category of one replication item. Retry and terminal policy
/// uses this instead of parsing the human message, which crosses node
/// boundaries as text and may be reworded.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReplicationFailure {
    /// The source refused the caller's access; the relationship is recorded as
    /// failed with reason `access_denied`.
    AccessDenied,
    /// The destination writer refused; terminal without a relationship update.
    WriterDenied,
    /// Anything else, which is retryable.
    Other,
    /// An encrypted source refused a plain target without a permitted plaintext request.
    PlaintextRefused,
    /// The requested source version is gone or no longer matches; terminal.
    SourceVersionMissing,
    /// The target holds a copy of the version that a reference advance follows.
    PredecessorCopied,
}

impl ReplicationFailure {
    pub fn is_access_denied(self) -> bool {
        matches!(self, Self::AccessDenied)
    }

    pub fn is_writer_denied(self) -> bool {
        matches!(self, Self::WriterDenied)
    }

    pub fn is_denied(self) -> bool {
        matches!(
            self,
            Self::AccessDenied | Self::WriterDenied | Self::PlaintextRefused
        )
    }
}

/// One failed replication item: the stable category plus the message the
/// external boundary reports.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplicationItemError {
    pub failure: ReplicationFailure,
    pub message: String,
}

impl ReplicationItemError {
    /// Classifies a peer rejection reason once, at the wire boundary: known texts
    /// keep their category (`writer_access_denied` stays its own), and an unknown
    /// reason stays `Other`, so a reword can never fake a permission outcome.
    pub fn from_peer_reason(reason: &str) -> Self {
        let failure = match reason {
            "writer_access_denied" => ReplicationFailure::WriterDenied,
            "manifest_access_denied" | "access_denied" | "source access denied" => {
                ReplicationFailure::AccessDenied
            }
            "reference_predecessor_copied" => ReplicationFailure::PredecessorCopied,
            _ => ReplicationFailure::Other,
        };
        Self {
            failure,
            message: reason.to_string(),
        }
    }
}

#[cfg(test)]
mod failure_tests {
    use super::{ReplicationFailure, ReplicationItemError};

    #[test]
    fn peer_reason_classification() {
        let cases = [
            ("writer_access_denied", ReplicationFailure::WriterDenied),
            ("manifest_access_denied", ReplicationFailure::AccessDenied),
            ("access_denied", ReplicationFailure::AccessDenied),
            ("source access denied", ReplicationFailure::AccessDenied),
            (
                "reference_predecessor_copied",
                ReplicationFailure::PredecessorCopied,
            ),
            ("quota", ReplicationFailure::Other),
            ("some future refusal", ReplicationFailure::Other),
        ];
        for (reason, expected) in cases {
            let error = ReplicationItemError::from_peer_reason(reason);
            assert_eq!(error.failure, expected, "reason: {reason}");
            assert_eq!(error.message, reason);
        }
    }

    #[test]
    fn unknown_reasons_retryable() {
        let error = ReplicationItemError::from_peer_reason("writer access denied");
        assert_eq!(error.failure, ReplicationFailure::Other);
        assert!(!error.failure.is_denied());
    }
}

#[cfg(test)]
mod tests {
    use super::{ARUNA_DATA_PREFIX, ArunaArn, ArunaArnType, VersionedObjectArn, W3idIdentifier};
    use crate::errors::ConversionError;
    use crate::id::NodeId;
    use crate::structs::identity::realm::RealmId;
    use proptest::prelude::*;
    use std::str::FromStr;
    use ulid::Ulid;

    fn test_node_id() -> NodeId {
        NodeId::from_str("ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6")
            .unwrap()
    }

    #[test]
    fn formats_s3_canonically() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = test_node_id();
        let arn = ArunaArn::s3_bucket(realm_id, node_id, "mybucket").unwrap();

        assert_eq!(
            arn.to_string(),
            format!("arn:aruna:{realm_id}:{node_id}:s3/mybucket")
        );
    }

    #[test]
    fn parses_canonical_arn() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = test_node_id();
        let arn = format!("arn:aruna:{realm_id}:{node_id}:s3/mybucket");

        let parsed = ArunaArn::parse(&arn).unwrap();
        assert_eq!(parsed.realm_id, realm_id);
        assert_eq!(parsed.node_id, node_id);
        assert_eq!(parsed.resource_type, ArunaArnType::S3);
        assert_eq!(parsed.path, "mybucket");
        assert_eq!(parsed.to_string(), arn);
    }

    #[test]
    fn roundtrips_s3_prefix() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = test_node_id();
        let arn =
            ArunaArn::s3_object_prefix(realm_id, node_id, "mybucket", "nested/object-prefix/")
                .unwrap();

        let canonical = format!("arn:aruna:{realm_id}:{node_id}:s3/mybucket/nested/object-prefix/");
        assert_eq!(arn.to_string(), canonical);

        let parsed = ArunaArn::parse(&canonical).unwrap();
        assert_eq!(parsed, arn);
        assert_eq!(parsed.bucket(), Some("mybucket"));
        assert_eq!(parsed.key_prefix(), Some("nested/object-prefix/"));
    }

    #[test]
    fn reads_s3_parts() {
        let arn = ArunaArn::s3_bucket(RealmId::from_bytes([1u8; 32]), test_node_id(), "mybucket")
            .unwrap();

        assert_eq!(arn.bucket(), Some("mybucket"));
        assert_eq!(arn.key_prefix(), None);
    }

    #[test]
    fn rejects_invalid_prefix() {
        let err = ArunaArn::parse("invalid").unwrap_err();
        assert_eq!(
            err,
            ConversionError::FromStrError("ARN must start with `arn:aruna:`".to_string())
        );
    }

    #[test]
    fn formats_versioned_arn() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = test_node_id();
        let version = Ulid::from_bytes([2u8; 16]);
        let arn =
            VersionedObjectArn::new(realm_id, node_id, "bucket", "dir/a @ %.txt", version).unwrap();

        assert_eq!(
            arn.to_string(),
            format!("arn:aruna:{realm_id}:{node_id}:s3/bucket/dir/a%20%40%20%25.txt@{version}")
        );
        assert_eq!(VersionedObjectArn::parse(&arn.to_string()).unwrap(), arn);
    }

    #[test]
    fn classifies_w3id() {
        let hash = [3u8; 32];
        let hash_url = format!("{ARUNA_DATA_PREFIX}{}", hex::encode(hash));
        assert_eq!(
            W3idIdentifier::parse(&hash_url).unwrap(),
            W3idIdentifier::ContentHash(hash)
        );

        let arn = VersionedObjectArn::new(
            RealmId::from_bytes([1u8; 32]),
            test_node_id(),
            "bucket",
            "key",
            Ulid::from_bytes([2u8; 16]),
        )
        .unwrap();
        assert_eq!(
            W3idIdentifier::parse(&arn.to_w3id()).unwrap(),
            W3idIdentifier::VersionedObject(arn)
        );
    }

    #[test]
    fn classifies_global_ids() {
        use crate::structs::storage::global_id::GlobalId;

        let realm_id = RealmId::from_bytes([1u8; 32]);
        let id = Ulid::from_bytes([2u8; 16]);
        let forms = [
            GlobalId::Version {
                realm_id,
                version_id: id,
            },
            GlobalId::Set {
                realm_id,
                set_id: id,
                prefix: String::new(),
            },
            GlobalId::Set {
                realm_id,
                set_id: id,
                prefix: "a/../b@c".to_string(),
            },
        ];
        for global in forms {
            let parsed = W3idIdentifier::parse(&global.to_url()).unwrap();
            assert_eq!(parsed.to_w3id(), global.to_url());
            assert_eq!(parsed, W3idIdentifier::Global(global));
        }
        // A bare ULID is one segment and names neither a hash nor a global id.
        assert!(W3idIdentifier::parse(&format!("{ARUNA_DATA_PREFIX}{id}")).is_err());
    }

    #[test]
    fn rejects_pid_suffix() {
        assert!(W3idIdentifier::parse(&format!("{ARUNA_DATA_PREFIX}ABC")).is_err());
        assert!(W3idIdentifier::parse(&format!("{ARUNA_DATA_PREFIX}{}", "A".repeat(64))).is_err());
    }

    #[test]
    fn rejects_uncanonical_key() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = test_node_id();
        let version = Ulid::from_bytes([2u8; 16]);
        assert!(
            VersionedObjectArn::parse(&format!(
                "arn:aruna:{realm_id}:{node_id}:s3/bucket/raw@key@{version}"
            ))
            .is_err()
        );
        assert!(
            VersionedObjectArn::parse(&format!(
                "arn:aruna:{realm_id}:{node_id}:s3/bucket/%6bey@{version}"
            ))
            .is_err()
        );
    }

    proptest! {
        #[test]
        fn versioned_arn_roundtrips(
            chars in proptest::collection::vec(any::<char>(), 1..64),
            version in any::<[u8; 16]>(),
        ) {
            let key: String = chars.into_iter().collect();
            let arn = VersionedObjectArn::new(
                RealmId::from_bytes([1u8; 32]),
                test_node_id(),
                "bucket",
                key,
                Ulid::from_bytes(version),
            )
            .unwrap();

            prop_assert_eq!(VersionedObjectArn::parse(&arn.to_string()).unwrap(), arn);
        }
    }
}
