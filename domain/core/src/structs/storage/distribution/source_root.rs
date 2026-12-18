//! Names the source roots of a set's external references: the connector configuration without
//! the object path, so a set has few of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// A member taking over a range checks every root it holds versions of before it completes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::errors::ConversionError;
use crate::repository::invenio::REFERENCE_FILE;
use crate::structs::execution::job::input::{StagingJobCheckpoint, StagingJobSpec};
use crate::structs::execution::source_connector::{SourceConnector, SourceConnectorKind};
use crate::structs::execution::staging::VersionSourceBinding;

const ROOT_DOMAIN: &[u8] = b"aruna-source-root-v1";
/// Capability names an observation implies, which older versions stored.
const DERIVED: [&str; 6] = [
    "head",
    "read",
    "versioned",
    "etag",
    "last_modified",
    "content_type",
];
/// Public configuration that names one file, kept out of the root. A record stays in it,
/// because access is granted per record.
const OBJECT_KEYS: [&str; 1] = [REFERENCE_FILE];

/// One source root: the connector kind, its public configuration and the login namespace.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceRoot {
    pub kind: SourceConnectorKind,
    pub public_config: BTreeMap<String, String>,
    pub namespace: Option<String>,
}

impl SourceRoot {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }

    pub fn digest(&self) -> Result<[u8; 32], ConversionError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(ROOT_DOMAIN);
        hasher.update(&postcard::to_allocvec(self)?);
        Ok(*hasher.finalize().as_bytes())
    }
}

/// The root of an external reference and the settings that name its object below the root.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootEntry {
    pub root: SourceRoot,
    /// The object's own configuration, such as an Invenio record and file.
    pub object_config: BTreeMap<String, String>,
}

impl RootEntry {
    /// The root of an external reference; native and device-local sources have none.
    pub fn of(source: &VersionSourceBinding) -> Option<Self> {
        let descriptor = &source.descriptor;
        // A compact binding names its root by digest; its settings are in the node's record.
        if descriptor.root.is_some() {
            return None;
        }
        if matches!(
            descriptor.kind,
            SourceConnectorKind::ArunaNative
                | SourceConnectorKind::LocalDirectory
                | SourceConnectorKind::ArunaLink
        ) {
            return None;
        }
        let config = descriptor.public_config.iter();
        let (object, public_config): (BTreeMap<_, _>, _) = config
            .map(|(k, v)| (k.clone(), v.clone()))
            .partition(|(key, _)| OBJECT_KEYS.contains(&key.as_str()));
        Some(Self {
            root: SourceRoot {
                kind: descriptor.kind,
                public_config,
                namespace: descriptor.namespace.clone(),
            },
            object_config: object,
        })
    }

    /// The binding as a node stores it: the root's settings give way to the root's digest, which
    /// the node keeps once with `root`. `None` for a native, offered or already compact binding.
    pub fn compact(
        source: &VersionSourceBinding,
    ) -> Result<Option<(VersionSourceBinding, SourceRoot)>, ConversionError> {
        if source.descriptor.root.is_some() {
            return Ok(None);
        }
        let Some(entry) = Self::of(source) else {
            return Ok(None);
        };
        let mut compact = source.clone();
        compact.descriptor.public_config = entry.object_config.into_iter().collect();
        compact.descriptor.namespace = None;
        compact.descriptor.root = Some(entry.root.digest()?);
        // Capabilities that follow from the observation and the node id of a source no node
        // serves are not kept; markers such as a snapshot's retry key stay.
        (compact.descriptor.capabilities).retain(|name| !DERIVED.contains(&name.as_str()));
        compact.descriptor.origin_node_id = None;
        Ok(Some((compact, entry.root)))
    }

    /// The binding with the settings of `root` back in place; `None` when `root` is not the
    /// root the binding names.
    pub fn hydrate(
        source: &VersionSourceBinding,
        root: &SourceRoot,
    ) -> Result<Option<VersionSourceBinding>, ConversionError> {
        let Some(digest) = source.descriptor.root else {
            return Ok(Some(source.clone()));
        };
        if root.digest()? != digest || root.kind != source.descriptor.kind {
            return Ok(None);
        }
        let mut full = source.clone();
        let settings = root.public_config.iter();
        (full.descriptor.public_config).extend(settings.map(|(k, v)| (k.clone(), v.clone())));
        full.descriptor.namespace = root.namespace.clone();
        full.descriptor.root = None;
        Ok(Some(full))
    }

    /// The binding in the form a node stores, so a compact and a full binding of one source
    /// compare and hash alike.
    pub fn normalized(source: &VersionSourceBinding) -> VersionSourceBinding {
        match Self::compact(source) {
            Ok(Some((compact, _))) => compact,
            _ => source.clone(),
        }
    }

    /// Whether two bindings name the same source, whichever of them is stored compact.
    pub fn same_source(left: &VersionSourceBinding, right: &VersionSourceBinding) -> bool {
        Self::normalized(left) == Self::normalized(right)
    }
}

/// The row of one root of a set: set id, then the root digest.
pub fn root_key(set_id: Ulid, digest: &[u8; 32]) -> Vec<u8> {
    let mut key = set_id.to_bytes().to_vec();
    key.extend_from_slice(digest);
    key
}

/// A staging job a range's former coordinator hands over: its spec, the source root its
/// connector reads, and where the job stood before the range was fenced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandedImport {
    pub spec: StagingJobSpec,
    pub root: SourceRoot,
    pub resume: Option<StagingJobCheckpoint>,
    /// The connector's record when it holds no credentials, so the new coordinator can register
    /// it under the same id, as the import's fan-out does.
    pub shared: Option<SourceConnector>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repository::invenio::REFERENCE_RECORD;
    use crate::structs::execution::staging::{PortableSourceDescriptor, StagingStrategy};
    use std::collections::HashMap;

    fn source(kind: SourceConnectorKind, path: &str) -> VersionSourceBinding {
        VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind,
                public_config: HashMap::from([
                    ("endpoint".to_string(), "https://s3.example.org".to_string()),
                    ("bucket".to_string(), "bakrep-1".to_string()),
                ]),
                source_path: path.to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(Ulid::from_bytes([1; 16])),
            mirrors: Vec::new(),
        }
    }

    #[test]
    fn root_ignores_path() {
        // Every object of one source bucket shares one root; the connector id plays no part.
        let first = RootEntry::of(&source(SourceConnectorKind::S3, "a/1.fa")).unwrap();
        let second = RootEntry::of(&source(SourceConnectorKind::S3, "b/2.fa")).unwrap();
        assert_eq!(first.root.digest().unwrap(), second.root.digest().unwrap());
        let mut other = source(SourceConnectorKind::S3, "a/1.fa");
        other.descriptor.namespace = Some("login".to_string());
        let other = RootEntry::of(&other).unwrap();
        assert_ne!(first.root.digest().unwrap(), other.root.digest().unwrap());
        let encoded = first.root.to_bytes().unwrap();
        assert_eq!(SourceRoot::from_bytes(&encoded).unwrap(), first.root);
    }

    #[test]
    fn records_split_roots() {
        // Files of one Invenio record share a root; another record has its own root.
        let mut first = source(SourceConnectorKind::Invenio, "content");
        let config = &mut first.descriptor.public_config;
        config.insert(REFERENCE_RECORD.to_string(), "1".to_string());
        config.insert(REFERENCE_FILE.to_string(), "a.fa".to_string());
        let (mut sibling, mut other) = (first.clone(), first.clone());
        let config = &mut sibling.descriptor.public_config;
        config.insert(REFERENCE_FILE.to_string(), "b.fa".to_string());
        let config = &mut other.descriptor.public_config;
        config.insert(REFERENCE_RECORD.to_string(), "2".to_string());
        let (first, sibling, other) = (
            RootEntry::of(&first).unwrap(),
            RootEntry::of(&sibling).unwrap(),
            RootEntry::of(&other).unwrap(),
        );
        assert_eq!(first.root.digest().unwrap(), sibling.root.digest().unwrap());
        assert_ne!(first.root.digest().unwrap(), other.root.digest().unwrap());
        let (object, root) = (sibling.object_config, sibling.root.public_config);
        assert_eq!(object.get(REFERENCE_FILE).map(String::as_str), Some("b.fa"));
        assert_eq!(root.get(REFERENCE_RECORD).map(String::as_str), Some("1"));
        assert_eq!(root.get("bucket").map(String::as_str), Some("bakrep-1"));
    }

    #[test]
    fn native_sources_rootless() {
        assert_eq!(
            RootEntry::of(&source(SourceConnectorKind::ArunaNative, "k")),
            None
        );
        assert_eq!(
            RootEntry::of(&source(SourceConnectorKind::LocalDirectory, "k")),
            None
        );
    }
}
