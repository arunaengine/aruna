//! Table buckets: their registration row, the key layout of namespaces, tables and releases, and
//! which kind of write each key of a table bucket may take.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::{Deserialize, Serialize};

use crate::errors::ConversionError;
use crate::types::GroupId;
use crate::user::id::UserId;

pub const TABLES_PREFIX: &str = "_tables/";
pub const RELEASES_PREFIX: &str = "_releases/";
const NAMESPACE_FILE: &str = "_namespace.json";
const POINTER_FILE: &str = "pointer.json";
const RELEASE_SUFFIX: &str = ".rocrate.json";

/// The row that makes a bucket a table bucket, bound to the bucket incarnation it was created
/// with, so a later ordinary bucket of the name is never one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableBucket {
    pub incarnation: u128,
    pub created_at_ms: u64,
    pub created_by: UserId,
}

impl TableBucket {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// The registration key of `bucket`.
pub fn bucket_key(bucket: &str) -> Vec<u8> {
    bucket.as_bytes().to_vec()
}

/// The group index row of a table bucket: the group's id, then the bucket name.
pub fn group_key(group_id: GroupId, bucket: &str) -> Vec<u8> {
    let mut key = group_id.to_bytes().to_vec();
    key.extend_from_slice(bucket.as_bytes());
    key
}

/// The bucket name of a group index row key.
pub fn group_bucket(key: &[u8]) -> Option<&str> {
    std::str::from_utf8(key.get(16..)?).ok()
}

/// The create marker of a namespace: a write-conflict fence between creating a table in it and
/// deleting it. Bucket names hold no zero byte, so one bucket's markers never meet another's.
pub fn namespace_marker(bucket: &str, namespace: &str) -> Vec<u8> {
    let mut key = bucket_prefix(bucket);
    key.extend_from_slice(namespace.as_bytes());
    key
}

/// The prefix of every marker and retirement row of `bucket`.
pub fn bucket_prefix(bucket: &str) -> Vec<u8> {
    let mut key = bucket.as_bytes().to_vec();
    key.push(0);
    key
}

/// Namespace and table names: lowercase letters, digits and underscores, as in S3 Tables.
pub fn valid_name(name: &str) -> bool {
    (1..=255).contains(&name.len())
        && (name.bytes())
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// The prefix of every retirement row of `namespace.table` in `bucket`.
pub fn table_prefix(bucket: &str, namespace: &str, table: &str) -> Vec<u8> {
    let mut row = bucket_prefix(bucket);
    for name in [namespace, table] {
        row.extend_from_slice(name.as_bytes());
        row.push(0);
    }
    row
}

/// The ledger row of one retirement in `bucket`: by table, then by the time it was retired, so
/// its grace runs from the replacement or drop, never from the retired file's upload.
pub fn retirement_key(
    (bucket, namespace, table): (&str, &str, &str),
    retired_at_ms: u64,
    entry_id: [u8; 16],
) -> Vec<u8> {
    let mut row = table_prefix(bucket, namespace, table);
    row.extend_from_slice(&retired_at_ms.to_be_bytes());
    row.push(0);
    row.extend_from_slice(&entry_id);
    row
}

/// The namespace and table a retirement row key of `bucket` names.
pub fn retired_table<'k>(bucket: &str, key: &'k [u8]) -> Option<(&'k str, &'k str)> {
    let rest = key.strip_prefix(bucket_prefix(bucket).as_slice())?;
    let mut parts = rest.splitn(3, |byte| *byte == 0);
    let namespace = std::str::from_utf8(parts.next()?).ok()?;
    let table = std::str::from_utf8(parts.next()?).ok()?;
    parts.next()?;
    Some((namespace, table))
}

/// What a retirement gave up.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetiredKind {
    /// A commit replaced the metadata file, and possibly expired snapshots.
    ReplacedMetadata,
    /// A drop gave up the whole table incarnation.
    DroppedTable,
}

/// One retirement: a later collection keeps what it reaches for the grace window from
/// `retired_at_ms`, then removes its unreferenced files and the entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetirementEntry {
    pub kind: RetiredKind,
    pub namespace: String,
    pub table: String,
    pub table_uuid: String,
    pub metadata_location: String,
    pub removed_manifest_lists: Vec<String>,
    pub retired_at_ms: u64,
}

impl RetirementEntry {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// A stored row: the entry, followed by the id of the version it committed with.
    pub fn from_row(bytes: &[u8]) -> Result<Self, ConversionError> {
        let end = bytes.len().checked_sub(16);
        let end = end.ok_or_else(|| ConversionError::InvalidLength("retirement".into()))?;
        Ok(postcard::from_bytes(&bytes[..end])?)
    }

    pub fn key(&self, bucket: &str, entry_id: [u8; 16]) -> Vec<u8> {
        let table = (bucket, self.namespace.as_str(), self.table.as_str());
        retirement_key(table, self.retired_at_ms, entry_id)
    }
}

/// The manifest lists of metadata `before` that `after` no longer names: the snapshots a commit
/// expired. Metadata that does not parse fails, so no expiry goes unrecorded.
pub fn removed_lists(before: &str, after: &str) -> Result<Vec<String>, ConversionError> {
    let lists = |json: &str| -> Result<std::collections::BTreeSet<String>, ConversionError> {
        let document: serde_json::Value = serde_json::from_str(json)?;
        let snapshots = document["snapshots"].as_array().into_iter().flatten();
        let lists = snapshots.filter_map(|snapshot| snapshot["manifest-list"].as_str());
        Ok(lists.map(str::to_string).collect())
    };
    Ok(lists(before)?.difference(&lists(after)?).cloned().collect())
}

pub fn namespace_key(namespace: &str) -> String {
    format!("{TABLES_PREFIX}{namespace}/{NAMESPACE_FILE}")
}

pub fn pointer_key(namespace: &str, table: &str) -> String {
    format!("{TABLES_PREFIX}{namespace}/{table}/{POINTER_FILE}")
}

/// The key prefix every file of one table incarnation lives under.
pub fn table_root(namespace: &str, table: &str, table_uuid: &str) -> String {
    format!("{TABLES_PREFIX}{namespace}/{table}/{table_uuid}/")
}

/// The server-chosen key of a table release crate.
pub fn release_key(namespace: &str, table: &str, label: &str) -> String {
    format!("{RELEASES_PREFIX}{namespace}/{table}/{label}{RELEASE_SUFFIX}")
}

/// What a write to one key of a table bucket is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    /// An immutable data, delete, manifest or metadata file of one table incarnation.
    TableFile,
    /// A namespace marker or a table pointer, written only by the catalog.
    Catalog,
    /// A release crate, written only by the release route.
    Release,
}

/// The kind of `key`, `None` for any key outside the table layout.
pub fn key_kind(key: &str) -> Option<KeyKind> {
    if let Some(rest) = key.strip_prefix(RELEASES_PREFIX) {
        let parts: Vec<&str> = rest.split('/').collect();
        let [namespace, table, file] = parts.as_slice() else {
            return None;
        };
        let label = file.strip_suffix(RELEASE_SUFFIX)?;
        let named = valid_name(namespace) && valid_name(table) && !label.is_empty();
        return named.then_some(KeyKind::Release);
    }
    let rest = key.strip_prefix(TABLES_PREFIX)?;
    let parts: Vec<&str> = rest.split('/').collect();
    match parts.as_slice() {
        [namespace, file] if *file == NAMESPACE_FILE && valid_name(namespace) => {
            Some(KeyKind::Catalog)
        }
        [namespace, table, file]
            if *file == POINTER_FILE && valid_name(namespace) && valid_name(table) =>
        {
            Some(KeyKind::Catalog)
        }
        [namespace, table, table_uuid, area, rest @ ..]
            if valid_name(namespace)
                && valid_name(table)
                && uuid_like(table_uuid)
                && (*area == "data" || *area == "metadata")
                && !rest.is_empty()
                && rest
                    .iter()
                    .all(|part| !part.is_empty() && *part != "." && *part != "..") =>
        {
            Some(KeyKind::TableFile)
        }
        _ => None,
    }
}

/// The one kind of change a write to a table bucket was admitted as.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TableClass {
    /// A create-only table file under `<table_uuid>/(data|metadata)/`.
    DataOrMetadata,
    /// A namespace marker, pointer or metadata file written by the catalog.
    CatalogControl,
    /// The server-chosen release crate of a table.
    TableRelease,
    /// An explicit-version delete of a release crate.
    ReleaseDelete,
    /// Collection of unreferenced versions and the teardown of an empty bucket.
    Teardown,
}

/// A write admitted on a table bucket: its class and the bucket incarnation it was admitted on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableWrite {
    pub class: TableClass,
    pub incarnation: u128,
}

/// Whether a write that read `row` as the bucket's registration may change `key`: an ordinary
/// bucket takes unclassed writes and purges, a table bucket only its incarnation's classes.
pub fn table_allows(row: Option<&TableBucket>, write: Option<&TableWrite>, key: &str) -> bool {
    let (row, write) = match (row, write) {
        (None, None) => return true,
        (None, Some(write)) => return write.class == TableClass::Teardown,
        (Some(row), Some(write)) => (row, write),
        (Some(_), None) => return false,
    };
    let kind = key_kind(key);
    let fits = match write.class {
        TableClass::DataOrMetadata => kind == Some(KeyKind::TableFile),
        TableClass::CatalogControl => kind.is_some_and(|kind| kind != KeyKind::Release),
        TableClass::TableRelease | TableClass::ReleaseDelete => kind == Some(KeyKind::Release),
        TableClass::Teardown => true,
    };
    fits && row.incarnation == write.incarnation
}

fn uuid_like(text: &str) -> bool {
    text.len() == 36 && (text.bytes()).all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
}

/// The current table of a name: the metadata file it points at, written by catalog commits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePointer {
    pub table_uuid: String,
    pub format_version: u8,
    pub sequence_number: i64,
    pub metadata_location: String,
    pub updated_at_ms: u64,
}

impl TablePointer {
    pub fn to_json(&self) -> Result<Vec<u8>, ConversionError> {
        serde_json::to_vec(self).map_err(|error| ConversionError::FromStrError(error.to_string()))
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, ConversionError> {
        serde_json::from_slice(bytes)
            .map_err(|error| ConversionError::FromStrError(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "0198a5b2-7c1e-7000-8000-000000000001";

    #[test]
    fn keys_have_kinds() {
        let file = format!("_tables/ns/events/{UUID}/data/part-0.parquet");
        let metadata = format!("_tables/ns/events/{UUID}/metadata/00001-x.metadata.json");
        let cases = [
            (namespace_key("ns"), Some(KeyKind::Catalog)),
            (pointer_key("ns", "events"), Some(KeyKind::Catalog)),
            (file, Some(KeyKind::TableFile)),
            (metadata, Some(KeyKind::TableFile)),
            (release_key("ns", "events", "v1"), Some(KeyKind::Release)),
            (format!("_tables/ns/events/{UUID}/other/x"), None),
            (
                format!("_tables/ns/events/{UUID}/data/../pointer.json"),
                None,
            ),
            ("_tables/NS/_namespace.json".to_string(), None),
            ("_releases/ns/events/v1.json".to_string(), None),
            ("loose.csv".to_string(), None),
        ];
        for (key, kind) in cases {
            assert_eq!(key_kind(&key), kind, "{key}");
        }
    }

    #[test]
    fn writes_need_classes() {
        let row = TableBucket {
            incarnation: 4,
            created_at_ms: 0,
            created_by: UserId::nil(crate::structs::identity::realm::RealmId::from_bytes(
                [1; 32],
            )),
        };
        let file = format!("_tables/ns/events/{UUID}/data/part-0.parquet");
        let write = |class| TableWrite {
            class,
            incarnation: 4,
        };
        assert!(table_allows(None, None, "loose.csv"));
        assert!(!table_allows(Some(&row), None, &file));
        assert!(!table_allows(
            None,
            Some(&write(TableClass::DataOrMetadata)),
            &file
        ));
        assert!(table_allows(
            None,
            Some(&write(TableClass::Teardown)),
            &file
        ));
        assert!(table_allows(
            Some(&row),
            Some(&write(TableClass::DataOrMetadata)),
            &file
        ));
        let pointer = pointer_key("ns", "events");
        assert!(!table_allows(
            Some(&row),
            Some(&write(TableClass::DataOrMetadata)),
            &pointer
        ));
        assert!(table_allows(
            Some(&row),
            Some(&write(TableClass::CatalogControl)),
            &pointer
        ));
        let release = release_key("ns", "events", "v1");
        assert!(!table_allows(
            Some(&row),
            Some(&write(TableClass::CatalogControl)),
            &release
        ));
        assert!(table_allows(
            Some(&row),
            Some(&write(TableClass::ReleaseDelete)),
            &release
        ));
        let stale = TableWrite {
            class: TableClass::Teardown,
            incarnation: 3,
        };
        assert!(!table_allows(Some(&row), Some(&stale), &file));
    }

    #[test]
    fn retirements_round_trip() {
        let entry = RetirementEntry {
            kind: RetiredKind::ReplacedMetadata,
            namespace: "ns".to_string(),
            table: "events".to_string(),
            table_uuid: UUID.to_string(),
            metadata_location: "s3://tables/m.json".to_string(),
            removed_manifest_lists: Vec::new(),
            retired_at_ms: 7,
        };
        let row = [entry.to_bytes().unwrap(), vec![9; 16]].concat();
        assert_eq!(RetirementEntry::from_row(&row).unwrap(), entry);
        // A row shorter than its version suffix is unreadable, never read as a bare entry.
        assert!(RetirementEntry::from_row(&row[..10]).is_err());
        let key = entry.key("tables", [1; 16]);
        assert!(key.starts_with(&table_prefix("tables", "ns", "events")));
        assert!(!key.starts_with(&table_prefix("tables", "ns", "event")));
        assert_eq!(retired_table("tables", &key), Some(("ns", "events")));
        assert!(
            entry.key("tables", [1; 16])
                < RetirementEntry {
                    retired_at_ms: 8,
                    ..entry.clone()
                }
                .key("tables", [0; 16])
        );
    }

    #[test]
    fn expired_lists_found() {
        let before = r#"{"snapshots":[{"manifest-list":"a"},{"manifest-list":"b"}]}"#;
        let after = r#"{"snapshots":[{"manifest-list":"b"}]}"#;
        assert_eq!(removed_lists(before, after).unwrap(), ["a"]);
        assert!(removed_lists("not json", after).is_err());
    }

    #[test]
    fn markers_stay_apart() {
        assert!(namespace_marker("tables", "ns").starts_with(&bucket_prefix("tables")));
        assert!(!namespace_marker("tables2", "ns").starts_with(&bucket_prefix("tables")));
        let row = group_key(ulid::Ulid(7), "tables");
        assert_eq!(group_bucket(&row), Some("tables"));
        assert!(valid_name("sensor_2026") && !valid_name("Sensor") && !valid_name(""));
    }
}
