//! Defines the storage backends a group may register and the secrets stored with them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::compute::SecretBytes;
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::node::vault::{VaultEntry, VaultPurpose};
use crate::structs::storage::cleanup::CleanupStrategy;
use crate::structs::storage::overflow::BucketLimits;
use crate::structs::storage::place::{PlaceState, StoragePlace};
use crate::types::GroupId;
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::str::FromStr;
use std::time::SystemTime;
use ulid::Ulid;

/// The closed set of tenant-registrable write backends. WebDAV is absent by
/// design: its opendal writer rejects the second chunk of a stream.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum GroupBackendKind {
    S3,
    Gcs,
    Azblob,
    Azdls,
    B2,
    /// A folder below an operator's import root on this node.
    Fs,
}

impl GroupBackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gcs",
            Self::Azblob => "azblob",
            Self::Azdls => "azdls",
            Self::B2 => "b2",
            Self::Fs => "fs",
        }
    }

    pub const ALL: [Self; 6] = [
        Self::S3,
        Self::Gcs,
        Self::Azblob,
        Self::Azdls,
        Self::B2,
        Self::Fs,
    ];

    /// The config key naming the tenant's own container; nothing is ever minted. A folder
    /// has none: Aruna keeps its own files in the reserved folders at its top.
    pub const fn container_key(self) -> Option<&'static str> {
        match self {
            Self::S3 | Self::Gcs | Self::B2 => Some("bucket"),
            Self::Azblob => Some("container"),
            Self::Azdls => Some("filesystem"),
            Self::Fs => None,
        }
    }
}

/// Where registration writes and removes its probe object.
pub const PROBE_PREFIX: &str = "_aruna_backend_probe";

/// Where the parts of an upload wait in a bucket of a storage without a fixed bucket.
pub const PARTS_PREFIX: &str = "_aruna_parts";

/// Public config key Aruna sets: the bucket of the default rule on a storage without a bucket.
pub const DEFAULT_BUCKET: &str = "default_bucket";

/// Public config key prefix Aruna sets per checked bucket: `created`, `found`, or
/// `deleting` while Aruna removes a bucket it created.
pub const BUCKET_STATE: &str = "bucket:";

/// Bucket state while Aruna removes a provider bucket it created; no new rule may use it.
pub const BUCKET_DELETING: &str = "deleting";

/// Public config key prefix Aruna sets per place at the provider: how far the realm confirmed it.
/// A storage with a fixed bucket has one place, without a name.
pub const PLACE_STATE: &str = "place:";

/// Public config key prefix Aruna sets per bucket that ever held the default rule; Aruna's
/// own files may still live there.
pub const LAYOUT_BUCKET: &str = "layout:";

/// Public config key Aruna sets from the group default: each new bucket gets its own provider
/// bucket, this template with `{bucket}` and `{group}` filled in.
pub const BUCKET_TEMPLATE: &str = "bucket_template";

/// Public config key Aruna sets from the group default: the number of files after which a new
/// bucket gets its next provider bucket.
pub const BUCKET_OBJECTS: &str = "bucket_max_objects";

/// Like [`BUCKET_OBJECTS`], for the bytes of the files.
pub const BUCKET_BYTES: &str = "bucket_max_bytes";

/// Public config key a tenant sets: `keep` or `delete_empty`, for the provider bucket of a
/// deleted bucket.
pub const BUCKET_DELETE: &str = "bucket_delete";

/// Object keys longer than this are refused by S3, GCS, Azure and B2.
pub const MAX_KEY_LEN: usize = 1024;

/// A folder below an import root: empty, or names each ended by `/`. No name is empty, `.`
/// or `..`, and none holds a backslash or a NUL byte.
pub fn plain_folder(folder: &str) -> bool {
    let Some(names) = folder.strip_suffix('/') else {
        return folder.is_empty();
    };
    names
        .split('/')
        .all(|name| !matches!(name, "" | "." | "..") && !name.contains(['\\', '\0']))
}

/// The bucket a path names on a storage without a bucket: its first folder.
pub fn path_bucket(path: &str) -> Option<&str> {
    path.split_once('/')
        .map(|(bucket, _)| bucket)
        .filter(|bucket| !bucket.is_empty())
}

/// The provider bucket of a new bucket: `template` with `{bucket}` and the lowercase `{group}`.
pub fn template_bucket(template: &str, bucket: &str, group: &str) -> String {
    template
        .replace("{bucket}", bucket)
        .replace("{group}", &group.to_lowercase())
}

/// S3 bucket naming: 3 to 63 lowercase letters, digits, dots and hyphens, starting and
/// ending with a letter or digit, without `..`.
pub fn valid_bucket(name: &str) -> bool {
    let edge = |byte: Option<&u8>| byte.is_some_and(|byte| byte.is_ascii_alphanumeric());
    (3..=63).contains(&name.len())
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'.' || byte == b'-'
        })
        && edge(name.as_bytes().first())
        && edge(name.as_bytes().last())
        && !name.contains("..")
}

/// Whether `key` lies where Aruna keeps its own objects: below one of `folders`, or below
/// a probe or parts folder at the top or right below a bucket.
pub fn reserved_path(folders: &[String], key: &str) -> bool {
    let below = |key: &str, folder: &str| {
        key.strip_prefix(folder)
            .is_some_and(|rest| rest.starts_with('/'))
    };
    let in_bucket = key.split_once('/').map_or("", |(_, rest)| rest);
    folders.iter().any(|folder| below(key, folder))
        || [PROBE_PREFIX, PARTS_PREFIX]
            .into_iter()
            .any(|own| below(key, own) || below(in_bucket, own))
}

impl fmt::Display for GroupBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GroupBackendKind {
    type Err = ConversionError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "s3" => Ok(Self::S3),
            "gcs" => Ok(Self::Gcs),
            "azblob" => Ok(Self::Azblob),
            "azdls" => Ok(Self::Azdls),
            "b2" => Ok(Self::B2),
            "fs" => Ok(Self::Fs),
            other => Err(ConversionError::FromStrError(format!(
                "unknown group backend kind `{other}`"
            ))),
        }
    }
}

/// A tenant-registered write backend on the group's own object store. Secrets
/// live in a separate record and are never part of this one.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GroupStorage {
    pub backend_id: Ulid,
    pub group_id: GroupId,
    pub name: String,
    pub kind: GroupBackendKind,
    #[serde(serialize_with = "crate::ordered::map")]
    pub public_config: HashMap<String, String>,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    pub created_by: UserId,
    /// Set while a deletion drains its writers: routing stops choosing the
    /// backend and every write that reads this record in its own transaction
    /// refuses or conflicts.
    pub disabled: bool,
    /// Tenant storage holds tenant data, so this defaults to `Retain`; the
    /// tenant opts into reclaim and no operator setting overrides it.
    pub cleanup: CleanupStrategy,
}

impl GroupStorage {
    /// Whether `key` lies where Aruna writes its own objects on this backend.
    pub fn is_reserved(&self, key: &str) -> bool {
        reserved_path(&self.reserved_folders(), key)
    }

    /// The tenant's own container, which also holds Aruna's own layout.
    pub fn container(&self) -> Option<&str> {
        let key = self.kind.container_key()?;
        self.public_config.get(key).map(String::as_str)
    }

    /// An S3 storage without a bucket: the first folder of each path names the bucket.
    pub fn splits(&self) -> bool {
        self.kind == GroupBackendKind::S3 && self.container().is_none()
    }

    /// The bucket of the default rule on a storage without a bucket.
    pub fn default_bucket(&self) -> Option<&str> {
        self.public_config.get(DEFAULT_BUCKET).map(String::as_str)
    }

    /// The template of the provider bucket each new bucket gets, on a storage without a bucket.
    pub fn bucket_template(&self) -> Option<String> {
        let template = self.public_config.get(BUCKET_TEMPLATE).cloned();
        template.filter(|_| self.splits())
    }

    /// The limits each new bucket gets for its provider buckets, on a storage without a bucket.
    pub fn bucket_limits(&self) -> Option<BucketLimits> {
        let limit = |key: &str| self.public_config.get(key)?.parse::<u64>().ok();
        let limits = BucketLimits {
            max_objects: limit(BUCKET_OBJECTS),
            max_bytes: limit(BUCKET_BYTES),
        };
        limits.checked().ok().filter(|_| self.splits())
    }

    /// Whether a deleted bucket also deletes its empty provider bucket, when Aruna created it.
    pub fn deletes_empty(&self, bucket: &str) -> bool {
        self.public_config.get(BUCKET_DELETE).map(String::as_str) == Some("delete_empty")
            && self.bucket_state(bucket) == Some("created")
    }

    /// The recorded state of a checked bucket.
    pub fn bucket_state(&self, bucket: &str) -> Option<&str> {
        let state = self.public_config.get(&format!("{BUCKET_STATE}{bucket}"));
        state.map(String::as_str)
    }

    /// The public config entries Aruna sets itself; a replaced record keeps them.
    pub fn managed_config(&self) -> impl Iterator<Item = (String, String)> + '_ {
        let named = [
            DEFAULT_BUCKET,
            BUCKET_TEMPLATE,
            BUCKET_OBJECTS,
            BUCKET_BYTES,
        ];
        self.public_config
            .iter()
            .filter(move |(key, _)| {
                named.contains(&key.as_str())
                    || key.starts_with(BUCKET_STATE)
                    || key.starts_with(LAYOUT_BUCKET)
                    || key.starts_with(PLACE_STATE)
            })
            .map(|(key, value)| (key.clone(), value.clone()))
    }

    /// Buckets checked for a rule, where Aruna may write and delete.
    pub fn checked_buckets(&self) -> impl Iterator<Item = &str> {
        self.public_config
            .keys()
            .filter_map(|key| key.strip_prefix(BUCKET_STATE))
    }

    /// Where this storage keeps files at the provider and how far that is confirmed, by the name
    /// of the bucket, empty for a fixed one. A local folder belongs to one server and has none.
    pub fn places(&self) -> BTreeMap<String, (StoragePlace, PlaceState)> {
        let setting = |key: &str| self.public_config.get(key).map_or("", String::as_str);
        let address = match (self.kind, setting("endpoint")) {
            (GroupBackendKind::Fs, _) => return BTreeMap::new(),
            (GroupBackendKind::Gcs, "") => "https://storage.googleapis.com",
            (_, address) => address.trim_end_matches('/'),
        };
        let folder = setting("root").split('/');
        let folder = folder.filter(|name| !matches!(*name, "" | "."));
        let place = |bucket: &str| StoragePlace {
            kind: self.kind,
            address: address.to_string(),
            account: setting("account_name").to_string(),
            bucket: self.container().unwrap_or(bucket).to_string(),
            folder: folder.clone().map(str::to_string).collect(),
        };
        let buckets = match self.splits() {
            true => {
                let new = self.public_config.keys();
                let new = new.filter_map(|key| key.strip_prefix(PLACE_STATE));
                self.checked_buckets().chain(new).collect()
            }
            false => vec![""],
        };
        let places = buckets.into_iter();
        places
            .map(|name| (name.to_string(), (place(name), self.place_state(name))))
            .collect()
    }

    /// How far the place of `bucket` is confirmed. One without an entry is older than this check.
    fn place_state(&self, bucket: &str) -> PlaceState {
        let entry = self.public_config.get(&format!("{PLACE_STATE}{bucket}"));
        let state = entry.and_then(|text| serde_json::from_str(text).ok());
        state.unwrap_or(PlaceState {
            kept: true,
            ..PlaceState::default()
        })
    }

    pub fn set_place(&mut self, bucket: &str, state: &PlaceState) {
        // An entry nobody can read counts as not confirmed.
        let text = serde_json::to_string(state).unwrap_or_default();
        let key = format!("{PLACE_STATE}{bucket}");
        self.public_config.insert(key, text);
    }

    /// Leaves `bucket` to others, as nothing here uses it any more.
    pub fn forget_place(&mut self, bucket: &str) {
        for prefix in [PLACE_STATE, BUCKET_STATE] {
            self.public_config.remove(&format!("{prefix}{bucket}"));
        }
    }

    /// Whether the file at `path` may be deleted for good at the provider; `None` when it stays
    /// there, as another connection has the place too, this one left it, or it is a computer's.
    pub fn may_delete(&self, path: &str) -> Option<bool> {
        let bucket = path_bucket(path).filter(|_| self.splits());
        if bucket.is_some_and(|bucket| !self.places().contains_key(bucket)) {
            return None;
        }
        let state = self.place_state(bucket.unwrap_or_default());
        let settled = state.confirmed() && state.taken.is_empty();
        let stays = state.device || state.met();
        (!stays).then_some(settled || self.kind == GroupBackendKind::Fs)
    }

    /// Why files are not deleted for good at the provider for now, in words for the group.
    pub fn place_notice(&self) -> Option<String> {
        let open = self.places().into_values().map(|(_, state)| state);
        let open: Vec<PlaceState> = open
            .filter(|state| state.device || !state.confirmed() || !state.taken.is_empty())
            .collect();
        let taken = open.iter().any(PlaceState::met);
        let device = open.iter().any(|state| state.device);
        let mut lost = self.places();
        lost.retain(|name, (_, state)| !name.is_empty() && state.met());
        let lost = lost.into_keys().map(|name| format!(" Bucket: {name}."));
        let nodes = open.iter().flat_map(|state| {
            let waiting = state.waiting.iter().flatten();
            waiting.chain(state.taken.keys())
        });
        let nodes: BTreeSet<String> = nodes.map(NodeId::to_string).collect();
        let nodes = match nodes.is_empty() {
            true => "all of them".to_string(),
            false => Vec::from_iter(nodes).join(", "),
        };
        Some(match (taken, self.disabled) {
            _ if open.is_empty() => return None,
            (true, true) => "This storage is switched off, because another connection in this \
                             realm uses the same folder at the provider. Please remove it."
                .to_string(),
            (true, false) => {
                "Another connection in this realm uses the same folder at the \
                              provider. Files here are not deleted for good at the provider until \
                              one of the two is removed."
                    .to_string()
                    + &String::from_iter(lost)
            }
            _ if device => "A personal computer deletes no files for good at the provider, as no \
                            server of the realm can ask it which folders it uses."
                .to_string(),
            (false, _) => format!(
                "Files are deleted for good at the provider only after every server of the realm \
                 has said that no other connection uses the same folder. Still missing: {nodes}."
            ),
        })
    }

    /// Buckets that hold or held the default rule, so Aruna's own files may live there.
    pub fn layout_buckets(&self) -> Vec<&str> {
        let former = self
            .public_config
            .keys()
            .filter_map(|key| key.strip_prefix(LAYOUT_BUCKET));
        let mut buckets: Vec<&str> = self.default_bucket().into_iter().chain(former).collect();
        buckets.sort_unstable();
        buckets.dedup();
        buckets
    }

    /// Where the parts of an upload wait: the default bucket, else the first checked bucket that
    /// is not being removed.
    pub fn parts_bucket(&self) -> Option<&str> {
        let checked = self.checked_buckets();
        self.default_bucket().or_else(|| {
            checked
                .filter(|bucket| self.bucket_state(bucket) != Some(BUCKET_DELETING))
                .min()
        })
    }

    /// Folders where Aruna keeps its own objects: the container, or on a storage without a
    /// bucket every bucket that held the default rule.
    pub fn reserved_folders(&self) -> Vec<String> {
        match self.container() {
            Some(container) => vec![container.to_string()],
            None => self
                .layout_buckets()
                .into_iter()
                .map(str::to_string)
                .collect(),
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct GroupStorageSecret {
    pub backend_id: Ulid,
    #[serde(serialize_with = "crate::ordered::map")]
    pub secret_config: HashMap<String, String>,
    pub updated_at: SystemTime,
}

/// Redacted on purpose: this record reaches effect and error formatting, and
/// its values are live credentials.
impl fmt::Debug for GroupStorageSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupStorageSecret")
            .field("backend_id", &self.backend_id)
            .field("keys", &self.secret_config.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl GroupStorageSecret {
    /// The node vault record that holds the secret of `backend_id`.
    pub fn vault_entry(backend_id: Ulid) -> VaultEntry {
        VaultEntry::new(VaultPurpose::GroupBackend, backend_id)
    }

    pub fn to_secret(&self) -> Result<SecretBytes, ConversionError> {
        Ok(SecretBytes::new(self.to_bytes()?))
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::{BTreeSet, GroupBackendKind, GroupStorage, GroupStorageSecret, PlaceState};
    use crate::structs::identity::realm::RealmId;
    use crate::structs::storage::cleanup::CleanupStrategy;
    use crate::structs::storage::overflow::BucketLimits;
    use crate::user::id::UserId;
    use std::collections::HashMap;
    use std::str::FromStr;
    use std::time::SystemTime;
    use ulid::Ulid;

    #[test]
    fn secret_stays_separate() {
        // The public record must never carry credential material.
        let backend_id = Ulid::from_bytes([1u8; 16]);
        let record = GroupStorage {
            backend_id,
            group_id: Ulid::from_bytes([2u8; 16]),
            name: "tenant-s3".to_string(),
            kind: GroupBackendKind::S3,
            public_config: HashMap::from([("bucket".to_string(), "data".to_string())]),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::local(Ulid::from_bytes([3u8; 16]), RealmId([4u8; 32])),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        };
        let secret = GroupStorageSecret {
            backend_id,
            secret_config: HashMap::from([(
                "secret_access_key".to_string(),
                "super-secret".to_string(),
            )]),
            updated_at: SystemTime::UNIX_EPOCH,
        };

        let public_bytes = record.to_bytes().unwrap();

        assert!(
            !public_bytes
                .windows("super-secret".len())
                .any(|window| window == b"super-secret")
        );
        assert_eq!(GroupStorage::from_bytes(&public_bytes).unwrap(), record);
        assert_eq!(
            GroupStorageSecret::from_bytes(&secret.to_bytes().unwrap()).unwrap(),
            secret
        );
    }

    #[test]
    fn debug_hides_secrets() {
        let secret = GroupStorageSecret {
            backend_id: Ulid::from_bytes([1u8; 16]),
            secret_config: HashMap::from([("account_key".to_string(), "hunter2".to_string())]),
            updated_at: SystemTime::UNIX_EPOCH,
        };

        let rendered = format!("{secret:?}");

        assert!(!rendered.contains("hunter2"));
        assert!(rendered.contains("account_key"));
    }

    #[test]
    fn parses_known_kinds() {
        for kind in GroupBackendKind::ALL {
            assert_eq!(GroupBackendKind::from_str(kind.as_str()).unwrap(), kind);
        }
        assert!(GroupBackendKind::from_str("webdav").is_err());
    }

    #[test]
    fn reserves_own_namespace() {
        let record = GroupStorage {
            backend_id: Ulid::from_bytes([1u8; 16]),
            group_id: Ulid::from_bytes([2u8; 16]),
            name: "tenant-az".to_string(),
            kind: GroupBackendKind::Azblob,
            public_config: HashMap::from([("container".to_string(), "data".to_string())]),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        };
        assert!(record.is_reserved("data/bucket/key_01"));
        assert!(record.is_reserved("_aruna_backend_probe/01"));
        assert!(!record.is_reserved("database/a.csv"));
        assert!(!record.is_reserved("raw/data/a.csv"));
    }

    #[test]
    fn reserves_default_bucket() {
        let mut record = GroupStorage {
            backend_id: Ulid::from_bytes([1u8; 16]),
            group_id: Ulid::from_bytes([2u8; 16]),
            name: "lab".to_string(),
            kind: GroupBackendKind::S3,
            public_config: HashMap::from([("endpoint".to_string(), "https://s3".to_string())]),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        };
        assert!(record.splits());
        assert!(!record.is_reserved("lab-default/a.csv"));
        record
            .public_config
            .insert(super::DEFAULT_BUCKET.to_string(), "lab-default".to_string());
        assert!(record.is_reserved("lab-default/a.csv"));
        assert!(!record.is_reserved("lab-raw/a.csv"));
        // A former default bucket and the parts folder of a checked bucket stay Aruna's.
        record
            .public_config
            .insert("layout:lab-old".to_string(), "true".to_string());
        record
            .public_config
            .insert("bucket:lab-raw".to_string(), "found".to_string());
        assert!(record.is_reserved("lab-old/a.csv"));
        assert!(record.is_reserved("lab-raw/_aruna_parts/01/00001_01"));
        // Users keep their own `_parts` folder; Aruna's folders count in any bucket.
        assert!(!record.is_reserved("lab-raw/_parts/a.csv"));
        assert!(record.is_reserved("lab-new/_aruna_backend_probe/01"));
        assert_eq!(record.parts_bucket(), Some("lab-default"));
        // Without a default bucket no part goes to one that is being removed.
        let mut split = record.clone();
        split.public_config.remove(super::DEFAULT_BUCKET);
        let leaving = super::BUCKET_DELETING.to_string();
        split
            .public_config
            .insert("bucket:lab-a".to_string(), leaving);
        assert_eq!(split.parts_bucket(), Some("lab-raw"));
        record
            .public_config
            .insert("bucket".to_string(), "fixed".to_string());
        assert!(!record.splits());
    }

    #[test]
    fn reads_bucket_limits() {
        let config = [("bucket_max_objects", "10"), ("bucket_max_bytes", "2048")];
        let mut record = GroupStorage {
            backend_id: Ulid::from_bytes([1u8; 16]),
            group_id: Ulid::from_bytes([2u8; 16]),
            name: "lab".to_string(),
            kind: GroupBackendKind::S3,
            public_config: HashMap::from([("endpoint".to_string(), "https://s3".to_string())]),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        };
        assert_eq!(record.bucket_limits(), None);
        let set = config.map(|(key, value)| (key.to_string(), value.to_string()));
        record.public_config.extend(set.clone());
        let limits = BucketLimits {
            max_objects: Some(10),
            max_bytes: Some(2048),
        };
        assert_eq!(record.bucket_limits(), Some(limits));
        // A replaced record keeps both limits, and only what Aruna set.
        assert_eq!(
            record.managed_config().collect::<HashMap<_, _>>(),
            HashMap::from(set)
        );
        // One limit is enough.
        record.public_config.remove("bucket_max_bytes");
        let objects = record.bucket_limits().map(|limits| limits.max_objects);
        assert_eq!(objects, Some(Some(10)));
        // A storage with a fixed bucket cannot open more.
        record
            .public_config
            .insert("bucket".to_string(), "fixed".to_string());
        assert_eq!(record.bucket_limits(), None);
    }

    #[test]
    fn checks_plain_folders() {
        for folder in ["", "raw/", "raw/2026/", "a b/c.d/"] {
            assert!(super::plain_folder(folder), "{folder}");
        }
        for folder in ["raw", "/raw/", "raw//", "./", "raw/../", "a\\b/", "/"] {
            assert!(!super::plain_folder(folder), "{folder}");
        }
    }

    #[test]
    fn checks_bucket_names() {
        for name in ["abc", "aruna-lab-default", "a.b-1", &"a".repeat(63)] {
            assert!(super::valid_bucket(name), "{name}");
        }
        for name in [
            "ab",
            "Lab",
            "-lab",
            "lab-",
            "a..b",
            "a_b",
            "a/b",
            &"a".repeat(64),
        ] {
            assert!(!super::valid_bucket(name), "{name}");
        }
    }

    fn storage(kind: GroupBackendKind, settings: &[(&str, &str)]) -> GroupStorage {
        let settings = settings.iter();
        GroupStorage {
            backend_id: Ulid::from_bytes([1u8; 16]),
            group_id: Ulid::from_bytes([2u8; 16]),
            name: "lab".to_string(),
            kind,
            public_config: settings
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        }
    }

    #[test]
    fn compares_whole_folders() {
        let place = |kind, settings: &[(&str, &str)]| {
            storage(kind, settings)
                .places()
                .remove("")
                .map(|(place, _)| place)
        };
        let s3 = |address, bucket, root| {
            let settings = [("endpoint", address), ("bucket", bucket), ("root", root)];
            place(GroupBackendKind::S3, &settings).unwrap()
        };
        let own = s3("https://a.example", "lab", "/raw/2026/");
        for (root, overlaps) in [
            ("raw//2026", true),
            ("raw", true),
            ("raw/2026/may", true),
            ("", true),
            ("raw/20260", false),
            ("raw/202", false),
            ("other", false),
        ] {
            let other = s3("https://a.example/", "lab", root);
            assert_eq!(own.overlaps(&other), overlaps, "{root}");
            assert_eq!(other.overlaps(&own), overlaps, "{root}");
        }
        assert!(!own.overlaps(&s3("https://b.example", "lab", "raw/2026")));
        assert!(!own.overlaps(&s3("https://a.example", "lab-2", "raw/2026")));
        // One address holds the containers of several accounts.
        let azure = |account| {
            let address = ("endpoint", "https://azure.example");
            let settings = [address, ("container", "lab"), ("account_name", account)];
            place(GroupBackendKind::Azblob, &settings).unwrap()
        };
        assert!(azure("one").overlaps(&azure("one")) && !azure("one").overlaps(&azure("two")));
        // Google's own address needs no setting.
        let google = place(GroupBackendKind::Gcs, &[("bucket", "lab")]).unwrap();
        let named = [
            ("endpoint", "https://storage.googleapis.com"),
            ("bucket", "lab"),
        ];
        assert!(google.overlaps(&place(GroupBackendKind::Gcs, &named).unwrap()));
        // A folder of this server has no place in the realm and deletes as before.
        let folder = storage(GroupBackendKind::Fs, &[("root", "lab")]);
        assert!(folder.places().is_empty() && folder.place_notice().is_none());
        assert_eq!(folder.may_delete("raw/a.csv"), Some(true));
    }

    #[test]
    fn confirms_each_bucket() {
        let settings = [
            ("endpoint", "https://a.example"),
            ("bucket:lab-raw", "found"),
            ("bucket:lab-new", "created"),
            ("place:lab-new", "not readable"),
        ];
        let mut record = storage(GroupBackendKind::S3, &settings);
        // Without an entry, or with one nobody can read, nothing is confirmed.
        for path in ["lab-raw/a.csv", "lab-new/a.csv"] {
            assert_eq!(record.may_delete(path), Some(false), "{path}");
        }
        // A bucket that nothing uses here belongs to others.
        assert_eq!(record.may_delete("lab-left/a.csv"), None);
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let taken = PlaceState {
            taken: [(node, true)].into(),
            waiting: Some(BTreeSet::new()),
            ..PlaceState::default()
        };
        record.set_place("lab-raw", &taken);
        let notice = record.place_notice().unwrap();
        assert!(notice.contains("Bucket: lab-raw.") && !notice.contains("lab-new"));
        assert_eq!(record.may_delete("lab-raw/a.csv"), None);
        let confirmed = PlaceState {
            waiting: Some(BTreeSet::new()),
            ..PlaceState::default()
        };
        record.set_place("lab-raw", &confirmed);
        assert_eq!(record.may_delete("lab-raw/a.csv"), Some(true));
        assert_eq!(record.may_delete("lab-new/a.csv"), Some(false));
        assert!(record.place_notice().is_some());
        record.set_place("lab-new", &confirmed);
        assert_eq!(record.place_notice(), None);
        // A change of the credentials keeps what the servers answered.
        assert_eq!(record.managed_config().count(), 4);
    }
}
