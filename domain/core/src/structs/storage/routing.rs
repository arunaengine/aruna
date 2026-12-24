//! Defines storage classes and routing rules, and selects the backend a write is stored on.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::structs::storage::backend_import::BackendImport;
use crate::structs::storage::blob::{BackendRef, ResolvedBackend};
use crate::structs::storage::cleanup::CleanupStrategy;
use crate::structs::storage::discovery::{DiscoveryRule, storage_path};
use crate::structs::storage::format::Compression;
use crate::structs::storage::group_backend::reserved_path;
use crate::structs::storage::overflow::{BucketLimits, BucketOverflow};
use crate::types::GroupId;
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;
use thiserror::Error;
use ulid::Ulid;

/// Upper bound of a storage class identifier. The same vocabulary names node
/// backend classes, routing targets and derived node labels.
pub const CLASS_MAX_LEN: usize = 32;

#[derive(Debug, Clone, Eq, PartialEq, Error)]
pub enum RoutingError {
    #[error("backend {0} is not registered on this node")]
    UnknownBackend(BackendRef),
    #[error("backend {0} has reached its quota")]
    BackendFull(BackendRef),
    #[error("group-defined storage backends are disabled on this node")]
    GroupEgressDisabled,
    #[error("duplicate routing rule for prefix `{0}`")]
    DuplicateRule(String),
    #[error("invalid storage class `{0}`")]
    InvalidClass(String),
    #[error("routing rules may not name an operator backend")]
    OperatorBackendTarget,
    #[error("storage backend {0} is not registered for this group")]
    ForeignBackend(Ulid),
    #[error("storage backend {0} is a local folder, which serves backend imports only")]
    FolderTarget(Ulid),
    #[error(
        "routing rules `{first}` and `{second}` are equally specific and both match the same writes"
    )]
    AmbiguousRules { first: String, second: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RoutingTarget {
    Backend(BackendRef),
    Class(String),
}

/// Who authored a rule. Operator rules reach every class in the node's table;
/// tenant rules only reach the classes the operator opened to them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuleSource {
    Tenant,
    Operator,
}

/// A rule scoped to one bucket. `key_prefix` is a literal S3 key prefix, or the
/// whole key when `exact`; an empty non-exact prefix is the bucket default.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StorageRoutingRule {
    pub key_prefix: String,
    pub exact: bool,
    pub target: RoutingTarget,
}

/// Group-wide default target, one record per group.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GroupStorageRouting {
    pub group_id: GroupId,
    pub default_target: Option<RoutingTarget>,
    pub updated_at: SystemTime,
    pub updated_by: UserId,
}

impl GroupStorageRouting {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// One group's routing inputs: its default target and the ids of the backends
/// it registered. Loaded together so a `Group` target always has a catalog
/// entry to resolve against, and only ever for the group that owns them.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GroupRoutingInputs {
    pub default_target: Option<RoutingTarget>,
    pub backend_ids: BTreeSet<Ulid>,
    /// The ids of the group's local folder backends, which only import rules may route to.
    pub folder_ids: BTreeSet<Ulid>,
    /// The group's backend import rules on this node.
    pub imports: Vec<BackendImport>,
    /// The folders Aruna keeps its own objects in on each enabled group backend.
    pub containers: BTreeMap<Ulid, Vec<String>>,
    /// The two-way mapping rules of each import rule, by import id.
    pub mappings: BTreeMap<Ulid, Vec<DiscoveryRule>>,
    /// The limits and the open rule of each bucket with several provider buckets or limits.
    pub overflows: BTreeMap<String, BucketOverflow>,
}

/// Why a write to a bucket linked whole to a provider bucket is refused.
pub const UNMAPPED_KEY: &str =
    "This key cannot be stored 1:1 in the provider bucket, like a key that ends in `/`.";

/// Where a write under a backend import rule is stored instead of Aruna's own layout.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlainTarget {
    pub import_id: Ulid,
    pub backend: BackendRef,
    pub path: String,
    /// The rule's pattern has no `{id}`, so the write replaces the file at `path`.
    pub same_name: bool,
    /// `path` lies in the folder the rule imports from, so its importer must skip it.
    pub listed: bool,
    /// Other rules of the group that read `path`; their record of it makes it theirs.
    pub shared: Vec<Ulid>,
    /// A mapping rule gave the path, so another key's file may hold it without a record.
    pub mapped: bool,
    /// The limits of the rule's provider bucket; a write under limits is counted.
    pub limits: Option<BucketLimits>,
}

/// Operator-authored all-groups rule from the node's backends file. An unset
/// field matches everything; set fields all have to match.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeRoutingRule {
    pub group: Option<GroupId>,
    pub bucket: Option<String>,
    pub key_prefix: Option<String>,
    pub target: RoutingTarget,
}

impl NodeRoutingRule {
    fn matches(&self, group: GroupId, bucket: &str, key: &str) -> bool {
        self.group.is_none_or(|scope| scope == group)
            && self.bucket.as_deref().is_none_or(|scope| scope == bucket)
            && self
                .key_prefix
                .as_deref()
                .is_none_or(|prefix| key.starts_with(prefix))
    }

    fn specificity(&self) -> (usize, usize) {
        let fields = usize::from(self.group.is_some())
            + usize::from(self.bucket.is_some())
            + usize::from(self.key_prefix.is_some());
        (fields, self.key_prefix.as_ref().map_or(0, String::len))
    }

    /// Whether some write matches both rules. An unset field matches every
    /// value, and two key prefixes overlap only when one contains the other.
    fn overlaps(&self, other: &Self) -> bool {
        let scope = |left: &Option<String>, right: &Option<String>| match (left, right) {
            (Some(left), Some(right)) => left == right,
            _ => true,
        };
        let groups = match (self.group, other.group) {
            (Some(left), Some(right)) => left == right,
            _ => true,
        };
        let prefixes = match (&self.key_prefix, &other.key_prefix) {
            (Some(left), Some(right)) => left.starts_with(right) || right.starts_with(left),
            _ => true,
        };
        groups && scope(&self.bucket, &other.bucket) && prefixes
    }

    /// The rule's scope, for an operator who has to find it in the file.
    fn scope_label(&self) -> String {
        let mut parts = Vec::new();
        if let Some(group) = self.group {
            parts.push(format!("group={group}"));
        }
        if let Some(bucket) = &self.bucket {
            parts.push(format!("bucket={bucket}"));
        }
        if let Some(prefix) = &self.key_prefix {
            parts.push(format!("key_prefix={prefix}"));
        }
        if parts.is_empty() {
            return "all writes".to_string();
        }
        parts.join(", ")
    }
}

/// The node's registered backends and the group's own backend ids, without any
/// credentials, so an operation can turn a class into a concrete backend.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendCatalog {
    backends: BTreeMap<String, CatalogEntry>,
    default_name: String,
    group_backends: BTreeSet<Ulid>,
    serve_group_backends: bool,
}

impl BackendCatalog {
    pub fn new(default_name: impl Into<String>) -> Self {
        Self {
            backends: BTreeMap::new(),
            default_name: default_name.into(),
            group_backends: BTreeSet::new(),
            serve_group_backends: true,
        }
    }

    pub fn with_backend(mut self, name: impl Into<String>, class: Option<String>) -> Self {
        self.backends.insert(
            name.into(),
            CatalogEntry {
                class,
                allow_tenants: true,
                cleanup: CleanupStrategy::node_default(),
                quota_bytes: None,
                full: false,
                retired: false,
            },
        );
        self
    }

    /// Records what the operator's file says about an already-added backend.
    pub fn with_cleanup(mut self, name: &str, cleanup: CleanupStrategy) -> Self {
        if let Some(entry) = self.backends.get_mut(name) {
            entry.cleanup = cleanup;
        }
        self
    }

    pub fn with_quota(mut self, name: &str, quota_bytes: Option<u64>) -> Self {
        if let Some(entry) = self.backends.get_mut(name) {
            entry.quota_bytes = quota_bytes;
        }
        self
    }

    /// A backend the operator's file no longer names while stored files still do: its bytes
    /// stay readable, but no write resolves to it, cleanup waits and it adds no capacity.
    pub fn with_retired(self, name: &str) -> Self {
        let mut catalog = self.with_reserved(name, None);
        if let Some(entry) = catalog.backends.get_mut(name) {
            entry.retired = true;
        }
        catalog
    }

    /// The strategy a node backend's unreferenced bytes follow. An unknown or retired
    /// name answers `None`, and the sweep keeps its queue rows.
    pub fn cleanup_of(&self, name: &str) -> Option<CleanupStrategy> {
        let entry = self.backends.get(name).filter(|entry| !entry.retired);
        entry.map(|entry| entry.cleanup)
    }

    /// The bytes the node's backends may store together: the sum of their quotas, `None` while
    /// a backend has no quota.
    pub fn capacity(&self) -> Option<u64> {
        let quotas = (self.backends.values())
            .filter(|entry| !entry.retired)
            .map(|entry| entry.quota_bytes);
        quotas.sum::<Option<u64>>().filter(|capacity| *capacity > 0)
    }

    /// Backends the operator capped, for the caller that reads their usage.
    pub fn quotas(&self) -> Vec<(String, u64)> {
        self.backends
            .iter()
            .filter_map(|(name, entry)| entry.quota_bytes.map(|quota| (name.clone(), quota)))
            .collect()
    }

    /// Marks a capped backend as having reached its quota. A named target then
    /// fails loudly and a class preference skips it like a class this node does
    /// not offer.
    pub fn mark_full(mut self, name: &str) -> Self {
        if let Some(entry) = self.backends.get_mut(name) {
            entry.full = true;
        }
        self
    }

    /// A backend whose class is reserved for operator rules and the node
    /// default; tenant rules naming that class miss instead of binding.
    pub fn with_reserved(mut self, name: impl Into<String>, class: Option<String>) -> Self {
        self.backends.insert(
            name.into(),
            CatalogEntry {
                class,
                allow_tenants: false,
                cleanup: CleanupStrategy::node_default(),
                quota_bytes: None,
                full: false,
                retired: false,
            },
        );
        self
    }

    pub fn with_group(mut self, backend_id: Ulid) -> Self {
        self.group_backends.insert(backend_id);
        self
    }

    /// Only the ids the snapshot's own group registered are ever folded in, so
    /// a rule can never bind another tenant's endpoint and credentials.
    pub fn with_group_backends(mut self, ids: impl IntoIterator<Item = Ulid>) -> Self {
        self.group_backends.extend(ids);
        self
    }

    /// Mirrors the node's `[egress] serve_group_backends = false` narrowing.
    pub fn without_group_egress(mut self) -> Self {
        self.serve_group_backends = false;
        self
    }

    pub fn default_name(&self) -> &str {
        &self.default_name
    }

    pub fn class_of(&self, name: &str) -> Option<&str> {
        self.backends
            .get(name)
            .and_then(|entry| entry.class.as_deref())
    }

    /// Every class this node registered, operator-only ones included: the node
    /// labels advertise capability, not tenant availability.
    pub fn classes(&self) -> BTreeSet<&str> {
        self.backends
            .values()
            .filter_map(|entry| entry.class.as_deref())
            .collect()
    }

    pub fn default_backend(&self) -> Result<ResolvedBackend, RoutingError> {
        self.resolve_node(&self.default_name)
    }

    fn resolve_node(&self, name: &str) -> Result<ResolvedBackend, RoutingError> {
        let entry = self
            .backends
            .get(name)
            .filter(|entry| !entry.retired)
            .ok_or_else(|| RoutingError::UnknownBackend(BackendRef::Node(name.to_string())))?;
        if entry.full {
            return Err(RoutingError::BackendFull(BackendRef::Node(
                name.to_string(),
            )));
        }
        Ok(ResolvedBackend::new(
            BackendRef::Node(name.to_string()),
            entry.class.clone(),
        ))
    }

    /// Turns a rule target into a concrete backend. A named backend is binding
    /// and its absence is an error; a class is a preference and a node that
    /// does not offer it answers `None`, a miss the caller continues past.
    pub fn resolve_target(
        &self,
        target: &RoutingTarget,
        source: RuleSource,
    ) -> Result<Option<ResolvedBackend>, RoutingError> {
        match target {
            RoutingTarget::Backend(BackendRef::Node(name)) => self.resolve_node(name).map(Some),
            RoutingTarget::Backend(BackendRef::Group(id)) => {
                if !self.serve_group_backends {
                    return Err(RoutingError::GroupEgressDisabled);
                }
                if !self.group_backends.contains(id) {
                    return Err(RoutingError::UnknownBackend(BackendRef::Group(*id)));
                }
                Ok(Some(ResolvedBackend::new(BackendRef::Group(*id), None)))
            }
            RoutingTarget::Class(class) => Ok(self
                .backends
                .iter()
                .find(|(_, entry)| {
                    entry.class.as_deref() == Some(class.as_str())
                        && !entry.full
                        && (entry.allow_tenants || source == RuleSource::Operator)
                })
                .map(|(name, entry)| {
                    ResolvedBackend::new(BackendRef::Node(name.clone()), entry.class.clone())
                })),
        }
    }
}

/// The node-wide half of routing: operator rules plus the backend catalog.
/// Cloned out of node state per write, never re-read from disk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeRouting {
    pub rules: Vec<NodeRoutingRule>,
    pub catalog: BackendCatalog,
}

impl Default for NodeRouting {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            catalog: BackendCatalog::new(BackendRef::DEFAULT_NODE_NAME)
                .with_backend(BackendRef::DEFAULT_NODE_NAME, None),
        }
    }
}

impl NodeRouting {
    pub fn snapshot(&self, group_id: GroupId) -> RoutingSnapshot {
        RoutingSnapshot::new(group_id, self.catalog.clone()).with_node_rules(self.rules.clone())
    }
}

/// Everything resolution needs, assembled by the caller before the operation
/// starts so `start`/`step` stay free of I/O.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoutingSnapshot {
    pub group_id: GroupId,
    pub node_rules: Vec<NodeRoutingRule>,
    pub catalog: BackendCatalog,
    pub group_default: Option<RoutingTarget>,
    pub bucket_rules: Vec<StorageRoutingRule>,
    /// The bucket's compression, stamped on every backend this snapshot resolves.
    pub compression: Compression,
    pub imports: Vec<BackendImport>,
    pub containers: BTreeMap<Ulid, Vec<String>>,
    pub mappings: BTreeMap<Ulid, Vec<DiscoveryRule>>,
    pub overflows: BTreeMap<String, BucketOverflow>,
}

impl RoutingSnapshot {
    pub fn new(group_id: GroupId, catalog: BackendCatalog) -> Self {
        Self {
            group_id,
            node_rules: Vec::new(),
            catalog,
            group_default: None,
            bucket_rules: Vec::new(),
            compression: Compression::Off,
            imports: Vec::new(),
            containers: BTreeMap::new(),
            mappings: BTreeMap::new(),
            overflows: BTreeMap::new(),
        }
    }

    pub fn with_compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Snapshot of a node with only the implicit default backend.
    pub fn single(group_id: GroupId) -> Self {
        Self::new(group_id, NodeRouting::default().catalog)
    }

    pub fn with_node_rules(mut self, rules: Vec<NodeRoutingRule>) -> Self {
        self.node_rules = rules;
        self
    }

    pub fn with_group_default(mut self, target: Option<RoutingTarget>) -> Self {
        self.group_default = target;
        self
    }

    pub fn with_bucket_rules(mut self, rules: Vec<StorageRoutingRule>) -> Self {
        self.bucket_rules = rules;
        self
    }

    /// Applies the owning group's default and its registered backend ids in one
    /// step: a `Group` target only resolves once its id is in the catalog.
    pub fn with_group_inputs(mut self, inputs: GroupRoutingInputs) -> Self {
        self.group_default = inputs.default_target;
        self.catalog = self.catalog.with_group_backends(inputs.backend_ids);
        self.imports = inputs.imports;
        self.containers = inputs.containers;
        self.mappings = inputs.mappings;
        self.overflows = inputs.overflows;
        self
    }

    /// The backend path a write of `key` as version `id` takes under an import rule. A
    /// compressing bucket keeps Aruna's own layout, as does a key without a file name.
    /// Whether `bucket` is linked whole to a provider bucket, so every write needs a plain path.
    pub fn mapped(&self, bucket: &str) -> bool {
        let mut imports = self.imports.iter();
        imports.any(|rule| rule.bucket == bucket && rule.mapped_bucket().is_some())
    }

    /// The rules that link `bucket` whole to a provider bucket.
    fn links(&self, bucket: &str) -> impl Iterator<Item = &BackendImport> {
        self.imports
            .iter()
            .filter(move |rule| rule.bucket == bucket && rule.mapped_bucket().is_some())
    }

    /// The rule whose provider bucket takes new files of `bucket`: the one its overflow row
    /// names, else its only whole-bucket link.
    pub fn open_rule(&self, bucket: &str) -> Option<&BackendImport> {
        let open = self.overflows.get(bucket).map(|overflow| overflow.open);
        let named = self.links(bucket).find(|rule| Some(rule.import_id) == open);
        let mut links = self.links(bucket);
        let only = links.next().filter(|_| links.next().is_none());
        named.or(only)
    }

    /// The import rule whose folder holds `key`, the one with the longest prefix. Of several
    /// equal ones the open rule takes it, or the newest while that one is missing.
    fn import_rule(&self, bucket: &str, key: &str) -> Option<&BackendImport> {
        let open = self.overflows.get(bucket).map(|overflow| overflow.open);
        self.imports
            .iter()
            .filter(|rule| rule.bucket == bucket && key.starts_with(&rule.key_prefix))
            .max_by_key(|rule| {
                let id = rule.import_id;
                (rule.key_prefix.len(), Some(id) == open, id)
            })
    }

    /// The rule of a bucket with several provider buckets whose write folder holds `path`.
    fn holding_rule(
        &self,
        bucket: &str,
        key: &str,
        backend: &BackendRef,
        path: &str,
    ) -> Option<&BackendImport> {
        self.overflows.get(bucket)?;
        let holds = |rule: &&BackendImport| {
            *backend == BackendRef::Group(rule.write_backend())
                && path.starts_with(rule.write_folder())
        };
        self.imports
            .iter()
            .filter(|rule| rule.bucket == bucket && key.starts_with(&rule.key_prefix))
            .filter(holds)
            .max_by_key(|rule| rule.key_prefix.len())
    }

    /// The limits a write under `rule` counts against. Only whole-bucket links have limits.
    fn limits(&self, rule: &BackendImport) -> Option<BucketLimits> {
        let overflow = self.overflows.get(&rule.bucket)?;
        overflow.limits.filter(|_| rule.mapped_bucket().is_some())
    }

    /// The target of a write already placed at `path`, as the rule's current pattern may
    /// no longer build that path, and a later provider bucket may take new files by now.
    pub fn saved_target(
        &self,
        bucket: &str,
        key: &str,
        backend: &BackendRef,
        path: &str,
    ) -> Option<PlainTarget> {
        let rule = self
            .holding_rule(bucket, key, backend, path)
            .or_else(|| self.import_rule(bucket, key))?;
        Some(PlainTarget {
            import_id: rule.import_id,
            backend: backend.clone(),
            path: path.to_string(),
            same_name: rule.same_name(),
            listed: *backend == BackendRef::Group(rule.backend_id)
                && path.starts_with(&rule.backend_prefix),
            shared: self.readers(rule.import_id, backend, path),
            mapped: self.storage_key(rule, key) != key,
            limits: self.limits(rule),
        })
    }

    /// The key whose plain path under `rule` is the storage path of `key`, after the rule's
    /// two-way mapping rules.
    pub fn storage_key(&self, rule: &BackendImport, key: &str) -> String {
        let (Some(rest), Some(rules)) = (
            key.strip_prefix(&rule.key_prefix),
            self.mappings.get(&rule.import_id),
        ) else {
            return key.to_string();
        };
        format!("{}{}", rule.key_prefix, storage_path(rules, rest))
    }

    pub fn plain_target(&self, bucket: &str, key: &str, id: Ulid) -> Option<PlainTarget> {
        let rule = self.import_rule(bucket, key)?;
        if self.compression != Compression::Off {
            tracing::warn!(
                import_id = %rule.import_id,
                bucket,
                "Compressing bucket keeps Aruna's layout for an import folder"
            );
            return None;
        }
        self.rule_target(rule, key, id)
    }

    /// Every place where a write of `key` may go: first where a new key goes, which is
    /// [`Self::plain_target`], then the other provider buckets of the bucket, as an overwrite
    /// stays in the one that holds the key.
    pub fn plain_targets(&self, bucket: &str, key: &str, id: Ulid) -> Vec<PlainTarget> {
        let Some(first) = self.plain_target(bucket, key, id) else {
            return Vec::new();
        };
        let first_id = first.import_id;
        // A key below the folder of a more specific rule has one place, as before.
        let linked = self.overflows.contains_key(bucket)
            && self.links(bucket).any(|rule| rule.import_id == first_id);
        let others = self
            .links(bucket)
            .filter(|rule| linked && rule.import_id != first_id)
            .filter_map(|rule| self.rule_target(rule, key, id));
        std::iter::once(first).chain(others).collect()
    }

    /// Where `rule` stores a write of `key` as version `id`.
    fn rule_target(&self, rule: &BackendImport, key: &str, id: Ulid) -> Option<PlainTarget> {
        let stored = self.storage_key(rule, key);
        let path = rule.plain_path(&stored, id)?;
        let backend = rule.write_backend();
        let folders = self.containers.get(&backend).map_or(&[][..], Vec::as_slice);
        if reserved_path(folders, &path) {
            return None;
        }
        Some(PlainTarget {
            import_id: rule.import_id,
            backend: BackendRef::Group(backend),
            same_name: rule.same_name() && !path.ends_with('/'),
            listed: backend == rule.backend_id && path.starts_with(&rule.backend_prefix),
            shared: self.readers(rule.import_id, &BackendRef::Group(backend), &path),
            mapped: stored != key,
            limits: self.limits(rule),
            path,
        })
    }

    /// The other rules that import `path` from `backend`.
    pub fn readers(&self, import_id: Ulid, backend: &BackendRef, path: &str) -> Vec<Ulid> {
        let reads = |rule: &&BackendImport| {
            rule.import_id != import_id
                && *backend == BackendRef::Group(rule.backend_id)
                && path.starts_with(&rule.backend_prefix)
        };
        self.imports
            .iter()
            .filter(reads)
            .map(|rule| rule.import_id)
            .collect()
    }
}

/// A storage class identifier is `[a-z0-9-]` of 1..=32 characters.
pub fn validate_storage_class(class: &str) -> Result<(), RoutingError> {
    let valid = !class.is_empty()
        && class.len() <= CLASS_MAX_LEN
        && class
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    valid
        .then_some(())
        .ok_or_else(|| RoutingError::InvalidClass(class.to_string()))
}

/// Picks the target for one write. Candidates are tried in strict specificity
/// order and the first that resolves wins; a named backend that does not
/// resolve aborts, while a class this node does not offer is only a miss.
pub fn resolve_backend(
    snapshot: &RoutingSnapshot,
    bucket: &str,
    key: &str,
) -> Result<ResolvedBackend, RoutingError> {
    let mut missed = Vec::new();
    for candidate in candidates(snapshot, bucket, key) {
        if let Some(resolved) = snapshot
            .catalog
            .resolve_target(candidate.target, candidate.source)?
        {
            warn_missed(&missed, &resolved);
            return Ok(resolved.with_compression(snapshot.compression));
        }
        if let RoutingTarget::Class(class) = candidate.target {
            missed.push(class.as_str());
        }
    }

    let resolved = snapshot.catalog.default_backend()?;
    warn_missed(&missed, &resolved);
    Ok(resolved.with_compression(snapshot.compression))
}

/// Rejects two rules in one scope sharing `(exact, key_prefix)`, so the
/// specificity ladder never has to break a tie at resolution time.
pub fn validate_rule_set(rules: &[StorageRoutingRule]) -> Result<(), RoutingError> {
    let mut seen = BTreeSet::new();
    for rule in rules {
        if !seen.insert((rule.exact, rule.key_prefix.as_str())) {
            return Err(RoutingError::DuplicateRule(rule.key_prefix.clone()));
        }
        if let RoutingTarget::Class(class) = &rule.target {
            validate_storage_class(class)?;
        }
    }
    Ok(())
}

/// Rejects two operator rules that are equally specific and can both match one
/// write, the node-scoped counterpart of `validate_rule_set`. Node rules carry a
/// group and bucket scope too, so overlap decides the tie, not equality.
pub fn validate_node_rules(rules: &[NodeRoutingRule]) -> Result<(), RoutingError> {
    for (index, rule) in rules.iter().enumerate() {
        for other in &rules[index + 1..] {
            if rule.specificity() == other.specificity() && rule.overlaps(other) {
                return Err(RoutingError::AmbiguousRules {
                    first: rule.scope_label(),
                    second: other.scope_label(),
                });
            }
        }
    }
    Ok(())
}

/// Tenants may name a backend their own group registered or a storage class,
/// never an operator backend: node topology must not be bound into replicated
/// records, and a foreign id would reach another tenant's credentials.
pub fn validate_tenant_target(
    target: &RoutingTarget,
    owned: &BTreeSet<Ulid>,
) -> Result<(), RoutingError> {
    match target {
        RoutingTarget::Backend(BackendRef::Node(_)) => Err(RoutingError::OperatorBackendTarget),
        RoutingTarget::Backend(BackendRef::Group(id)) => owned
            .contains(id)
            .then_some(())
            .ok_or(RoutingError::ForeignBackend(*id)),
        RoutingTarget::Class(class) => validate_storage_class(class),
    }
}

pub fn validate_tenant_rules(
    rules: &[StorageRoutingRule],
    owned: &BTreeSet<Ulid>,
) -> Result<(), RoutingError> {
    validate_rule_set(rules)?;
    rules
        .iter()
        .try_for_each(|rule| validate_tenant_target(&rule.target, owned))
}

/// Advisory only. A rule may name a class or backend this node does not have,
/// because the record replicates to nodes with their own class tables.
pub fn target_warnings<'a>(
    catalog: &BackendCatalog,
    targets: impl IntoIterator<Item = &'a RoutingTarget>,
) -> Vec<String> {
    targets
        .into_iter()
        .filter_map(
            |target| match catalog.resolve_target(target, RuleSource::Tenant) {
                Ok(Some(_)) => None,
                Ok(None) => Some(match target {
                    RoutingTarget::Class(class) => {
                        format!("storage class `{class}` is not offered to tenants by this node")
                    }
                    RoutingTarget::Backend(backend) => {
                        format!("backend {backend} does not resolve")
                    }
                }),
                Err(error) => Some(error.to_string()),
            },
        )
        .collect()
}

/// One row of a node's class table, without credentials.
#[derive(Clone, Debug, Eq, PartialEq)]
struct CatalogEntry {
    class: Option<String>,
    allow_tenants: bool,
    cleanup: CleanupStrategy,
    quota_bytes: Option<u64>,
    full: bool,
    retired: bool,
}

/// One rule that could decide a write, with the provenance class lookup needs.
struct Candidate<'a> {
    target: &'a RoutingTarget,
    source: RuleSource,
}

/// Every rule that could apply, most specific first: exact key, longest bucket
/// prefix, bucket default, group default, node rules. Stable sorts keep record
/// and file order as the last tie-breaker, so the ladder is a total order.
fn candidates<'a>(snapshot: &'a RoutingSnapshot, bucket: &str, key: &str) -> Vec<Candidate<'a>> {
    let tenant = |target| Candidate {
        target,
        source: RuleSource::Tenant,
    };
    let mut ordered: Vec<Candidate<'a>> = snapshot
        .bucket_rules
        .iter()
        .filter(|rule| rule.exact && rule.key_prefix == key)
        .map(|rule| tenant(&rule.target))
        .collect();

    // An empty prefix is the bucket default, so longest-prefix covers it too.
    let mut prefixed: Vec<&StorageRoutingRule> = snapshot
        .bucket_rules
        .iter()
        .filter(|rule| !rule.exact && key.starts_with(&rule.key_prefix))
        .collect();
    prefixed.sort_by_key(|rule| Reverse(rule.key_prefix.len()));
    ordered.extend(prefixed.into_iter().map(|rule| tenant(&rule.target)));

    ordered.extend(snapshot.group_default.as_ref().map(tenant));

    let mut scoped: Vec<&NodeRoutingRule> = snapshot
        .node_rules
        .iter()
        .filter(|rule| rule.matches(snapshot.group_id, bucket, key))
        .collect();
    scoped.sort_by_key(|rule| Reverse(rule.specificity()));
    ordered.extend(scoped.into_iter().map(|rule| Candidate {
        target: &rule.target,
        source: RuleSource::Operator,
    }));

    ordered
}

/// A class this node does not offer reroutes the write, so record it rather
/// than let the specificity ladder degrade silently.
fn warn_missed(missed: &[&str], chosen: &ResolvedBackend) {
    if missed.is_empty() {
        return;
    }
    tracing::warn!(
        missed_classes = ?missed,
        backend = %chosen.backend,
        storage_class = ?chosen.storage_class,
        "storage class not offered on this node, routing fell through"
    );
}

#[cfg(test)]
#[path = "routing_tests.rs"]
mod tests;
