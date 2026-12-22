//! Parses the node's backends TOML file into backend, routing and egress configuration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::compute::backend::ComputeEntry;
use crate::errors::ConversionError;
use crate::structs::storage::blob::{Backend, BackendConfig, BackendRef, BlobTimeoutConfig};
use crate::structs::storage::cleanup::CleanupStrategy;
use crate::structs::storage::routing::{
    NodeRoutingRule, RoutingTarget, validate_node_rules, validate_storage_class,
};
use crate::types::GroupId;
use ipnet::IpNet;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;
use ulid::Ulid;

/// TOML schema of the node's backends file. Shared by the node and the doctor
/// so both read the operator's file through one parser.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendsFile {
    #[serde(default)]
    pub backend: BTreeMap<String, BackendEntry>,
    #[serde(default)]
    pub routing: Vec<RoutingEntry>,
    #[serde(default)]
    pub egress: EgressEntry,
    #[serde(default)]
    pub import_root: BTreeMap<String, ImportRoot>,
    /// Named compute backends, checked by `compute::backend::resolve`.
    #[serde(default)]
    pub compute: BTreeMap<String, ComputeEntry>,
}

/// A folder the operator lets the listed groups import in place as `fs` group backends.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ImportRoot {
    pub path: String,
    pub groups: Vec<GroupId>,
    #[serde(default)]
    pub writable: bool,
}

impl ImportRoot {
    pub fn allows(&self, group: GroupId) -> bool {
        self.groups.contains(&group)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendEntry {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub class: Option<String>,
    /// Whether tenant-authored rules may target this entry's class.
    #[serde(default = "tenants_allowed")]
    pub allow_tenants: bool,
    /// Operator allowance for user data on this backend. A write routed here
    /// is refused once the backend's stored bytes reach it.
    #[serde(default)]
    pub quota_bytes: Option<u64>,
    /// `reclaim` (the default) deletes unreferenced bytes after the grace,
    /// `retain` keeps them. Archive and WORM tiers must set `retain`.
    #[serde(default)]
    pub cleanup: Option<String>,
    #[serde(default)]
    pub reclaim_after_secs: Option<u64>,
    #[serde(default)]
    pub default: bool,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub bucket_prefix: Option<String>,
    #[serde(default)]
    pub max_bucket_size: Option<u64>,
    #[serde(default)]
    pub multipart_bucket: Option<String>,
    #[serde(default)]
    pub force_path_style: Option<bool>,
}

fn tenants_allowed() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingEntry {
    #[serde(default)]
    pub group: Option<Ulid>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub key_prefix: Option<String>,
    pub target: TargetEntry,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetEntry {
    #[serde(default)]
    pub backend: Option<String>,
    #[serde(default)]
    pub class: Option<String>,
}

/// Node-local narrowing. It can only add denies and withdraw group backends;
/// there is no syntax that widens the compiled policy.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct EgressEntry {
    pub serve_group_backends: bool,
    pub deny: Vec<String>,
}

impl Default for EgressEntry {
    fn default() -> Self {
        Self {
            serve_group_backends: true,
            deny: Vec::new(),
        }
    }
}

/// One registered backend after the file, credentials and process-level
/// timeouts have been merged.
#[derive(Clone, Debug)]
pub struct NodeBackendEntry {
    pub name: String,
    pub config: BackendConfig,
    pub class: Option<String>,
    pub allow_tenants: bool,
    pub quota_bytes: Option<u64>,
    pub cleanup: CleanupStrategy,
}

/// The whole storage configuration of one node.
#[derive(Clone, Debug)]
pub struct NodeBackendsConfig {
    pub backends: Vec<NodeBackendEntry>,
    pub default_name: String,
    pub rules: Vec<NodeRoutingRule>,
    pub serve_group_backends: bool,
    pub extra_deny: Vec<IpNet>,
    pub import_roots: BTreeMap<String, ImportRoot>,
    /// The zero-config backend a file without a `default` entry replaced. Stored files may
    /// still name it, so the node can keep it readable.
    pub implicit: Option<BackendConfig>,
}

impl NodeBackendsConfig {
    /// The zero-config shape used when no backends file is present.
    pub fn single(config: BackendConfig) -> Self {
        Self {
            backends: vec![NodeBackendEntry {
                name: BackendRef::DEFAULT_NODE_NAME.to_string(),
                config,
                class: None,
                allow_tenants: true,
                quota_bytes: None,
                cleanup: CleanupStrategy::node_default(),
            }],
            default_name: BackendRef::DEFAULT_NODE_NAME.to_string(),
            rules: Vec::new(),
            serve_group_backends: true,
            extra_deny: Vec::new(),
            import_roots: BTreeMap::new(),
            implicit: None,
        }
    }

    /// Keeps the zero-config backend `implicit` for reads when the file does not name it.
    pub fn with_implicit(mut self, implicit: BackendConfig) -> Self {
        let named = (self.backends.iter()).any(|entry| entry.name == BackendRef::DEFAULT_NODE_NAME);
        self.implicit = (!named).then_some(implicit);
        self
    }

    /// The import roots groups may use: none while the node withdraws group backends.
    pub fn served_roots(&self) -> BTreeMap<String, ImportRoot> {
        match self.serve_group_backends {
            true => self.import_roots.clone(),
            false => BTreeMap::new(),
        }
    }
}

/// Looks up the credentials of one backend. Credentials never live in the file,
/// so the caller supplies them from the environment or, later, a vault.
pub type CredentialLookup<'a> = &'a dyn Fn(&str) -> Option<(String, String)>;

impl BackendsFile {
    pub fn parse(text: &str) -> Result<Self, ConversionError> {
        toml::from_str(text).map_err(|error| ConversionError::FromStrError(error.to_string()))
    }

    /// Merges file, credentials and timeouts into the node's storage config.
    /// Rejects a missing or ambiguous default, unknown backend types, invalid
    /// classes and rules naming nothing.
    pub fn resolve(
        &self,
        credentials: CredentialLookup<'_>,
        timeouts: BlobTimeoutConfig,
    ) -> Result<NodeBackendsConfig, ConversionError> {
        if self.backend.is_empty() {
            return Err(ConversionError::FromStrError(
                "backends file declares no backend".to_string(),
            ));
        }
        let defaults: Vec<&String> = self
            .backend
            .iter()
            .filter(|(_, entry)| entry.default)
            .map(|(name, _)| name)
            .collect();
        let [default_name] = defaults.as_slice() else {
            return Err(ConversionError::FromStrError(format!(
                "backends file must mark exactly one backend as default, found {}",
                defaults.len()
            )));
        };
        let default_name = (*default_name).clone();

        let mut backends = Vec::new();
        let mut classes = BTreeMap::new();
        for (name, entry) in &self.backend {
            if let Some(class) = entry.class.as_deref() {
                validate_storage_class(class)
                    .map_err(|error| ConversionError::FromStrError(error.to_string()))?;
                if classes.insert(class.to_string(), name.clone()).is_some() {
                    return Err(ConversionError::FromStrError(format!(
                        "storage class `{class}` is claimed by more than one backend"
                    )));
                }
            }
            if entry.quota_bytes == Some(0) {
                return Err(ConversionError::FromStrError(format!(
                    "backend `{name}` sets quota_bytes = 0; omit the field for an unlimited backend"
                )));
            }
            // Without it every UploadPart fails long after regular writes work, and no default can be synthesized
            // that is certain not to name a container the operator already uses for something else.
            if entry
                .multipart_bucket
                .as_deref()
                .is_none_or(|bucket| bucket.trim().is_empty())
            {
                return Err(ConversionError::FromStrError(format!(
                    "backend `{name}` must set multipart_bucket; multipart uploads have nowhere to store parts"
                )));
            }
            backends.push(NodeBackendEntry {
                name: name.clone(),
                config: entry.to_config(credentials(name), timeouts)?,
                class: entry.class.clone(),
                allow_tenants: entry.allow_tenants,
                quota_bytes: entry.quota_bytes,
                cleanup: entry.cleanup_strategy(name)?,
            });
        }

        let rules = self
            .routing
            .iter()
            .map(|entry| entry.to_rule(&self.backend, &classes))
            .collect::<Result<Vec<_>, _>>()?;
        validate_node_rules(&rules)
            .map_err(|error| ConversionError::FromStrError(error.to_string()))?;

        let extra_deny = self
            .egress
            .deny
            .iter()
            .map(|net| {
                IpNet::from_str(net)
                    .map_err(|error| ConversionError::FromStrError(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;

        for (name, root) in &self.import_root {
            if !std::path::Path::new(&root.path).is_absolute() {
                return Err(ConversionError::FromStrError(format!(
                    "import root `{name}` must set an absolute path"
                )));
            }
            if root.groups.is_empty() {
                return Err(ConversionError::FromStrError(format!(
                    "import root `{name}` must list at least one group"
                )));
            }
        }

        Ok(NodeBackendsConfig {
            backends,
            default_name,
            rules,
            serve_group_backends: self.egress.serve_group_backends,
            extra_deny,
            import_roots: self.import_root.clone(),
            implicit: None,
        })
    }
}

impl BackendEntry {
    /// Node backends reclaim by default; a grace of zero is refused because it
    /// would race in-flight reads and re-uploads.
    fn cleanup_strategy(&self, name: &str) -> Result<CleanupStrategy, ConversionError> {
        let invalid = |message: String| ConversionError::FromStrError(message);
        match (
            self.cleanup.as_deref().map(str::trim).unwrap_or("reclaim"),
            self.reclaim_after_secs,
        ) {
            ("retain", None) => Ok(CleanupStrategy::Retain),
            ("retain", Some(_)) => Err(invalid(format!(
                "backend `{name}` sets reclaim_after_secs with cleanup = \"retain\""
            ))),
            ("reclaim", Some(0)) => Err(invalid(format!(
                "backend `{name}` sets reclaim_after_secs = 0; a grace period is required"
            ))),
            ("reclaim", after) => Ok(CleanupStrategy::Reclaim {
                after: after
                    .map(Duration::from_secs)
                    .unwrap_or(CleanupStrategy::DEFAULT_RECLAIM_AFTER),
            }),
            (other, _) => Err(invalid(format!(
                "backend `{name}` sets unknown cleanup `{other}`; use \"retain\" or \"reclaim\""
            ))),
        }
    }

    pub fn to_config(
        &self,
        credentials: Option<(String, String)>,
        timeouts: BlobTimeoutConfig,
    ) -> Result<BackendConfig, ConversionError> {
        let backend_type = Backend::from_str(&self.kind)?;
        let mut service_config = HashMap::new();
        // An empty root makes opendal serve the whole filesystem from `/`.
        let root = self.root.as_deref().map(str::trim).unwrap_or_default();
        if backend_type == Backend::FileSystem && root.is_empty() {
            return Err(ConversionError::FromStrError(
                "filesystem backend requires a non-empty root".to_string(),
            ));
        }
        if backend_type == Backend::S3 {
            let endpoint = self.endpoint.as_ref().ok_or_else(|| {
                ConversionError::FromStrError("s3 backend requires an endpoint".to_string())
            })?;
            service_config.insert("endpoint".to_string(), endpoint.clone());
            let (access_key_id, secret_access_key) = credentials.ok_or_else(|| {
                ConversionError::FromStrError(
                    "s3 backend requires credentials in the environment".to_string(),
                )
            })?;
            service_config.insert("access_key_id".to_string(), access_key_id);
            service_config.insert("secret_access_key".to_string(), secret_access_key);
            if let Some(region) = self.region.as_ref() {
                service_config.insert("region".to_string(), region.clone());
            }
            if let Some(bucket) = self
                .bucket
                .as_ref()
                .filter(|value| !value.trim().is_empty())
            {
                service_config.insert("bucket".to_string(), bucket.trim().to_string());
            }
            service_config.insert(
                "force_path_style".to_string(),
                self.force_path_style.unwrap_or(true).to_string(),
            );
        }

        Ok(BackendConfig {
            backend_type,
            root: root.to_string(),
            service_config,
            bucket_prefix: self.bucket_prefix.clone(),
            max_bucket_size: self.max_bucket_size,
            multipart_bucket: self
                .multipart_bucket
                .as_deref()
                .map(|bucket| bucket.trim().to_string()),
            timeouts,
        })
    }
}

impl RoutingEntry {
    fn to_rule(
        &self,
        backends: &BTreeMap<String, BackendEntry>,
        classes: &BTreeMap<String, String>,
    ) -> Result<NodeRoutingRule, ConversionError> {
        let target = match (&self.target.backend, &self.target.class) {
            (Some(name), None) => {
                if !backends.contains_key(name) {
                    return Err(ConversionError::FromStrError(format!(
                        "routing rule names unregistered backend `{name}`"
                    )));
                }
                RoutingTarget::Backend(BackendRef::Node(name.clone()))
            }
            (None, Some(class)) => {
                validate_storage_class(class)
                    .map_err(|error| ConversionError::FromStrError(error.to_string()))?;
                if !classes.contains_key(class) {
                    return Err(ConversionError::FromStrError(format!(
                        "routing rule names unregistered storage class `{class}`"
                    )));
                }
                RoutingTarget::Class(class.clone())
            }
            _ => {
                return Err(ConversionError::FromStrError(
                    "routing target must name exactly one of backend or class".to_string(),
                ));
            }
        };
        Ok(NodeRoutingRule {
            group: self.group,
            bucket: self.bucket.clone(),
            key_prefix: self.key_prefix.clone(),
            target,
        })
    }
}

#[cfg(test)]
#[path = "backends_tests.rs"]
mod tests;
