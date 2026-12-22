//! Holds the node's registered blob backends and resolves a backend ref to its operator.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::egress::EgressGuard;
use crate::error::BlobLibError;
use crate::opendal::init_operator;
use aruna_core::errors::BlobError;
use aruna_core::structs::info::Status;
use aruna_core::structs::storage::backends::{ImportRoot, NodeBackendEntry, NodeBackendsConfig};
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BackendRef, BlobTimeoutConfig, ResolvedBackend,
};
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::group_backend::{DEFAULT_BUCKET, GroupBackendKind};
use aruna_core::structs::storage::routing::{BackendCatalog, NodeRouting, NodeRoutingRule};
use opendal::Operator;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::sync::RwLock;
use ulid::Ulid;

/// A group storage without a pinned bucket: the first folder of each path is the bucket. A
/// local folder has no buckets at all.
pub(super) fn splits(config: &BackendConfig) -> bool {
    matches!(config.backend_type, Backend::Group(kind) if kind != GroupBackendKind::Fs)
        && !config.service_config.contains_key("bucket")
}

/// One operator-registered backend plus its own health state.
#[derive(Clone, Debug)]
pub struct NodeBackend {
    pub config: BackendConfig,
    pub class: Option<String>,
    pub allow_tenants: bool,
    pub quota_bytes: Option<u64>,
    pub cleanup: CleanupStrategy,
    /// The file no longer names it: stored files stay readable, no write resolves to it.
    pub retired: bool,
    pub status: Arc<RwLock<Status>>,
    pub(super) parts: Arc<PartsBucket>,
}

/// What this process knows about the provider bucket that keeps an S3 backend's multipart parts.
#[derive(Debug, Default)]
pub(super) struct PartsBucket {
    pub(super) ready: AtomicBool,
    /// Set by the first failure, so an outage is logged once and not on every check.
    pub(super) failed: AtomicBool,
}

impl NodeBackend {
    pub fn new(config: BackendConfig, class: Option<String>) -> Self {
        Self {
            config,
            class,
            allow_tenants: true,
            quota_bytes: None,
            cleanup: CleanupStrategy::node_default(),
            retired: false,
            status: Arc::new(RwLock::new(Status::Unavailable)),
            parts: Arc::default(),
        }
    }

    /// The operator's class table row, including the tenant allowance the
    /// catalog projection needs and the allowance `/info` reports.
    pub fn from_entry(entry: &NodeBackendEntry) -> Self {
        Self {
            allow_tenants: entry.allow_tenants,
            quota_bytes: entry.quota_bytes,
            cleanup: entry.cleanup,
            ..Self::new(entry.config.clone(), entry.class.clone())
        }
    }
}

/// The node's registered backends. Immutable for the life of the process, so a
/// stored `BackendRef` always resolves to the same operator or to a loud error.
#[derive(Clone, Debug)]
pub struct BackendRegistry {
    node: Arc<BTreeMap<String, Arc<NodeBackend>>>,
    /// Tenant backends the executing effect loaded. Effect-local by design:
    /// they are created, replaced and deleted while the process runs.
    group: Arc<HashMap<Ulid, Arc<NodeBackend>>>,
    default_name: String,
    rules: Arc<[NodeRoutingRule]>,
    serve_group_backends: bool,
    import_roots: Arc<BTreeMap<String, ImportRoot>>,
}

impl BackendRegistry {
    /// The zero-config shape: one unnamed-class backend under the default name.
    pub fn single(config: BackendConfig) -> Self {
        let mut node = BTreeMap::new();
        node.insert(
            BackendRef::DEFAULT_NODE_NAME.to_string(),
            Arc::new(NodeBackend::new(config, None)),
        );
        Self {
            node: Arc::new(node),
            group: Arc::default(),
            default_name: BackendRef::DEFAULT_NODE_NAME.to_string(),
            rules: Arc::from([]),
            serve_group_backends: true,
            import_roots: Arc::default(),
        }
    }

    /// Builds the registry from the node's parsed backends file.
    pub fn from_config(config: &NodeBackendsConfig) -> Result<Self, BlobLibError> {
        let node = config
            .backends
            .iter()
            .map(|entry| (entry.name.clone(), Arc::new(NodeBackend::from_entry(entry))))
            .collect();
        let registry = Self::new(node, config.default_name.clone())?;
        Ok(Self {
            rules: Arc::from(config.rules.clone()),
            serve_group_backends: config.serve_group_backends,
            import_roots: Arc::new(config.served_roots()),
            ..registry
        })
    }

    pub fn new(
        node: BTreeMap<String, Arc<NodeBackend>>,
        default_name: String,
    ) -> Result<Self, BlobLibError> {
        if !node.contains_key(&default_name) {
            return Err(BlobLibError::IoError(std::io::Error::other(format!(
                "default backend `{default_name}` is not registered"
            ))));
        }
        Ok(Self {
            node: Arc::new(node),
            group: Arc::default(),
            default_name,
            rules: Arc::from([]),
            serve_group_backends: true,
            import_roots: Arc::default(),
        })
    }

    /// Keeps a backend the file no longer names readable for the files stored on it.
    pub fn with_retired(mut self, name: &str, config: BackendConfig) -> Self {
        let backend = NodeBackend {
            allow_tenants: false,
            retired: true,
            ..NodeBackend::new(config, None)
        };
        Arc::make_mut(&mut self.node)
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(backend));
        self
    }

    /// Pins tenant backends synthesized from their stored records, so the sync
    /// lookup path works for `BackendRef::Group` exactly as for node backends.
    pub fn with_groups(&self, group: HashMap<Ulid, Arc<NodeBackend>>) -> Self {
        Self {
            group: Arc::new(group),
            ..self.clone()
        }
    }

    pub fn default_name(&self) -> &str {
        &self.default_name
    }

    pub fn default_ref(&self) -> BackendRef {
        BackendRef::Node(self.default_name.clone())
    }

    /// Hidden and job blobs always land here, so their stamp is self-describing
    /// without ever consulting a routing rule.
    pub fn default_resolved(&self) -> ResolvedBackend {
        let class = self
            .node
            .get(&self.default_name)
            .and_then(|backend| backend.class.clone());
        ResolvedBackend::new(self.default_ref(), class)
    }

    pub fn default_config(&self) -> &BackendConfig {
        &self
            .node
            .get(&self.default_name)
            .expect("registry always holds its default backend")
            .config
    }

    /// The folders `fs` group backends may serve; empty while group backends are withdrawn.
    pub fn import_roots(&self) -> &BTreeMap<String, ImportRoot> {
        &self.import_roots
    }

    pub fn timeouts(&self) -> BlobTimeoutConfig {
        self.default_config().timeouts
    }

    pub fn entries(&self) -> impl Iterator<Item = (&String, &Arc<NodeBackend>)> {
        self.node.iter()
    }

    pub fn backend(&self, backend: &BackendRef) -> Result<Arc<NodeBackend>, BlobError> {
        match backend {
            BackendRef::Node(name) => self.node.get(name).cloned(),
            BackendRef::Group(backend_id) => self.group.get(backend_id).cloned(),
        }
        .ok_or_else(|| BlobError::UnknownBackend(backend.to_string()))
    }

    pub fn config_for(&self, backend: &BackendRef) -> Result<BackendConfig, BlobError> {
        Ok(self.backend(backend)?.config.clone())
    }

    /// Builds the operator a stored record resolves to. Replaces rebuilding it
    /// from one global config, which stranded objects whenever that changed.
    pub fn operator_for(
        &self,
        backend: &BackendRef,
        root: &str,
        bucket: &str,
        guard: &EgressGuard,
    ) -> Result<Operator, BlobError> {
        let entry = self.backend(backend)?;
        // Files elsewhere were stored under settings of this backend that are gone.
        if entry.retired && Path::new(root) != Path::new(&entry.config.root) {
            return Err(BlobError::UnknownBackend(backend.to_string()));
        }
        let mut config = entry.config.service_config.clone();
        config.remove(DEFAULT_BUCKET);
        config.insert("root".to_string(), root.to_string());
        let split = splits(&entry.config);
        if split && bucket.is_empty() {
            return Err(BlobError::OperatorCreationFailed(
                "the storage path names no bucket".to_string(),
            ));
        }
        if entry.config.backend_type == Backend::S3 || split {
            config.insert("bucket".to_string(), bucket.to_string());
        }
        init_operator(entry.config.backend_type.clone(), config, guard)
    }

    /// Whether `backend` is a group storage that names the bucket in each path.
    pub fn splits(&self, backend: &BackendRef) -> bool {
        self.backend(backend)
            .is_ok_and(|entry| splits(&entry.config))
    }

    pub fn bucket_operator(
        &self,
        backend: &BackendRef,
        bucket: &str,
        guard: &EgressGuard,
    ) -> Result<Operator, BlobError> {
        let root = self.config_for(backend)?.root.clone();
        self.operator_for(backend, &root, bucket, guard)
    }

    /// Credential-free view handed to operations so they can turn a routing
    /// class into a concrete backend without touching the adapter.
    pub fn catalog(&self) -> BackendCatalog {
        let catalog = self.node.iter().fold(
            BackendCatalog::new(self.default_name.clone()),
            |catalog, (name, backend)| {
                if backend.retired {
                    return catalog.with_retired(name);
                }
                let catalog = if backend.allow_tenants {
                    catalog.with_backend(name.clone(), backend.class.clone())
                } else {
                    catalog.with_reserved(name.clone(), backend.class.clone())
                };
                catalog
                    .with_cleanup(name, backend.cleanup)
                    .with_quota(name, backend.quota_bytes)
            },
        );
        if self.serve_group_backends {
            catalog
        } else {
            catalog.without_group_egress()
        }
    }

    /// The node-wide routing inputs. Operations resolve against this snapshot
    /// synchronously; the adapter itself never chooses a backend.
    pub fn routing(&self) -> NodeRouting {
        NodeRouting {
            rules: self.rules.to_vec(),
            catalog: self.catalog(),
        }
    }
}
