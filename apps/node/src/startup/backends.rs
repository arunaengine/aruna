//! Builds the blob backend registry and reports stored files whose backend is not configured.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::error::Error;

use aruna_blob::blob::registry::BackendRegistry;
use aruna_core::structs::storage::backends::NodeBackendsConfig;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_ops_data::blob::referenced::ReferencedBackendsOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use tracing::error;

/// The registry of the configured backends. While stored files still use the backend of a node
/// without a backends file, that backend stays readable and takes no new files.
pub(super) async fn open_registry(
    config: &NodeBackendsConfig,
    storage: &StorageHandle,
) -> Result<BackendRegistry, Box<dyn Error>> {
    let context = DriverContext::storage_only(storage.clone());
    let referenced = drive(ReferencedBackendsOperation::new(), &context).await?;
    let mut registry = BackendRegistry::from_config(config).map_err(std::io::Error::other)?;
    for name in missing_backends(config, referenced) {
        match &config.implicit {
            Some(implicit) if name == BackendRef::DEFAULT_NODE_NAME => {
                error!(
                    backend = %name,
                    root = %implicit.root,
                    "Stored files use the backend `{name}`, which backends.toml does not name. \
                     Those in this root stay readable, but none is added or deleted there. Add \
                     [backend.{name}] with its former settings to backends.toml. Without an \
                     earlier backends.toml that is type \"filesystem\" and this root"
                );
                registry = registry.with_retired(&name, implicit.clone());
            }
            _ => error!(
                backend = %name,
                "Stored files use the backend `{name}`, which is not configured, so they cannot \
                 be read. Add [backend.{name}] with its former settings to backends.toml, or give \
                 a renamed backend its old name back, then restart the node"
            ),
        }
    }
    Ok(registry)
}

/// The backends stored files use although the node does not configure them.
fn missing_backends(config: &NodeBackendsConfig, referenced: BTreeSet<String>) -> Vec<String> {
    let configured = |name: &String| config.backends.iter().any(|entry| entry.name == *name);
    referenced
        .into_iter()
        .filter(|name| !configured(name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::USAGE_STATS_KEYSPACE;
    use aruna_core::structs::storage::backends::BackendsFile;
    use aruna_core::structs::storage::blob::{Backend, BackendConfig, BlobTimeoutConfig};
    use aruna_core::structs::storage::routing::{RoutingTarget, RuleSource};
    use aruna_core::structs::storage::usage::{UsageCounters, usage_backend_key};
    use aruna_storage::storage::memory::MemoryStorage;

    fn renamed_config() -> NodeBackendsConfig {
        let text = "[backend.local]\ntype = \"filesystem\"\nroot = \"/data\"\n\
                    multipart_bucket = \"parts\"\nquota_bytes = 50\ndefault = true\n";
        let timeouts = BlobTimeoutConfig::default();
        let implicit = BackendConfig {
            backend_type: Backend::FileSystem,
            root: "/data".to_string(),
            service_config: Default::default(),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: None,
            timeouts,
        };
        let file = BackendsFile::parse(text).unwrap();
        file.resolve(&|_| None, timeouts)
            .unwrap()
            .with_implicit(implicit)
    }

    async fn store_usage(storage: &StorageHandle, name: &str) {
        let row = UsageCounters {
            stored_bytes: 9,
            ..UsageCounters::default()
        };
        let write = StorageEffect::Write {
            key_space: USAGE_STATS_KEYSPACE,
            key: usage_backend_key(&BackendRef::Node(name.to_string()), 0).into(),
            value: row.to_bytes().unwrap().into(),
            txn_id: None,
        };
        storage.send_storage_effect(write).await;
    }

    // Files stored before the backends file existed keep their backend for reads only.
    #[tokio::test]
    async fn keeps_implicit_readable() {
        let storage = MemoryStorage::open();
        let config = renamed_config();
        let default = BackendRef::node_default();
        let unused = open_registry(&config, &storage).await.unwrap();
        assert!(unused.config_for(&default).is_err());

        store_usage(&storage, BackendRef::DEFAULT_NODE_NAME).await;
        store_usage(&storage, "gone").await;
        let registry = open_registry(&config, &storage).await.unwrap();
        assert_eq!(registry.config_for(&default).unwrap().root, "/data");
        assert!(
            registry
                .config_for(&BackendRef::Node("gone".to_string()))
                .is_err()
        );

        let catalog = registry.catalog();
        assert_eq!(catalog.capacity(), Some(50));
        assert_eq!(registry.default_name(), "local");
        for source in [RuleSource::Tenant, RuleSource::Operator] {
            let target = RoutingTarget::Backend(default.clone());
            assert!(catalog.resolve_target(&target, source).is_err());
        }
    }

    #[test]
    fn names_missing_backends() {
        let referenced = ["default", "gone", "local"].map(str::to_string);
        let missing = missing_backends(&renamed_config(), BTreeSet::from(referenced));
        assert_eq!(missing, vec!["default".to_string(), "gone".to_string()]);
    }
}
