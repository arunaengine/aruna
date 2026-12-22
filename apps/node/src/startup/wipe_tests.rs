//! Tests that a wipe erases filesystem backend roots and names the backends it cannot erase.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

fn backend(
    name: &str,
    backend_type: aruna_core::structs::storage::blob::Backend,
    root: &str,
) -> aruna_core::structs::storage::backends::NodeBackendEntry {
    aruna_core::structs::storage::backends::NodeBackendEntry {
        name: name.to_string(),
        config: aruna_core::structs::storage::blob::BackendConfig {
            backend_type,
            root: root.to_string(),
            service_config: std::collections::HashMap::new(),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: None,
            timeouts: aruna_core::structs::storage::blob::BlobTimeoutConfig::default(),
        },
        class: None,
        allow_tenants: true,
        quota_bytes: None,
        cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::node_default(),
    }
}

// A relocated filesystem backend must be erased, and one this process
// cannot erase must be named instead of quietly reported as wiped.
#[test]
fn wipe_covers_backends() {
    let backends = aruna_core::structs::storage::backends::NodeBackendsConfig {
        backends: vec![
            backend(
                "hot",
                aruna_core::structs::storage::blob::Backend::FileSystem,
                "/srv/hot",
            ),
            backend("cold", aruna_core::structs::storage::blob::Backend::S3, ""),
        ],
        default_name: "hot".to_string(),
        rules: Vec::new(),
        serve_group_backends: true,
        extra_deny: Vec::new(),
        import_roots: Default::default(),
        implicit: None,
    };

    let (roots, unsupported) = backend_wipe(&backends);
    assert_eq!(roots, vec![std::path::PathBuf::from("/srv/hot")]);
    assert_eq!(unsupported, vec!["cold".to_string()]);
}
