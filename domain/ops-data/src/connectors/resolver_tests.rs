//! Tests connector resolution: secret merging, selectors, stored descriptors and path checks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::connectors::create_connector::{SourceConnectorInput, SourceConnectorOperation};
use crate::connectors::descriptor::build_source_binding;
use crate::connectors::repository::delete_connector_effect;
use aruna_core::events::StorageEvent;
use aruna_core::handle::Handle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use std::collections::HashMap;

#[tokio::test]
async fn merges_public_secret() {
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let group_id = Ulid::generate();

    let created = drive(
        SourceConnectorOperation::new(SourceConnectorInput {
            group_id,
            created_by: Default::default(),
            name: "dav-source".to_string(),
            kind: SourceConnectorKind::Webdav,
            public_config: HashMap::from([
                (
                    "endpoint".to_string(),
                    "https://dav.example.org".to_string(),
                ),
                ("root".to_string(), "/datasets".to_string()),
            ]),
            secret_config: HashMap::from([
                ("username".to_string(), "alice".to_string()),
                ("password".to_string(), "secret".to_string()),
            ]),
        }),
        &context,
    )
    .await
    .unwrap();

    let resolved = drive(
        ResolveConnectorOperation::new(ResolveConnectorInput {
            group_id,
            connector_id: created.connector.connector_id,
            source_path: "run-1/data.txt".to_string(),
            allow_root: false,
        }),
        &context,
    )
    .await
    .unwrap();

    let ResolvedSourceAccess::OpenDal {
        kind,
        config,
        path,
        version,
    } = resolved.access;
    assert_eq!(kind, SourceConnectorKind::Webdav);
    assert_eq!(path, "run-1/data.txt");
    assert_eq!(version, None);
    assert_eq!(config.get("username").map(String::as_str), Some("alice"));
    assert_eq!(config.get("root").map(String::as_str), Some("/datasets"));
}

// A reference that names no connector, as a member of a distributed bucket receives it,
// reads through the group's connector of the same source root and login, never another.
#[tokio::test]
async fn matches_source_root() {
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let group_id = Ulid::generate();
    let connector = |user: &str| SourceConnectorInput {
        group_id,
        created_by: Default::default(),
        name: format!("dav-{user}"),
        kind: SourceConnectorKind::Webdav,
        public_config: HashMap::from([
            (
                "endpoint".to_string(),
                "https://dav.example.org".to_string(),
            ),
            (SOURCE_WEIGHT.to_string(), "4".to_string()),
        ]),
        secret_config: HashMap::from([
            ("username".to_string(), user.to_string()),
            ("password".to_string(), "secret".to_string()),
        ]),
    };
    let bob = drive(SourceConnectorOperation::new(connector("bob")), &context)
        .await
        .unwrap();
    let alice = drive(SourceConnectorOperation::new(connector("alice")), &context)
        .await
        .unwrap();
    let metadata = aruna_core::structs::execution::source_access::SourceMetadata {
        content_length: 42,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let source = build_source_binding(
        aruna_core::structs::execution::staging::StagingStrategy::Reference,
        &alice.connector,
        &metadata,
        "run-1/data.txt".to_string(),
        None,
        None,
    );
    assert_ne!(bob.connector.namespace, alice.connector.namespace);

    let resolve = |group_id| {
        ResolveBindingOperation::new(ResolveBindingInput {
            source: source.clone(),
            group_id,
        })
    };
    let ResolvedSourceAccess::OpenDal { config, .. } =
        drive(resolve(Some(group_id)), &context).await.unwrap();
    assert_eq!(config.get("username").map(String::as_str), Some("alice"));
    // The matched connector's current weight reaches the reader, not the stored source.
    assert_eq!(config.get(SOURCE_WEIGHT).map(String::as_str), Some("4"));
    assert!(!source.descriptor.public_config.contains_key(SOURCE_WEIGHT));
    assert_eq!(
        drive(resolve(Some(Ulid::generate())), &context).await,
        Err(SourceResolutionError::ResolveFailed)
    );
}

#[test]
fn merges_descriptor_secret() {
    let source = VersionSourceBinding {
        strategy: aruna_core::structs::execution::staging::StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::Ftp,
            public_config: HashMap::from([
                (
                    "endpoint".to_string(),
                    "ftp://ftp.example.org:21".to_string(),
                ),
                ("root".to_string(), "/datasets".to_string()),
            ]),
            source_path: "run-1/data.txt".to_string(),
            version_selector: Some("version:v42".to_string()),
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([9u8; 16])),
        mirrors: Vec::new(),
    };

    let access = build_binding_access(
        &source,
        Some(HashMap::from([
            ("user".to_string(), "alice".to_string()),
            ("password".to_string(), "secret".to_string()),
        ])),
    )
    .unwrap();

    let ResolvedSourceAccess::OpenDal {
        kind,
        config,
        path,
        version,
    } = access;
    assert_eq!(kind, SourceConnectorKind::Ftp);
    assert_eq!(path, "run-1/data.txt");
    assert_eq!(version.as_deref(), Some("v42"));
    assert_eq!(config.get("root").map(String::as_str), Some("/datasets"));
    assert_eq!(config.get("user").map(String::as_str), Some("alice"));
}

#[test]
fn rejects_invalid_selector() {
    let source = VersionSourceBinding {
        strategy: aruna_core::structs::execution::staging::StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            source_path: "file.txt".to_string(),
            version_selector: Some("etag:abc".to_string()),
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([9u8; 16])),
        mirrors: Vec::new(),
    };

    assert_eq!(
        build_binding_access(&source, None),
        Err(SourceResolutionError::ResolveFailed)
    );
}

#[test]
fn accepts_persisted_selector() {
    let source = VersionSourceBinding {
        strategy: aruna_core::structs::execution::staging::StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            source_path: "file.txt".to_string(),
            version_selector: Some("v42".to_string()),
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([9u8; 16])),
        mirrors: Vec::new(),
    };

    let access = build_binding_access(&source, None).unwrap();
    let ResolvedSourceAccess::OpenDal { version, .. } = access;
    assert_eq!(version.as_deref(), Some("v42"));
}

#[test]
fn requires_connector_id() {
    let source = VersionSourceBinding {
        strategy: aruna_core::structs::execution::staging::StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            source_path: "file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };

    assert_eq!(
        binding_secret_effect(&source, None),
        Err(SourceResolutionError::ResolveFailed)
    );
}

#[tokio::test]
async fn uses_stored_descriptor() {
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let group_id = Ulid::generate();

    let created = drive(
        SourceConnectorOperation::new(SourceConnectorInput {
            group_id,
            created_by: Default::default(),
            name: "dav-source".to_string(),
            kind: SourceConnectorKind::Webdav,
            public_config: HashMap::from([
                (
                    "endpoint".to_string(),
                    "https://dav.example.org".to_string(),
                ),
                ("root".to_string(), "/datasets".to_string()),
            ]),
            secret_config: HashMap::from([
                ("username".to_string(), "alice".to_string()),
                ("password".to_string(), "secret".to_string()),
            ]),
        }),
        &context,
    )
    .await
    .unwrap();

    let delete_event = context
        .storage_handle
        .send_effect(delete_connector_effect(
            created.connector.group_id,
            created.connector.connector_id,
            None,
        ))
        .await;
    assert!(matches!(
        delete_event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));

    let source = build_source_binding(
        aruna_core::structs::execution::staging::StagingStrategy::Reference,
        &created.connector,
        &aruna_core::structs::execution::source_access::SourceMetadata {
            content_length: 42,
            content_type: Some("text/plain".to_string()),
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        },
        "run-1/data.txt".to_string(),
        None,
        Some(created.connector.connector_id),
    );

    let access = drive(
        ResolveBindingOperation::new(ResolveBindingInput {
            source,
            group_id: None,
        }),
        &context,
    )
    .await
    .unwrap();

    let ResolvedSourceAccess::OpenDal {
        kind,
        config,
        path,
        version,
    } = access;
    assert_eq!(kind, SourceConnectorKind::Webdav);
    assert_eq!(path, "run-1/data.txt");
    assert_eq!(version, None);
    assert_eq!(
        config.get("endpoint").map(String::as_str),
        Some("https://dav.example.org")
    );
    assert_eq!(config.get("root").map(String::as_str), Some("/datasets"));
    assert_eq!(config.get("username").map(String::as_str), Some("alice"));
}

// A member receives a repository reference without a connector: a public file resolves without
// a token, while a source that binds no group or is no reference does not resolve.
#[test]
fn received_repository_resolves() {
    let group_id = Ulid::from_bytes([4; 16]);
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::Invenio,
            public_config: HashMap::from([
                (
                    "endpoint".to_string(),
                    "https://zenodo.org/api/".to_string(),
                ),
                (REFERENCE_GROUP.to_string(), group_id.to_string()),
            ]),
            source_path: "content".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };
    let resolve = |source: &VersionSourceBinding, group_id: Option<Ulid>| {
        let source = source.clone();
        ResolveBindingOperation::new(ResolveBindingInput { source, group_id }).first()
    };
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Invenio,
        config: source.descriptor.public_config.clone(),
        path: "content".to_string(),
        version: None,
    };
    assert_eq!(resolve(&source, Some(group_id)), Ok(Next::Done(access)));

    let mut unbound = source.clone();
    unbound.descriptor.public_config.remove(REFERENCE_GROUP);
    let mut snapshot = source.clone();
    snapshot.strategy = StagingStrategy::Snapshot;
    for (source, group_id) in [
        (&source, None),
        (&unbound, Some(group_id)),
        (&snapshot, Some(group_id)),
    ] {
        let refused = Err(SourceResolutionError::ResolveFailed);
        assert_eq!(resolve(source, group_id), refused);
    }
    // A named connector is still read for its token.
    let mut named = source;
    named.connector_id = Some(Ulid::from_bytes([5; 16]));
    let read = resolve(&named, Some(group_id));
    assert!(matches!(read, Ok(Next::Call(_))));
}

// A stored compact binding resolves through the root record its node keeps once; without
// the record it does not resolve at all.
#[tokio::test]
async fn compact_binding_resolves() {
    use crate::connectors::root_record::root_write;
    use aruna_core::structs::storage::distribution::source_root::RootEntry;
    let storage_handle = storage::memory::MemoryStorage::open();
    storage_handle.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let created = drive(
        SourceConnectorOperation::new(SourceConnectorInput {
            group_id: Ulid::generate(),
            created_by: Default::default(),
            name: "public".to_string(),
            kind: SourceConnectorKind::S3,
            public_config: HashMap::from([
                ("bucket".to_string(), "bakrep".to_string()),
                ("endpoint".to_string(), "https://s3.example.org".to_string()),
                ("region".to_string(), "us-east-1".to_string()),
                ("skip_signature".to_string(), "true".to_string()),
            ]),
            secret_config: HashMap::new(),
        }),
        &context,
    )
    .await
    .unwrap();
    let metadata = aruna_core::structs::execution::source_access::SourceMetadata {
        content_length: 3,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let full = build_source_binding(
        aruna_core::structs::execution::staging::StagingStrategy::Reference,
        &created.connector,
        &metadata,
        "SAMD1/a.gff".to_string(),
        None,
        Some(created.connector.connector_id),
    );
    let (compact, root) = RootEntry::compact(&full).unwrap().unwrap();
    assert!(!compact.descriptor.public_config.contains_key("endpoint"));
    let resolve = |source: VersionSourceBinding| {
        let input = ResolveBindingInput {
            source,
            group_id: None,
        };
        drive(ResolveBindingOperation::new(input), &context)
    };
    assert_eq!(
        resolve(compact.clone()).await,
        Err(SourceResolutionError::ResolveFailed)
    );
    let (key_space, key, value) = root_write(&root).unwrap();
    let write = StorageEffect::Write {
        key_space,
        key,
        value,
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(write).await;

    let resolved = resolve(compact).await.unwrap();

    assert_eq!(resolved, resolve(full).await.unwrap());
}

#[test]
fn rejects_absolute_paths() {
    assert!(validate_source_path("/absolute/file.txt", false).is_err());
    assert!(validate_source_path("nested/file.txt", false).is_ok());
}

#[test]
fn rejects_dot_paths() {
    assert!(validate_source_path("", false).is_err());
    assert!(validate_source_path("   ", false).is_err());
    assert!(validate_source_path("./file.txt", false).is_err());
    assert!(validate_source_path("nested/../file.txt", false).is_err());
}

#[test]
fn rejects_aruna_native() {
    let error = build_source_access(
        SourceConnectorKind::ArunaNative,
        &HashMap::from([(
            "endpoint".to_string(),
            "https://native.example.org".to_string(),
        )]),
        None,
        "bucket/key",
        None,
        false,
    )
    .unwrap_err();
    assert_eq!(
        error,
        SourceResolutionError::UnsupportedConnectorKind(SourceConnectorKind::ArunaNative)
    );
}

#[test]
fn native_binding_resolves() {
    let relationship_id = Ulid::from_bytes([7u8; 16]);
    let version_id = Ulid::from_bytes([8u8; 16]);
    let origin = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::ArunaNative,
            public_config: HashMap::from([(
                NATIVE_RELATIONSHIP_ID.to_string(),
                relationship_id.to_string(),
            )]),
            source_path: "source-bucket/nested/data.txt".to_string(),
            version_selector: Some(format!("version:{version_id}")),
            capabilities: Vec::new(),
            origin_node_id: Some(origin),
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };

    let mut operation = ResolveBindingOperation::new(ResolveBindingInput {
        source,
        group_id: None,
    });
    let Ok(Next::Done(access)) = operation.first() else {
        panic!("a native binding resolves without I/O");
    };
    assert_eq!(
        access,
        ResolvedSourceAccess::OpenDal {
            kind: SourceConnectorKind::ArunaNative,
            config: HashMap::from([
                (
                    NATIVE_RELATIONSHIP_ID.to_string(),
                    relationship_id.to_string(),
                ),
                (ORIGIN_NODE_ID.to_string(), origin.to_string()),
            ]),
            path: "source-bucket/nested/data.txt".to_string(),
            version: Some(version_id.to_string()),
        }
    );
}

#[test]
fn native_binding_rejects() {
    let origin = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let source = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::ArunaNative,
            public_config: HashMap::new(),
            source_path: "source-bucket/data.txt".to_string(),
            version_selector: Some(format!("version:{}", Ulid::generate())),
            capabilities: Vec::new(),
            origin_node_id: Some(origin),
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };

    assert_eq!(
        build_binding_access(&source, None),
        Err(SourceResolutionError::ResolveFailed)
    );
}

fn offered_binding(bucket: &str, connector_id: Option<Ulid>) -> VersionSourceBinding {
    VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
            kind: SourceConnectorKind::LocalDirectory,
            public_config: HashMap::from([(
                OFFERED_DIRECTORY_BUCKET.to_string(),
                bucket.to_string(),
            )]),
            source_path: "photos/one.jpg".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id,
        mirrors: Vec::new(),
    }
}

// The root lives only in the device-local registration, so the sync builder
// must refuse the kind outright instead of inventing an access from it.
#[test]
fn offered_needs_registration() {
    assert_eq!(
        build_binding_access(&offered_binding("photos", None), None),
        Err(SourceResolutionError::UnsupportedConnectorKind(
            SourceConnectorKind::LocalDirectory
        ))
    );
}

#[test]
fn offered_read_rejects() {
    assert!(read_offered_effect(&offered_binding("photos", Some(Ulid::generate()))).is_err());
    assert!(read_offered_effect(&offered_binding("", None)).is_err());
    assert!(read_offered_effect(&offered_binding("photos", None)).is_ok());
}

// A registration that is not there must not resolve to some other root.
#[test]
fn offered_missing_registration() {
    assert_eq!(
        resolve_offered_access(
            &offered_binding("photos", None),
            Event::Storage(StorageEvent::ReadResult {
                key: Vec::<u8>::new().into(),
                value: None,
            })
        ),
        Err(SourceResolutionError::NotFound)
    );
}
