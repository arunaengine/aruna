//! Tests adding and removing sources of reference versions under a key prefix.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::time::SystemTime;

use aruna_core::keyspaces::CONNECTOR_REFERENCE_KEYSPACE;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{PortableSourceDescriptor, StagingStrategy};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;

use super::*;

fn connector(byte: u8, endpoint: &str) -> SourceConnector {
    SourceConnector::new(
        Ulid::from_bytes([byte; 16]),
        Ulid::from_bytes([9; 16]),
        "mirror".to_string(),
        SourceConnectorKind::Http,
        HashMap::from([("endpoint".to_string(), endpoint.to_string())]),
        SystemTime::UNIX_EPOCH,
        Default::default(),
    )
}

fn observed() -> SourceMetadata {
    SourceMetadata {
        content_length: 4,
        content_type: None,
        etag: Some("first".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    }
}

fn reference(path: &str) -> BlobVersion {
    let binding = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::new(),
            source_path: path.to_string(),
            version_selector: Some("version:1".to_string()),
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([1; 16])),
        mirrors: Vec::new(),
    };
    let user = UserId::local(Ulid::from_bytes([2; 16]), RealmId([0; 32]));
    let at = SystemTime::UNIX_EPOCH;
    BlobVersion::reference(binding, observed(), at, user, at)
}

fn row(key: &str, version: &BlobVersion) -> (Key, Value) {
    let version_key = VersionKey::new("refseq", key, Ulid::from_bytes([3; 16]));
    (
        version_key.to_bytes().unwrap().into(),
        version.to_bytes().unwrap().into(),
    )
}

fn bucket() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([9; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    }
}

/// The edit's guard reads, answered with `bucket` and, for an addition, `connector`.
fn guarded(bucket: &BucketInfo, connector: Option<&SourceConnector>) -> IoResult {
    let mut values = vec![Some(bucket.to_bytes().unwrap().into())];
    if let Some(connector) = connector {
        values.push(Some(connector.to_bytes().unwrap().into()));
    }
    IoResult::Values(values)
}

fn started(change: SourceChange) -> SourceEditOperation {
    let mut operation = SourceEditOperation::new(SourceEditInput {
        node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        bucket: "refseq".to_string(),
        expected_bucket: bucket().identity(),
        prefix: "genomes/".to_string(),
        exact: false,
        change,
        after: None,
        page: 10,
    });
    assert_eq!(
        operation.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    operation
}

fn edit(change: SourceChange) -> SourceEditOperation {
    let connector = match &change {
        SourceChange::Add { connector, .. } => Some(connector.clone()),
        SourceChange::Remove { .. } => None,
    };
    let mut operation = started(change);
    let scan = operation.next(guarded(&bucket(), connector.as_ref()));
    assert!(matches!(scan, Ok(Next::Call(IoCall::Page { .. }))));
    operation
}

// A bucket recreated under the name, or a connector replaced since authorization, ends the
// edit before any row is read.
#[test]
fn changed_guards_refused() {
    let mirror = connector(5, "https://mirror.example.org");
    let add = || SourceChange::Add {
        mapping: SourceMapping {
            connector_id: mirror.connector_id,
            from: String::new(),
            to: String::new(),
        },
        connector: mirror.clone(),
        access: readers("/sources/refseq/*a.fna"),
    };
    let mut recreated = bucket();
    recreated.created_at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1);
    let mut replaced = mirror.clone();
    replaced
        .public_config
        .insert("endpoint".into(), "https://other.example.org".into());
    let cases = [
        (
            guarded(&recreated, Some(&mirror)),
            SourceEditError::BucketChanged,
        ),
        (
            guarded(&bucket(), Some(&replaced)),
            SourceEditError::ConnectorChanged,
        ),
    ];
    for (read, expected) in cases {
        let mut operation = started(add());
        assert_eq!(operation.next(read), Err(expected));
    }
}

fn written(turn: &Result<Next<SourceEditResult>, SourceEditError>) -> Vec<(KeySpace, Key, Value)> {
    let Ok(Next::Call(IoCall::Write(writes))) = turn else {
        panic!("expected one batch write, got {turn:?}")
    };
    writes.clone()
}

// A mapping adds the mirror's path to every reference under the prefix, once, with a
// connector reference row; versions outside the prefix stay as they are.
#[test]
fn mapping_adds_sources() {
    let mirror = connector(5, "https://mirror.example.org");
    let mapping = SourceMapping {
        connector_id: mirror.connector_id,
        from: "genomes/".to_string(),
        to: "refseq/".to_string(),
    };
    let mut operation = edit(SourceChange::Add {
        mapping,
        connector: mirror.clone(),
        access: readers("/sources/refseq/*a.fna"),
    });
    let first = reference("genomes/a.fna");
    let turn = operation.next(IoResult::Page {
        rows: vec![
            row("genomes/a.fna", &first),
            row("other/b.fna", &reference("genomes/b.fna")),
            // The caller may not read this file's new source, so it stays as it is.
            row("genomes/c.fna", &reference("genomes/c.fna")),
            // A mapped path a server would trim to a readable one is refused.
            row("genomes/ a.fna", &reference("genomes/ a.fna")),
        ],
        next: Some(b"cursor".to_vec().into()),
    });
    let writes = written(&turn);
    assert_eq!(writes.len(), 3, "{writes:?}");
    let references = writes
        .iter()
        .filter(|w| w.0 == CONNECTOR_REFERENCE_KEYSPACE);
    assert_eq!(references.count(), 2);
    let version = BlobVersion::from_bytes(&writes[2].2).unwrap();
    let source = version.source_binding().unwrap();
    assert_eq!(source.mirrors.len(), 1);
    let added = &source.mirrors[0];
    assert_eq!(added.descriptor.source_path, "refseq/a.fna");
    assert_eq!(added.descriptor.version_selector, None);
    assert_eq!(added.connector_id, Some(mirror.connector_id));
    // The same mapping again adds nothing.
    let BlobVersionState::Reference { source, .. } = version.state else {
        unreachable!()
    };
    let mut again = source.clone();
    let mapping = SourceMapping {
        connector_id: mirror.connector_id,
        from: "genomes/".to_string(),
        to: "refseq/".to_string(),
    };
    let node = iroh::SecretKey::from_bytes(&[4; 32]).public();
    assert!(!added_twice(&mut again, (&mapping, &mirror), node));
    let Ok(Next::Done(result)) = operation.next(IoResult::Done) else {
        panic!("expected the edit result");
    };
    assert_eq!((result.scanned, result.changed, result.denied), (4, 1, 2));
    assert_eq!(result.next.as_deref(), Some(&b"cursor"[..]));
}

fn added_twice(
    source: &mut VersionSourceBinding,
    rule: (&SourceMapping, &SourceConnector),
    node_id: NodeId,
) -> bool {
    added(source, &observed(), rule, node_id, |_| true) == Addition::Added
}

/// Access to the sources below `/sources` with READ on `pattern` only and no request rules.
fn readers(pattern: &str) -> Arc<BucketAccess> {
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::request_policy::{CompiledPolicySet, CompiledSets};
    use aruna_core::structs::identity::auth::{AuthContext, Permission, Role};
    use aruna_ops_identity::auth::enforcement::compiled_policies;
    use aruna_ops_identity::auth::permission_rules::{CollectedRole, PermissionRules};
    let role = Role {
        role_id: Ulid::from_bytes([6; 16]),
        name: "reader".into(),
        permissions: [(pattern.to_string(), Permission::READ)].into(),
        assigned_users: Default::default(),
    };
    let collected = CollectedRole {
        role,
        direct: true,
        public: false,
    };
    let rules = PermissionRules::from_roles(vec![collected], None).unwrap();
    let compiled = Arc::new(CompiledPolicySet::compile(&[]).unwrap());
    let compiled = StorageEvent::PoliciesCompiled(CompiledSets(vec![Ok(compiled)]));
    let compiled = IoResult::Event(Box::new(Event::Storage(compiled)));
    let policies = compiled_policies(compiled).unwrap();
    let auth = AuthContext::anonymous(RealmId([0; 32]));
    let access = BucketAccess::from_parts(auth, "/sources".to_string(), rules, policies);
    Arc::new(access)
}

// Removing the first source makes the next one first and drops the first one's validators;
// the last source is never removed.
#[test]
fn removal_keeps_last() {
    let mirror = connector(5, "https://mirror.example.org");
    let mut source = reference("genomes/a.fna").source_binding().unwrap().clone();
    let mapping = SourceMapping {
        connector_id: mirror.connector_id,
        from: "genomes/".to_string(),
        to: "refseq/".to_string(),
    };
    let node = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let rule = (&mapping, &mirror);
    let addition = added(&mut source, &observed(), rule, node, |_| true);
    assert_eq!(addition, Addition::Added);
    let mut kept = source.clone();
    let mut metadata = observed();
    assert_eq!(removed(&mut kept, &mut metadata, None, ""), Removal::Last);
    assert_eq!(kept, source);
    assert_eq!(metadata.etag.as_deref(), Some("first"));
    let first = Some(Ulid::from_bytes([1; 16]));
    // Without checksums nothing proves the next source's bytes, so the first one stays.
    let mut unproven = source.clone();
    assert_eq!(
        removed(&mut unproven, &mut metadata, first, "genomes/"),
        Removal::Unproven
    );
    assert_eq!(unproven, source);
    metadata.digests.insert(
        aruna_core::structs::checksum::ChecksumAlgorithm::Sha256,
        aruna_core::structs::execution::source_access::SourceDigest {
            digest: vec![1; 32],
            scope: aruna_core::structs::execution::source_access::DigestScope::FullObject,
            origin: aruna_core::structs::execution::source_access::DigestOrigin::Manifest,
        },
    );
    assert_eq!(
        removed(&mut source, &mut metadata, first, "genomes/"),
        Removal::Removed
    );
    assert_eq!(source.descriptor.source_path, "refseq/a.fna");
    assert!(source.mirrors.is_empty());
    assert_eq!((&metadata.etag, metadata.last_modified), (&None, None));
    assert_eq!(
        removed(&mut source, &mut metadata, first, "genomes/"),
        Removal::None
    );
}
