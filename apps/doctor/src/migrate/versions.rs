//! Brings stored blob versions to the current shape, stores external bindings compact with their
//! root records, and indexes references by connector.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::session_refs::{self, Layout};
use super::{Rewrites, decode_error};
use crate::explorer::ExplorerError;
use aruna_core::id::NodeId;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::staging::VersionSourceBinding;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::{BackendRef, BlobVersion, BlobVersionState, VersionKey};
use aruna_core::structs::storage::broken::BrokenVersion;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::user::id::UserId;
use aruna_ops_data::connectors::repository::connector_reference_write;
use aruna_ops_data::connectors::root_record::{compact_version, root_write};
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::SystemTime;

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(super) struct LegacyVersion {
    created_at: SystemTime,
    created_by: UserId,
    state: State,
    metadata: HashMap<String, String>,
    published_by: Option<NodeId>,
    placement_policies: Vec<PlacementPolicyRef>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
enum State {
    Materialized {
        blob_hash: [u8; 32],
        backend: BackendRef,
        source: Option<VersionSourceBinding>,
    },
    Reference {
        source: VersionSourceBinding,
        cached_metadata: SourceMetadata,
        last_refresh: SystemTime,
        advance_count: u16,
    },
    Deleted,
}

/// Versions from before a source binding could name its root by digest.
pub(super) const BEFORE_ROOT: Layout = &[("PortableSourceDescriptor", 7)];

/// Versions before origins named the upload client, the job of a source, copy or storage import
/// and the person who started a run. Struct variants are named by their fields; a source was a
/// unit variant then.
pub(super) const BEFORE_JOBS: Layout = &[
    ("job_id", 0),
    ("node_id,device,client", 2),
    ("from,job_id", 1),
    ("backend_id,key,job_id", 2),
    ("run_id,started_by", 1),
];

/// Versions before both source root digests and the origin job fields.
const BEFORE_BOTH: Layout = &[
    ("PortableSourceDescriptor", 7),
    ("job_id", 0),
    ("node_id,device,client", 2),
    ("from,job_id", 1),
    ("backend_id,key,job_id", 2),
    ("run_id,started_by", 1),
];

/// Versions before the distributed bucket fields, whose sources had no digests or namespace.
pub(super) const LAYOUT: Layout = &[
    ("BlobVersion", 6),
    ("PortableSourceDescriptor", 6),
    ("SourceMetadata", 4),
];

/// The same versions whose source binding was stored before it had mirrors.
const BEFORE_MIRRORS: Layout = &[
    ("BlobVersion", 6),
    ("PortableSourceDescriptor", 6),
    ("SourceMetadata", 4),
    ("VersionSourceBinding", 3),
];

impl From<LegacyVersion> for BlobVersion {
    fn from(old: LegacyVersion) -> Self {
        let state = match old.state {
            State::Materialized {
                blob_hash,
                backend,
                source,
            } => BlobVersionState::Materialized {
                blob_hash,
                backend,
                encoding: EncodingClass::Raw,
                source,
            },
            State::Reference {
                source,
                cached_metadata,
                last_refresh,
                advance_count,
            } => BlobVersionState::Reference {
                source,
                cached_metadata,
                last_refresh,
                advance_count,
            },
            State::Deleted => BlobVersionState::Deleted,
        };
        BlobVersion {
            created_at: old.created_at,
            created_by: old.created_by,
            state,
            metadata: old.metadata,
            published_by: old.published_by,
            placement_policies: old.placement_policies,
            original_epoch: Default::default(),
            generation: 0,
            identity: None,
            origin: None,
            hop: None,
        }
    }
}

/// A stored version in the current shape, from whichever shape it was stored in, and whether it
/// was stored in an older one.
fn current_version(value: &[u8]) -> Result<(BlobVersion, bool), postcard::Error> {
    if let Ok(version) = session_refs::decode::<BlobVersion>(value, &[]) {
        return Ok((version, false));
    }
    for layout in [BEFORE_JOBS, BEFORE_ROOT, BEFORE_BOTH] {
        if let Ok(version) = session_refs::decode::<BlobVersion>(value, layout) {
            return Ok((version, true));
        }
    }
    for layout in [LAYOUT, BEFORE_MIRRORS] {
        if let Ok(version) = session_refs::decode::<BlobVersion>(value, layout) {
            return Ok((version, true));
        }
    }
    let legacy = session_refs::decode::<LegacyVersion>(value, LAYOUT)
        .or_else(|_| session_refs::decode::<LegacyVersion>(value, BEFORE_MIRRORS))?;
    Ok((legacy.into(), true))
}

/// Root record rows by digest.
type RootRows = Vec<(Vec<u8>, Vec<u8>)>;

/// Compacted blob versions, extracted root records, and deleted version keys.
pub(super) struct CompactVersions {
    pub(super) rewrites: Rewrites,
    pub(super) roots: RootRows,
    pub(super) deleted: HashSet<Vec<u8>>,
}

/// Stored versions rewritten into the current shape, an external source binding compact, with
/// the root records the compact bindings name, by digest, and deleted version keys.
pub(super) fn compact_rows(
    db: &OptimisticTxDatabase,
    versions: &OptimisticTxKeyspace,
    name: &str,
) -> Result<CompactVersions, ExplorerError> {
    let (mut scanned, mut rows, mut roots, mut deleted) =
        (0, Vec::new(), BTreeMap::new(), HashSet::new());
    for entry in db.read_tx().iter(versions) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        let failed = |error: &dyn std::fmt::Display| decode_error(name, &key, error);
        let (version, relaid) = current_version(&value).map_err(|error| failed(&error))?;
        if matches!(version.state, BlobVersionState::Deleted) {
            deleted.insert(key.to_vec());
        }
        let (version, root) = compact_version(version).map_err(|error| failed(&error))?;
        if let Some(root) = root {
            let (_, digest, record) = root_write(&root).map_err(|error| failed(&error))?;
            roots.insert(digest.to_vec(), record.to_vec());
        } else if !relaid {
            continue;
        }
        let bytes = version.to_bytes().map_err(|error| failed(&error))?;
        rows.push((key.to_vec(), bytes));
    }
    Ok(CompactVersions {
        rewrites: Rewrites { scanned, rows },
        roots: roots.into_iter().collect(),
        deleted,
    })
}

/// Broken versions keep their full bindings; only their shape is brought up to date.
pub(super) fn broken_version(value: &[u8]) -> Result<Option<Vec<u8>>, postcard::Error> {
    if session_refs::decode::<BrokenVersion>(value, &[]).is_ok() {
        return Ok(None);
    }
    let broken = session_refs::decode::<BrokenVersion>(value, BEFORE_JOBS)
        .or_else(|_| session_refs::decode::<BrokenVersion>(value, BEFORE_ROOT))
        .or_else(|_| session_refs::decode::<BrokenVersion>(value, BEFORE_BOTH))
        .or_else(|_| session_refs::decode::<BrokenVersion>(value, LAYOUT))
        .or_else(|_| session_refs::decode::<BrokenVersion>(value, BEFORE_MIRRORS))?;
    Ok(Some(postcard::to_allocvec(&broken)?))
}

/// Connector reference rows missing for reference versions in `rewrites`. Rows already in the
/// current shape were written with their index row; older ones may predate the index.
pub(super) fn reference_rows(
    db: &OptimisticTxDatabase,
    rewrites: &[(Vec<u8>, Vec<u8>)],
    index: &OptimisticTxKeyspace,
    name: &str,
) -> Result<Rewrites, ExplorerError> {
    let read = db.read_tx();
    let mut rows = Vec::new();
    for (key, value) in rewrites {
        let version =
            BlobVersion::from_bytes(value).map_err(|error| decode_error(name, key, error))?;
        let BlobVersionState::Reference { source, .. } = &version.state else {
            continue;
        };
        if source.connector_ids().is_empty() {
            continue;
        }
        let written = VersionKey::from_bytes(key)
            .and_then(|version_key| connector_reference_write(&version, &version_key));
        for (_, row, value) in written.map_err(|error| decode_error(name, key, error))? {
            if read.get(index, row.as_ref())?.is_none() {
                rows.push((row.to_vec(), value.to_vec()));
            }
        }
    }
    Ok(Rewrites {
        scanned: rewrites.len(),
        rows,
    })
}

#[cfg(test)]
mod tests {
    use super::super::migrate_output;
    use super::super::tests::{read, strip, write};
    use super::*;
    use aruna_core::keyspaces::{BLOB_VERSIONS_KEYSPACE, CONNECTOR_REFERENCE_KEYSPACE};
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::{PortableSourceDescriptor, StagingStrategy};
    use aruna_core::structs::identity::realm::RealmId;
    use std::collections::BTreeMap;

    #[test]
    fn adds_raw_encoding() {
        let old = LegacyVersion {
            created_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::nil(RealmId([1; 32])),
            state: State::Materialized {
                blob_hash: [4; 32],
                backend: BackendRef::node_default(),
                source: None,
            },
            metadata: HashMap::from([("a".to_string(), "b".to_string())]),
            published_by: None,
            placement_policies: Vec::new(),
        };
        let deleted = BlobVersion::deleted(SystemTime::UNIX_EPOCH, UserId::default());
        let rows = vec![
            (
                b"old".as_slice(),
                postcard::to_allocvec(&old).expect("encodes"),
            ),
            (b"new".as_slice(), deleted.to_bytes().expect("encodes")),
        ];
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(&path, BLOB_VERSIONS_KEYSPACE, rows);

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.versions_rewritten, 1);
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        let version = BlobVersion::from_bytes(&rows[b"old".as_slice()]).expect("decodes");
        assert_eq!(version.metadata["a"], "b");
        let key = version.location_key().expect("materialized");
        assert_eq!(key.encoding, EncodingClass::Raw);
        assert_eq!(key.blake3_hash, [4; 32]);
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(again.versions_rewritten, 0);
    }

    #[test]
    fn pads_origin_jobs() {
        // Origins stored before the upload client, the copy and import job and the run's
        // starter decode after the migration, with those fields empty.
        use aruna_core::structs::storage::origin::{OriginVersion, VersionOrigin};
        use aruna_core::structs::storage::replication::VersionedObjectArn;
        let realm_id = RealmId([1; 32]);
        let node_id = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let arn = VersionedObjectArn::new(realm_id, node_id, "b", "k", ulid::Ulid::nil());
        let origins = [
            VersionOrigin::Upload {
                node_id,
                device: None,
                client: None,
            },
            VersionOrigin::Copy {
                from: OriginVersion::Node(arn.expect("arn")),
                job_id: None,
            },
            VersionOrigin::Storage {
                backend_id: ulid::Ulid::nil(),
                key: "k".to_string(),
                job_id: None,
            },
            VersionOrigin::Job {
                run_id: ulid::Ulid::nil(),
                started_by: None,
            },
        ];
        let now = SystemTime::UNIX_EPOCH;
        let versions: Vec<BlobVersion> = (origins.iter())
            .map(|origin| BlobVersion {
                origin: Some(origin.clone()),
                ..BlobVersion::deleted(now, UserId::default())
            })
            .collect();
        let keys = [b"upload".as_slice(), b"copy", b"storage", b"job"];
        let rows = (keys.iter().zip(&versions))
            .map(|(key, version)| {
                let current = version.to_bytes().expect("encodes");
                let origin = version.origin.as_ref().expect("origin");
                let nested = postcard::to_allocvec(origin).expect("encodes");
                (*key, strip(&current, &nested, 1))
            })
            .collect();
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(&path, BLOB_VERSIONS_KEYSPACE, rows);
        let stored = read(&path, BLOB_VERSIONS_KEYSPACE);
        assert!(BlobVersion::from_bytes(&stored[b"copy".as_slice()]).is_err());

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.versions_rewritten, 4);
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        for (key, version) in keys.iter().zip(&versions) {
            assert_eq!(
                &BlobVersion::from_bytes(&rows[*key]).expect("decodes"),
                version
            );
        }
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(again.versions_rewritten, 0);
    }

    #[test]
    fn pads_unit_source() {
        // A source origin stored as a unit variant, with and without a hop, gains an empty job;
        // a source origin that named a database entry keeps its bytes. A second pass is a no-op.
        use aruna_core::structs::storage::origin::{OriginVersion, SyncHop, VersionOrigin};
        use aruna_core::structs::storage::replication::VersionedObjectArn;
        let realm_id = RealmId([1; 32]);
        let node_id = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let arn = VersionedObjectArn::new(realm_id, node_id, "b", "k", ulid::Ulid::nil());
        let hop = SyncHop {
            relationship_id: ulid::Ulid::from_parts(5, 5),
            from: OriginVersion::Node(arn.expect("arn")),
        };
        let now = SystemTime::UNIX_EPOCH;
        let source = |hop: Option<SyncHop>| BlobVersion {
            origin: Some(VersionOrigin::Source { job_id: None }),
            hop,
            ..BlobVersion::deleted(now, UserId::default())
        };
        // The unit variant's bytes: the origin's variant index without the job field.
        let unit = |version: &BlobVersion| {
            let current = version.to_bytes().expect("encodes");
            let origin = postcard::to_allocvec(&version.origin).expect("encodes");
            let hop = postcard::to_allocvec(&version.hop).expect("encodes");
            let head = current.len() - origin.len() - hop.len();
            [&current[..head], &origin[..origin.len() - 1], &hop].concat()
        };
        let (bare, hopped) = (source(None), source(Some(hop)));
        let descriptor = PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::new(),
            source_path: "data/a.csv".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        };
        let binding = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: descriptor.clone(),
            connector_id: None,
            mirrors: Vec::new(),
        };
        let metadata = SourceMetadata {
            content_length: 1,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let listed = BlobVersion {
            origin: Some(VersionOrigin::Source {
                job_id: Some(ulid::Ulid::from_parts(6, 6)),
            }),
            ..BlobVersion::reference(binding, metadata, now, UserId::default(), now)
        };
        let descriptor = postcard::to_allocvec(&descriptor).expect("encodes");
        let old_listed = strip(&listed.to_bytes().expect("encodes"), &descriptor, 1);
        let rows = vec![
            (b"bare".as_slice(), unit(&bare)),
            (b"hopped".as_slice(), unit(&hopped)),
            (b"listed".as_slice(), old_listed),
        ];
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(&path, BLOB_VERSIONS_KEYSPACE, rows);

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.versions_rewritten, 3);
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        let decoded = |key: &[u8]| BlobVersion::from_bytes(&rows[key]).expect("decodes");
        assert_eq!(decoded(b"bare"), bare);
        assert_eq!(decoded(b"hopped"), hopped);
        let (listed, _) = compact_version(listed).expect("compacts");
        assert_eq!(decoded(b"listed"), listed);
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(again.versions_rewritten, 0);
    }

    #[test]
    fn pads_binding_mirrors() {
        // A reference stored before its source binding had mirrors decodes with none; the
        // rewrite is the current encoding and a second pass changes nothing.
        let descriptor = PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::new(),
            source_path: "data/b.csv".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        };
        let metadata = SourceMetadata {
            content_length: 7,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let binding = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: descriptor.clone(),
            connector_id: None,
            mirrors: Vec::new(),
        };
        let now = SystemTime::UNIX_EPOCH;
        let reference = BlobVersion::reference(
            binding.clone(),
            metadata.clone(),
            now,
            UserId::default(),
            now,
        );
        let current = reference.to_bytes().expect("encodes");
        let descriptor = postcard::to_allocvec(&descriptor).expect("encodes");
        // The binding as stored then: its descriptor without the last two fields, no mirrors.
        let old_binding = strip(
            &postcard::to_allocvec(&binding).expect("encodes"),
            &descriptor,
            2,
        );
        let head = strip(&current[..current.len() - 5], &descriptor, 2);
        let head = strip(&head, &old_binding, 1);
        let old = strip(
            &head,
            &postcard::to_allocvec(&metadata).expect("encodes"),
            1,
        );
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(
            &path,
            BLOB_VERSIONS_KEYSPACE,
            vec![(b"bound".as_slice(), old)],
        );

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.versions_rewritten, 1);
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        let (compact, _) = compact_version(reference).expect("compacts");
        assert_eq!(
            rows[b"bound".as_slice()],
            compact.to_bytes().expect("encodes")
        );
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(again.versions_rewritten, 0);
    }

    #[test]
    fn pads_distributed_fields() {
        // A reference stored before the distributed bucket fields, source digests and source
        // namespace gains their zero values; the rewrite is the current encoding.
        let descriptor = PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::new(),
            source_path: "data/a.csv".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        };
        let metadata = SourceMetadata {
            content_length: 42,
            content_type: None,
            etag: Some("etag".to_string()),
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: descriptor.clone(),
            connector_id: None,
            mirrors: Vec::new(),
        };
        let now = SystemTime::UNIX_EPOCH;
        let reference =
            BlobVersion::reference(source, metadata.clone(), now, UserId::default(), now);
        let deleted = BlobVersion::deleted(now, UserId::default());
        let current = reference.to_bytes().expect("encodes");
        let head = &current[..current.len() - 5];
        // The namespace and the root are the descriptor's last two fields.
        let head = strip(
            head,
            &postcard::to_allocvec(&descriptor).expect("encodes"),
            2,
        );
        let old = strip(
            &head,
            &postcard::to_allocvec(&metadata).expect("encodes"),
            1,
        );
        let gone = deleted.to_bytes().expect("encodes");
        let rows = vec![
            (b"reference".as_slice(), old),
            (b"deleted".as_slice(), gone[..gone.len() - 5].to_vec()),
        ];
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        write(&path, BLOB_VERSIONS_KEYSPACE, rows);

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.versions_rewritten, 2);
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        let (compact, _) = compact_version(reference).expect("compacts");
        let compact = compact.to_bytes().expect("encodes");
        assert_eq!(rows[b"reference".as_slice()], compact);
        assert_eq!(rows[b"deleted".as_slice()], gone);
    }

    #[test]
    fn stores_roots_once() {
        // Two references to one public S3 source, stored before bindings named their root:
        // both are stored compact and name one root record that gives their settings back.
        use aruna_core::keyspaces::ROOT_RECORD_KEYSPACE;
        use aruna_core::structs::storage::distribution::source_root::{RootEntry, SourceRoot};
        let reference = |path: &str| {
            let source = VersionSourceBinding {
                strategy: StagingStrategy::Reference,
                descriptor: PortableSourceDescriptor {
                    kind: SourceConnectorKind::S3,
                    public_config: HashMap::from([
                        ("bucket".to_string(), "bakrep".to_string()),
                        ("endpoint".to_string(), "https://s3.example.org".to_string()),
                    ]),
                    source_path: path.to_string(),
                    version_selector: None,
                    capabilities: vec!["head".to_string(), "read".to_string()],
                    origin_node_id: None,
                    namespace: None,
                    root: None,
                },
                connector_id: Some(ulid::Ulid::from_bytes([6; 16])),
                mirrors: Vec::new(),
            };
            let metadata = SourceMetadata {
                content_length: 3,
                content_type: None,
                etag: Some("e".to_string()),
                last_modified: None,
                source_version: None,
                digests: BTreeMap::new(),
            };
            let now = SystemTime::UNIX_EPOCH;
            BlobVersion::reference(source, metadata, now, UserId::default(), now)
        };
        let stored = |version: &BlobVersion| {
            let current = version.to_bytes().expect("encodes");
            let descriptor = &version.source_binding().expect("bound").descriptor;
            strip(
                &current,
                &postcard::to_allocvec(descriptor).expect("encodes"),
                1,
            )
        };
        let (first, second) = (reference("a/1.gff"), reference("b/2.gff"));
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        let key = |name: &str, id: u8| {
            let key = VersionKey::new("bucket", name, ulid::Ulid::from_bytes([id; 16]));
            key.to_bytes().expect("key encodes")
        };
        let (first_key, second_key) = (key("a/1.gff", 1), key("b/2.gff", 2));
        let rows = vec![
            (first_key.as_slice(), stored(&first)),
            (second_key.as_slice(), stored(&second)),
        ];
        write(&path, BLOB_VERSIONS_KEYSPACE, rows);

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(
            (output.versions_rewritten, output.source_roots_written),
            (2, 1)
        );
        let roots = read(&path, ROOT_RECORD_KEYSPACE);
        let root = SourceRoot::from_bytes(roots.values().next().expect("one root")).unwrap();
        let rows = read(&path, BLOB_VERSIONS_KEYSPACE);
        let compact = BlobVersion::from_bytes(&rows[&first_key]).expect("decodes");
        let binding = compact.source_binding().expect("bound");
        assert!(binding.descriptor.public_config.is_empty());
        let full = RootEntry::hydrate(binding, &root)
            .unwrap()
            .expect("its root");
        let expected = first.source_binding().expect("bound");
        assert_eq!(
            full.descriptor.public_config,
            expected.descriptor.public_config
        );
        assert_eq!(full.descriptor.source_path, "a/1.gff");
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(
            (again.versions_rewritten, again.source_roots_written),
            (0, 0)
        );
    }

    #[test]
    fn indexes_connector_references() {
        // A reference bound to a connector, stored before bindings named their root and so
        // possibly before the reference index existed.
        let connector_id = ulid::Ulid::from_bytes([6; 16]);
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::S3,
                public_config: HashMap::new(),
                source_path: "data/a.csv".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(connector_id),
            mirrors: Vec::new(),
        };
        let metadata = SourceMetadata {
            content_length: 1,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let now = SystemTime::UNIX_EPOCH;
        let reference = BlobVersion::reference(source, metadata, now, UserId::default(), now);
        let key = VersionKey::new("bucket", "a.csv", ulid::Ulid::from_bytes([7; 16]));
        let key = key.to_bytes().expect("key encodes");
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let database = path.to_str().expect("path");
        let current = reference.to_bytes().expect("encodes");
        let descriptor = &reference.source_binding().expect("bound").descriptor;
        let descriptor = postcard::to_allocvec(descriptor).expect("encodes");
        let value = strip(&current, &descriptor, 1);
        write(&path, BLOB_VERSIONS_KEYSPACE, vec![(key.as_slice(), value)]);

        let output = migrate_output(database).expect("migration runs");

        assert_eq!(output.connector_references_written, 1);
        let rows = read(&path, CONNECTOR_REFERENCE_KEYSPACE);
        let row = [connector_id.to_bytes().as_slice(), &key].concat();
        assert!(rows.contains_key(&row));
        let again = migrate_output(database).expect("migration repeats");
        assert_eq!(again.connector_references_written, 0);
    }

    /// A compact reference to a public S3 source bound to a connector, as an import stores it.
    fn imported(path: &str) -> BlobVersion {
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::S3,
                public_config: HashMap::from([
                    ("bucket".to_string(), "bakrep".to_string()),
                    ("endpoint".to_string(), "https://s3.example.org".to_string()),
                ]),
                source_path: path.to_string(),
                version_selector: None,
                capabilities: vec!["head".to_string(), "read".to_string()],
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(ulid::Ulid::from_bytes([6; 16])),
            mirrors: Vec::new(),
        };
        let metadata = SourceMetadata {
            content_length: 1234,
            content_type: None,
            etag: Some("etag".to_string()),
            last_modified: None,
            source_version: None,
            digests: BTreeMap::new(),
        };
        let now = SystemTime::UNIX_EPOCH;
        let version = BlobVersion::reference(source, metadata, now, UserId::default(), now);
        compact_version(version).expect("compacts").0
    }

    /// Writes `count` imported references with their connector index and head rows.
    fn write_imported(path: &std::path::Path, count: usize) {
        use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
        use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer};
        use fjall::KeyspaceCreateOptions;
        let db = fjall::OptimisticTxDatabase::builder(path).open().unwrap();
        let open = |name| db.keyspace(name, KeyspaceCreateOptions::default).unwrap();
        let versions = open(BLOB_VERSIONS_KEYSPACE);
        let index = open(CONNECTOR_REFERENCE_KEYSPACE);
        let heads = open(BLOB_HEAD_KEYSPACE);
        for chunk in (0..count).collect::<Vec<_>>().chunks(50_000) {
            let mut txn = db.write_tx().unwrap();
            for &at in chunk {
                let name = format!("genomes/{at:09}.gff");
                let id = ulid::Ulid::from_parts(at as u64, 7);
                let version = imported(&name);
                let key = VersionKey::new("bucket", &name, id);
                let (_, row, _) = connector_reference_write(&version, &key).unwrap().remove(0);
                txn.insert(&index, row.to_vec(), b"");
                let value = version.to_bytes().unwrap();
                txn.insert(&versions, key.to_bytes().unwrap(), value);
                let head = BlobHeadKey::new("bucket", &name).to_bytes().unwrap();
                let pointer = CurrentVersionPointer::new(id).to_bytes().unwrap();
                txn.insert(&heads, head, pointer);
            }
            txn.commit().unwrap().unwrap();
        }
    }

    #[test]
    fn keeps_current_rows() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        write_imported(&path, 3);
        let before = read(&path, BLOB_VERSIONS_KEYSPACE);

        let output = migrate_output(path.to_str().expect("path")).expect("migration runs");

        assert_eq!((output.versions_scanned, output.versions_rewritten), (3, 0));
        assert_eq!(output.connector_references_written, 0);
        assert!(output.relaid_rows.is_empty());
        assert_eq!(read(&path, BLOB_VERSIONS_KEYSPACE), before);
    }

    /// Times a migration over current rows; `MIGRATE_ROWS` sets the count, `TMPDIR` the disk.
    #[test]
    #[ignore = "measurement"]
    fn current_rows_timing() {
        let count = std::env::var("MIGRATE_ROWS").map_or(2_000_000, |rows| rows.parse().unwrap());
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("db");
        let started = std::time::Instant::now();
        write_imported(&path, count);
        eprintln!("wrote {count} rows in {:?}", started.elapsed());

        let started = std::time::Instant::now();
        let output = migrate_output(path.to_str().expect("path")).expect("migration runs");

        eprintln!("migrated {count} rows in {:?}", started.elapsed());
        assert_eq!(output.versions_rewritten, 0);
    }
}
