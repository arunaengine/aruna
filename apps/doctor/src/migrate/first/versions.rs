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
#[path = "versions_tests.rs"]
mod tests;
