//! The sync relationship context of one transfer and the mapping of object keys between its
//! source and target prefixes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id::NodeId;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::distribution::delivery::Publication;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::storage::replication_queue::SyncOrigin;
use aruna_core::structs::sync_relationship::{ReferenceHandling, source_suffix};
use ulid::Ulid;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct SyncTransferContext {
    pub(super) target_bucket: String,
    pub(super) source_prefix: Option<String>,
    pub(super) target_prefix: Option<String>,
    pub(super) source_node_id: NodeId,
    pub(super) relationship_id: Ulid,
    pub(super) reference_intent: bool,
    pub(super) reference_handling: ReferenceHandling,
    pub(super) origin: Option<SyncOrigin>,
    pub(super) upstream_sources: Vec<ArunaArn>,
    pub(super) writer_auth_context: Option<AuthContext>,
    /// A coordinator's publication to one member of a distributed bucket.
    pub(super) distribution: Option<Publication>,
}

/// The key a version lands under at the target; a member of a set keeps the key exactly,
/// leading slashes included.
pub(super) fn target_key(sync: &SyncTransferContext, key: &str) -> Option<String> {
    match sync.distribution {
        Some(_) => Some(key.to_string()),
        None => map_sync_key(
            key,
            sync.source_prefix.as_deref(),
            sync.target_prefix.as_deref(),
        ),
    }
}

pub fn map_sync_key(
    source_key: &str,
    source_prefix: Option<&str>,
    target_prefix: Option<&str>,
) -> Option<String> {
    let suffix = match source_prefix {
        Some(prefix) => source_suffix(prefix, source_key)?,
        None => source_key,
    };
    Some(match target_prefix {
        Some(prefix) if prefix.ends_with('/') && suffix.starts_with('/') => {
            format!("{}{}", prefix, &suffix[1..])
        }
        Some(prefix)
            if !prefix.ends_with('/') && !suffix.is_empty() && !suffix.starts_with('/') =>
        {
            format!("{prefix}/{suffix}")
        }
        Some(prefix) => format!("{prefix}{suffix}"),
        None => suffix.trim_start_matches('/').to_string(),
    })
}
