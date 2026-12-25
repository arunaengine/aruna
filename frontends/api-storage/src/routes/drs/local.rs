//! Resolves DRS objects this node holds, by version or by content hash, on its own paths.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{DATA_PREFIX, DrsError, ObjectRef, ResolveOutcome, ResolvedObject};
use crate::auth::ensure_permission;
use crate::error::ServerError;
use crate::server::state::ServerState;
use aruna_core::blob_paths::{ResolvePathsError, ResolvePathsOperation};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{CONTENT_TYPE_KEY, object_permission_path};
use aruna_ops_data::s3::object::head::{HeadObjectError, HeadObjectInput, HeadObjectOperation};
use aruna_runner::driver::drive;
use std::collections::HashMap;
use tracing::debug;

/// Resolves one version of a bucket on this node, checked on this node's own path.
pub(super) async fn resolve_local(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    object: &ObjectRef<'_>,
) -> Result<ResolveOutcome, DrsError> {
    let bucket_info = match drive(
        GetBucketOperation::new(object.bucket.to_string()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(info) => info,
        Err(GetBucketError::NotFound) => return Ok(ResolveOutcome::NotFound),
        Err(error) => {
            return Err(DrsError::internal(error.to_string()));
        }
    };

    let head = match drive(
        HeadObjectOperation::new(HeadObjectInput {
            bucket: object.bucket.to_string(),
            key: object.key.to_string(),
            version_id: Some(object.version_id),
        }),
        &state.get_ctx(),
    )
    .await
    {
        Ok(result) => result,
        Err(
            HeadObjectError::NoSuchKey
            | HeadObjectError::NoSuchVersion
            | HeadObjectError::DeleteMarker,
        ) => return Ok(ResolveOutcome::NotFound),
        Err(error) => {
            return Err(DrsError::internal(error.to_string()));
        }
    };
    let Some(location) = head.location else {
        return Ok(ResolveOutcome::NotFound);
    };

    let path = object_permission_path(
        state.get_realm_id(),
        bucket_info.group_id,
        state.get_node_id(),
        object.bucket,
        object.key,
    );
    if !can_read_path(state, auth, &path).await? {
        return Ok(ResolveOutcome::Denied);
    }

    Ok(ResolveOutcome::Found(ResolvedObject {
        bucket: object.bucket.to_string(),
        key: object.key.to_string(),
        group_id: bucket_info.group_id,
        version_id: object.version_id,
        canonical_w3id: object.canonical_w3id.to_string(),
        requested_id: requested_id.to_string(),
        size: location.blob_size,
        hashes: location.hashes.clone().into_iter().collect(),
        content_type: content_type(head.metadata, head.source_metadata),
        location: Some(location),
        origin: None,
        holders: Vec::new(),
        pinned: None,
        answered_by: None,
    }))
}

pub(super) async fn resolve_content_hash(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    requested_scope: Option<(
        aruna_core::structs::identity::realm::RealmId,
        aruna_core::id::NodeId,
    )>,
    hash: &[u8; 32],
) -> Result<ResolveOutcome, DrsError> {
    if let Some((realm_id, node_id)) = requested_scope
        && (realm_id != state.get_realm_id() || node_id != state.get_node_id())
    {
        return Ok(ResolveOutcome::NotFound);
    }

    let mappings = match drive(ResolvePathsOperation::new(*hash), &state.get_ctx()).await {
        Ok(mappings) => mappings,
        Err(ResolvePathsError::TooManyAliases) => {
            return Err(DrsError::conflict(
                "the content hash names more objects than one lookup reads; it is ambiguous, use the global id or a versioned ARN",
            ));
        }
        Err(error) => return Err(DrsError::internal(error.to_string())),
    };
    debug!(?mappings);

    let mut any_local_mapping = false;
    let mut last_permission_check: Option<(String, bool)> = None;

    for mapping in mappings {
        if mapping.realm_id != state.get_realm_id() || mapping.node_id != state.get_node_id() {
            debug!("Realm id or node id mismatch");
            continue;
        }
        any_local_mapping = true;
        let path = mapping.permission_path();
        let allowed = match &last_permission_check {
            Some((cached_path, allowed)) if cached_path == &path => *allowed,
            _ => {
                let allowed = can_read_path(state, auth, &path).await?;
                last_permission_check = Some((path.clone(), allowed));
                allowed
            }
        };
        if !allowed {
            debug!("No permissions for path: {path}");
            continue;
        }
        let head = match drive(
            HeadObjectOperation::new(HeadObjectInput {
                bucket: mapping.bucket.clone(),
                key: mapping.key.clone(),
                version_id: Some(mapping.version_id),
            }),
            &state.get_ctx(),
        )
        .await
        {
            Ok(result) => result,
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => {
                continue;
            }
            Err(error) => {
                debug!(head_object_error = ?error);
                return Err(DrsError::internal(error.to_string()));
            }
        };
        let Some(location) = head.location else {
            continue;
        };
        if location.get_blake3() != Some(hash.as_slice()) {
            continue;
        }
        return Ok(ResolveOutcome::Found(ResolvedObject {
            bucket: mapping.bucket,
            key: mapping.key,
            group_id: mapping.group_id,
            version_id: mapping.version_id,
            canonical_w3id: format!("{DATA_PREFIX}{}", hex::encode(hash)),
            requested_id: requested_id.to_string(),
            size: location.blob_size,
            hashes: location.hashes.clone().into_iter().collect(),
            content_type: content_type(head.metadata, head.source_metadata),
            location: Some(location),
            origin: None,
            holders: Vec::new(),
            pinned: None,
            answered_by: None,
        }));
    }

    if any_local_mapping {
        Ok(ResolveOutcome::Denied)
    } else {
        Ok(ResolveOutcome::NotFound)
    }
}

async fn can_read_path(
    state: &ServerState,
    auth: &AuthContext,
    path: &str,
) -> Result<bool, DrsError> {
    match ensure_permission(state, auth, path.to_string(), Permission::READ).await {
        Ok(()) => Ok(true),
        Err(ServerError::Forbidden) => Ok(false),
        Err(error) => Err(DrsError::internal(error.to_string())),
    }
}

/// The type stored with an upload, or the one a linked source reported, as S3 answers it.
fn content_type(
    mut metadata: HashMap<String, String>,
    source: Option<SourceMetadata>,
) -> Option<String> {
    let stored = metadata.remove(CONTENT_TYPE_KEY);
    stored.or_else(|| source?.content_type)
}
