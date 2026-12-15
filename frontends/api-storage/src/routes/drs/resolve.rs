//! Parses DRS identifiers and resolves them, asking the owner or a holder for remote bytes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::local::{resolve_content_hash, resolve_local};
use super::{DATA_PREFIX, DrsError, ObjectRef, RequestedObjectId, ResolveOutcome, ResolvedObject};
use crate::server::state::{RestInterfaceRuntime, ServerState};
use aruna_clock::unix_timestamp_millis;
use aruna_core::bucket_read::GetBucketOperation;
use aruna_core::node::state::ReadInfoOperation;
use aruna_core::replication_protocol::{LocationSummary, LocationSummaryRequest};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::replication::{
    ArunaArn, ArunaArnType, VersionedObjectArn, W3idIdentifier,
};
use aruna_ops_data::distribution::resolve::{
    GlobalResolution, content_resolved, resolve_content, resolve_version, resolved,
};
use aruna_ops_data::replication::locations::LocationSummaryError;
use aruna_ops_data::replication::locations::holders::{
    HolderAnswer, HolderResolveError, HolderResolveOperation,
};
use aruna_ops_data::replication::locations::remote::RemoteLocationOperation;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_runner::driver::{drive, drive_until};
use tokio::time::Instant;
use tracing::debug;
use ulid::Ulid;

/// `deadline` bounds every routed probe of one request, so a batch can never
/// cost more wall time than a single lookup does.
pub(super) async fn resolve_object(
    state: &ServerState,
    auth: &AuthContext,
    object_id: &str,
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    match parse_object_id(object_id)? {
        RequestedObjectId::CanonicalW3id(hash) => {
            // A local copy the caller may not read leaves distributed copies to try.
            match resolve_content_hash(state, auth, object_id, None, &hash).await? {
                ResolveOutcome::Found(object) => Ok(ResolveOutcome::Found(object)),
                local => {
                    let found = resolve_distributed_hash(state, auth, object_id, hash, deadline);
                    Ok(match (found.await?, local) {
                        (ResolveOutcome::NotFound, local) => local,
                        (ResolveOutcome::Unavailable, ResolveOutcome::Denied) => {
                            ResolveOutcome::Denied
                        }
                        (outcome, _) => outcome,
                    })
                }
            }
        }
        RequestedObjectId::ContentHashArn {
            realm_id,
            node_id,
            hash,
        } => resolve_content_hash(state, auth, object_id, Some((realm_id, node_id)), &hash).await,
        RequestedObjectId::VersionedObject(arn) => {
            resolve_versioned(state, auth, object_id, &arn, deadline).await
        }
        RequestedObjectId::GlobalVersion {
            realm_id,
            version_id,
        } => resolve_global(state, auth, object_id, realm_id, version_id, deadline).await,
    }
}

/// Resolves a bare content hash that no local bucket holds through the content indexes of
/// distributed buckets; the first readable version answers under its global id. An incomplete
/// search without a hit is unavailable, never absent.
async fn resolve_distributed_hash(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    hash: [u8; 32],
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    let resolution = content_resolved(
        drive_until(
            resolve_content(state.get_ctx().node_and_realm(), hash, within(deadline)),
            &state.get_ctx(),
            deadline,
        )
        .await,
    );
    let realm_id = state.get_realm_id();
    let mut denied = false;
    for found in resolution.versions {
        let version_id = found.version_id;
        // One version that cannot be resolved does not end the search for the others.
        match resolve_global(state, auth, requested_id, realm_id, version_id, deadline).await {
            Ok(ResolveOutcome::Found(object)) => return Ok(ResolveOutcome::Found(object)),
            Ok(ResolveOutcome::Denied) => denied = true,
            Ok(ResolveOutcome::NotFound | ResolveOutcome::Unavailable) | Err(_) => {}
        }
    }
    Ok(match (denied, resolution.incomplete) {
        (true, _) => ResolveOutcome::Denied,
        (false, true) => ResolveOutcome::Unavailable,
        (false, false) => ResolveOutcome::NotFound,
    })
}

/// Resolves a distributed bucket's version on any realm node: this node's member answers when
/// it keeps the bytes, otherwise a chosen holder answers for the caller.
async fn resolve_global(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    realm_id: aruna_core::structs::identity::realm::RealmId,
    version_id: Ulid,
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    if realm_id != state.get_realm_id() {
        return Ok(ResolveOutcome::NotFound);
    }
    let context = state.get_ctx();
    let found = match resolved(
        drive_until(
            resolve_version(context.node_and_realm(), version_id, within(deadline)),
            &context,
            deadline,
        )
        .await,
    ) {
        GlobalResolution::Found(found) => found,
        GlobalResolution::NotFound => return Ok(ResolveOutcome::NotFound),
        GlobalResolution::Unavailable => return Ok(ResolveOutcome::Unavailable),
        GlobalResolution::Ambiguous => {
            return Err(DrsError::conflict(
                "more than one distributed bucket holds this version id",
            ));
        }
    };
    let canonical = GlobalId::Version {
        realm_id,
        version_id,
    }
    .to_url();
    let object = ObjectRef {
        bucket: &found.bucket,
        key: &found.key,
        version_id,
        canonical_w3id: &canonical,
    };
    let with_holders = |outcome: ResolveOutcome| match outcome {
        ResolveOutcome::Found(mut resolved) => {
            resolved.holders = found.holders.clone();
            ResolveOutcome::Found(resolved)
        }
        outcome => outcome,
    };
    if found.local {
        // A member without the bytes of the version asks a holder instead.
        match resolve_local(state, auth, requested_id, &object).await? {
            ResolveOutcome::NotFound => {}
            outcome => return Ok(with_holders(outcome)),
        }
    }
    let local = state.get_node_id();
    let remote: Vec<_> = (found.holders.iter().copied())
        .filter(|node_id| *node_id != local)
        .collect();
    // The routing operation chooses, asks and skips the holders; this only maps its answer.
    let request = location_request(state, auth, &object);
    let left = deadline
        .saturating_duration_since(Instant::now())
        .as_millis() as u64;
    let deadline_ms = unix_timestamp_millis().saturating_add(left);
    let routing = HolderResolveOperation::new(remote, request, version_id, deadline_ms);
    let outcome = match drive_until(routing, &context, deadline).await {
        Ok(HolderAnswer::Found {
            node_id,
            summary,
            api_url,
        }) => {
            let origin = origin_url(&api_url);
            match held_object(requested_id, &object, node_id, &summary, origin) {
                Some(resolved) => ResolveOutcome::Found(resolved),
                None => ResolveOutcome::Unavailable,
            }
        }
        Ok(HolderAnswer::Denied) => ResolveOutcome::Denied,
        Ok(HolderAnswer::Unavailable) => ResolveOutcome::Unavailable,
        Err(HolderResolveError::Info(error)) => return Err(DrsError::internal(error.to_string())),
        Err(_) => ResolveOutcome::Unavailable,
    };
    Ok(with_holders(outcome))
}

/// The time left until `deadline`, which a resolve run measures on its own clock.
fn within(deadline: Instant) -> std::time::Duration {
    deadline.saturating_duration_since(Instant::now())
}

async fn resolve_versioned(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    arn: &VersionedObjectArn,
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    // This node serves exactly one realm, so a foreign realm is definitive absence.
    if arn.realm_id != state.get_realm_id() {
        return Ok(ResolveOutcome::NotFound);
    }
    if arn.node_id != state.get_node_id() {
        return resolve_routed(state, auth, requested_id, arn, deadline).await;
    }
    // A member bucket of a distributed bucket is named by the global id, never by a node ARN.
    let member = drive(
        GetBucketOperation::new(arn.bucket.clone()),
        &state.get_ctx(),
    )
    .await
    .is_ok_and(|info| info.distribution.is_some());
    let canonical = match member {
        true => GlobalId::Version {
            realm_id: arn.realm_id,
            version_id: arn.version,
        }
        .to_url(),
        false => arn.to_w3id(),
    };
    let object = ObjectRef {
        bucket: &arn.bucket,
        key: &arn.key,
        version_id: arn.version,
        canonical_w3id: &canonical,
    };
    match resolve_local(state, auth, requested_id, &object).await? {
        // Only this node's current binding was asked, which proves no absence.
        ResolveOutcome::NotFound if member => Err(DrsError::conflict(
            "not resolvable as a node ARN of a distributed bucket; use the global id",
        )),
        outcome => Ok(outcome),
    }
}

/// Resolve a versioned ARN owned by another node in this realm. Only the owner
/// establishes absence; anything short of its answer is `Unavailable`.
async fn resolve_routed(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    arn: &VersionedObjectArn,
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    let context = state.get_ctx();
    let config = match drive(GetConfigOperation::new(arn.realm_id), &context).await {
        Ok(config) => config,
        Err(_) => return Ok(ResolveOutcome::Unavailable),
    };
    // A stale config cannot prove a node is not a member, so absence is not 404.
    if !config.has_node(arn.node_id) {
        return Ok(ResolveOutcome::Unavailable);
    }
    let canonical = arn.to_w3id();
    let object = ObjectRef {
        bucket: &arn.bucket,
        key: &arn.key,
        version_id: arn.version,
        canonical_w3id: &canonical,
    };
    resolve_at(state, auth, requested_id, arn.node_id, &object, deadline).await
}

/// Asks `node_id` about one version for the caller; only its answer establishes absence.
async fn resolve_at(
    state: &ServerState,
    auth: &AuthContext,
    requested_id: &str,
    node_id: aruna_core::id::NodeId,
    object: &ObjectRef<'_>,
    deadline: Instant,
) -> Result<ResolveOutcome, DrsError> {
    let summary = drive_until(
        RemoteLocationOperation::new(node_id, location_request(state, auth, object)),
        &state.get_ctx(),
        deadline,
    )
    .await;
    let summary = match summary {
        Ok(summary) => summary,
        Err(LocationSummaryError::Denied) => return Ok(ResolveOutcome::Denied),
        Err(LocationSummaryError::BucketNotFound) => return Ok(ResolveOutcome::NotFound),
        Err(_) => return Ok(ResolveOutcome::Unavailable),
    };
    if summary.version_id != Some(object.version_id) || !summary.materialized {
        return Ok(ResolveOutcome::NotFound);
    }
    if summary.group_id.is_none() || summary.blob_size.is_none() {
        return Ok(ResolveOutcome::Unavailable);
    }
    let Some(origin) = owner_origin(state, node_id).await? else {
        return Ok(ResolveOutcome::Unavailable);
    };
    let held = held_object(requested_id, object, node_id, &summary, origin);
    Ok(held.map_or(ResolveOutcome::Unavailable, ResolveOutcome::Found))
}

/// The request that asks a node where it keeps `object`, for the caller's authorization.
fn location_request(
    state: &ServerState,
    auth: &AuthContext,
    object: &ObjectRef<'_>,
) -> LocationSummaryRequest {
    LocationSummaryRequest {
        realm_id: state.get_realm_id(),
        bucket: object.bucket.to_string(),
        key: object.key.to_string(),
        version_id: Some(object.version_id),
        auth_context: auth.clone(),
    }
}

/// The object `node_id` answered for, served from `origin`; `None` without its group or size.
fn held_object(
    requested_id: &str,
    object: &ObjectRef<'_>,
    node_id: aruna_core::id::NodeId,
    summary: &LocationSummary,
    origin: String,
) -> Option<ResolvedObject> {
    let (Some(group_id), Some(size)) = (summary.group_id, summary.blob_size) else {
        return None;
    };
    Some(ResolvedObject {
        bucket: object.bucket.to_string(),
        key: object.key.to_string(),
        group_id,
        version_id: object.version_id,
        canonical_w3id: object.canonical_w3id.to_string(),
        requested_id: requested_id.to_string(),
        size,
        hashes: summary.hashes.clone().into_iter().collect(),
        source_metadata: None,
        location: None,
        origin: Some(origin),
        holders: Vec::new(),
        pinned: None,
        answered_by: Some(node_id),
    })
}

/// The owner's published base URL, or `None` when it has not published one.
pub(super) async fn owner_origin(
    state: &ServerState,
    node_id: aruna_core::id::NodeId,
) -> Result<Option<String>, DrsError> {
    let documents = drive(
        ReadInfoOperation::new(vec![node_id]),
        state.get_ctx().as_ref(),
    )
    .await
    .map_err(|error| DrsError::internal(error.to_string()))?;
    let published = documents.get(&node_id).and_then(|doc| doc.urls.api.clone());
    Ok(published.map(|published| origin_url(&published)))
}

/// The base URL of a node's published API.
fn origin_url(published: &str) -> String {
    // The published url is absolute, so no bind address is used.
    let unused = std::net::SocketAddr::from(([0, 0, 0, 0], 0));
    RestInterfaceRuntime::from_bind_address(unused, Some(published)).base_url
}

pub(super) fn parse_object_id(object_id: &str) -> Result<RequestedObjectId, DrsError> {
    if object_id.starts_with(DATA_PREFIX) {
        return match W3idIdentifier::parse(object_id)
            .map_err(|error| DrsError::bad_request(error.to_string()))?
        {
            W3idIdentifier::ContentHash(hash) => Ok(RequestedObjectId::CanonicalW3id(hash)),
            W3idIdentifier::VersionedObject(arn) => Ok(RequestedObjectId::VersionedObject(arn)),
            W3idIdentifier::Global(GlobalId::Set { .. }) => Err(DrsError::bad_request(
                "bucket and prefix ids name no object; use a version id or a content hash",
            )),
            W3idIdentifier::Global(GlobalId::Version {
                realm_id,
                version_id,
            }) => Ok(RequestedObjectId::GlobalVersion {
                realm_id,
                version_id,
            }),
        };
    }
    // The short path form of a global id.
    if object_id.starts_with('/') {
        return match GlobalId::parse(object_id)
            .map_err(|error| DrsError::bad_request(error.to_string()))?
        {
            GlobalId::Version {
                realm_id,
                version_id,
            } => Ok(RequestedObjectId::GlobalVersion {
                realm_id,
                version_id,
            }),
            GlobalId::Set { .. } => Err(DrsError::bad_request(
                "bucket and prefix ids name no object; use a version id or a content hash",
            )),
        };
    }

    let arn =
        ArunaArn::parse(object_id).map_err(|error| DrsError::bad_request(error.to_string()))?;
    debug!(?arn);
    if arn.resource_type == ArunaArnType::S3 {
        return VersionedObjectArn::parse(object_id)
            .map(RequestedObjectId::VersionedObject)
            .map_err(|error| DrsError::bad_request(error.to_string()));
    }
    let hash = decode_blake3_hex(&arn.path)?;

    Ok(RequestedObjectId::ContentHashArn {
        realm_id: arn.realm_id,
        node_id: arn.node_id,
        hash,
    })
}

fn decode_blake3_hex(hash_hex: &str) -> Result<[u8; 32], DrsError> {
    let bytes =
        hex::decode(hash_hex).map_err(|_| DrsError::bad_request("content hash is invalid"))?;
    bytes
        .try_into()
        .map_err(|_| DrsError::bad_request("content hash is invalid"))
}
