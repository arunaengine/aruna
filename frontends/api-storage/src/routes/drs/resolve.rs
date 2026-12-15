//! Parses DRS identifiers and resolves them, asking the owner or a holder for remote bytes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    DATA_PREFIX, DrsError, ObjectRef, RequestedObjectId, ResolveOutcome, decode_blake3_hex,
    held_object, location_request, origin_url, resolve_content_hash, resolve_local,
    resolve_versioned,
};
use crate::server::state::ServerState;
use aruna_clock::unix_timestamp_millis;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::replication::{
    ArunaArn, ArunaArnType, VersionedObjectArn, W3idIdentifier,
};
use aruna_ops_data::distribution::resolve::{
    GlobalResolution, content_resolved, resolve_content, resolve_version, resolved,
};
use aruna_ops_data::replication::locations::holders::{
    HolderAnswer, HolderResolveError, HolderResolveOperation,
};
use aruna_runner::driver::drive_until;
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
