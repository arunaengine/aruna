//! Asks a co-holder for the header of its shard manifest and checks that it fits the request.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoResult, Next};
use aruna_core::document::ManifestHeader;
use aruna_core::effects::ShardNetEffect;
use aruna_core::events::ShardNetEvent;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;

use super::{ManifestError, shard_answer, shard_call};

/// Fetches the header of a co-holder's manifest for one shard. A `Reject` from the co-holder
/// (foreign realm, untrusted peer, or a shard it does not hold) surfaces as an error, and so does
/// a header of another shard or holder.
#[derive(Debug, PartialEq)]
pub struct FetchManifestOperation {
    peer: NodeId,
    realm_id: RealmId,
    placement: PlacementRef,
}

impl FetchManifestOperation {
    pub fn new(peer: NodeId, realm_id: RealmId, placement: PlacementRef) -> Self {
        Self {
            peer,
            realm_id,
            placement,
        }
    }

    /// Accepts a header only for the shard and the holder this fetch asked.
    fn check(&self, header: ManifestHeader) -> Result<Next<ManifestHeader>, ManifestError> {
        if header.placement != self.placement {
            return Err(ManifestError(format!(
                "shard manifest placement mismatch: requested {:?}, received {:?}",
                self.placement, header.placement
            )));
        }
        if header.holder != self.peer {
            return Err(ManifestError(format!(
                "shard manifest holder mismatch: requested {}, received {}",
                self.peer, header.holder
            )));
        }
        Ok(Next::Done(header))
    }
}

impl Operation for FetchManifestOperation {
    type Output = ManifestHeader;
    type Error = ManifestError;

    fn first(&mut self) -> Result<Next<ManifestHeader>, ManifestError> {
        Ok(Next::Call(shard_call(ShardNetEffect::FetchManifest {
            peer: self.peer,
            realm_id: self.realm_id,
            placement: self.placement,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ManifestHeader>, ManifestError> {
        match shard_answer(result)? {
            ShardNetEvent::Manifest(header) => self.check(*header.map_err(ManifestError)?),
            ShardNetEvent::NoNetwork => {
                Err(ManifestError("shard fetch needs a net handle".to_string()))
            }
            other => Err(ManifestError(format!("unexpected shard answer {other:?}"))),
        }
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
