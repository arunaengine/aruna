//! Decides what a peer asking for a shard manifest gets: realm, trust and holder checks first.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{ManifestHeader, ShardManifest, ShardTransportMessage};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::placement::{bucket_membership, resolve_shard_holders};
use aruna_core::structs::identity::node_layout::{DECIDED_ROW, ValuePage};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Key;

use super::{AssembleManifestOperation, ManifestError};
use crate::document_repository::{GetConfigError, GetConfigOperation};

/// What a manifest request is answered with: a refusal or the header of this holder's manifest.
#[derive(Debug, PartialEq)]
pub enum ManifestAnswer {
    Reject(String),
    Manifest(Box<ManifestHeader>),
    /// A page of this migrated node, or nothing if it does not have the value yet.
    MigratedPage(Option<ValuePage>),
}

fn reject(reason: String) -> Result<Next<ManifestAnswer>, IoError> {
    Ok(Next::Done(ManifestAnswer::Reject(reason)))
}

/// Serves one manifest request after checking the realm, the peer and this node's holdership. A
/// page of a migrated node needs no shard.
#[derive(Clone, Debug, PartialEq)]
pub struct ServeManifestOperation {
    local: (NodeId, RealmId),
    peer: NodeId,
    realm_id: RealmId,
    asked: Asked,
    now_ms: u64,
    step: ServeStep,
}

#[derive(Clone, Debug, PartialEq)]
enum Asked {
    Manifest(PlacementRef),
    /// The row of the page.
    Page(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq)]
enum ServeStep {
    Config,
    Assemble,
    Page,
}

impl ServeManifestOperation {
    pub fn new(local: (NodeId, RealmId), peer: NodeId, message: ShardTransportMessage) -> Self {
        let (realm_id, asked) = match message {
            ShardTransportMessage::ManifestRequest {
                realm_id,
                placement,
            } => (realm_id, Asked::Manifest(placement)),
            ShardTransportMessage::MigratedPage {
                realm_id,
                value,
                index,
            } => (realm_id, Asked::Page(value.row(index))),
        };
        Self {
            local,
            peer,
            realm_id,
            asked,
            now_ms: 0,
            step: ServeStep::Config,
        }
    }

    fn check(&mut self, config: &RealmConfigDocument) -> Result<Next<ManifestAnswer>, IoError> {
        let (peer, realm_id) = (self.peer, self.realm_id);
        // Trust gate: only sync-eligible (server-class) realm nodes may fetch a
        // manifest, mirroring the notification/metadata peer checks.
        match config.sync_eligible_nodes() {
            Ok(eligible) if eligible.contains(&peer) => {}
            Ok(_) => {
                return reject(format!(
                    "shard peer `{peer}` is not a sync-eligible node in realm `{realm_id}`"
                ));
            }
            Err(error) => return reject(error.to_string()),
        }
        let placement = match &self.asked {
            Asked::Manifest(placement) => *placement,
            Asked::Page(row) => {
                self.step = ServeStep::Page;
                let rows = [&row[..], DECIDED_ROW];
                let rows = rows.map(|row| (NODE_STATE_KEYSPACE, Key::from(row)));
                return Ok(Next::Call(IoCall::Read(rows.to_vec())));
            }
        };
        // Only a current holder can answer authoritatively for a shard.
        if !resolve_shard_holders(config, &placement).contains(&self.local.0) {
            return reject(format!(
                "node does not hold shard {}/{} in realm `{realm_id}`",
                placement.strategy_id, placement.shard
            ));
        }
        // A transition target is not a holder yet and still has to verify the copy
        // it pulled against this holder, so the derived membership decides here.
        let membership = bucket_membership(config, &placement, self.now_ms);
        if !membership.members.contains(&peer) {
            return reject(format!(
                "shard peer `{peer}` is not a holder for shard {}/{} in realm `{realm_id}`",
                placement.strategy_id, placement.shard
            ));
        }
        self.step = ServeStep::Assemble;
        let assemble = AssembleManifestOperation::new(realm_id, placement);
        Ok(Next::Call(IoCall::child(assemble)))
    }
}

impl Operation for ServeManifestOperation {
    type Output = ManifestAnswer;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<ManifestAnswer>, IoError> {
        let (peer, realm_id) = (self.peer, self.realm_id);
        if realm_id != self.local.1 {
            return reject(format!(
                "shard peer `{peer}` addressed foreign realm `{realm_id}`"
            ));
        }
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ManifestAnswer>, IoError> {
        match self.step {
            ServeStep::Config => {}
            ServeStep::Assemble => {
                return Ok(Next::Done(
                    match result.child::<ShardManifest, ManifestError>()? {
                        Ok(manifest) => {
                            ManifestAnswer::Manifest(Box::new(ManifestHeader::new(&manifest)))
                        }
                        Err(ManifestError(error)) => ManifestAnswer::Reject(error),
                    },
                ));
            }
            ServeStep::Page => {
                let mut rows = result.values()?.into_iter();
                let (page, since) = (rows.next().flatten(), rows.next().flatten());
                let since = since.and_then(|since| <[u8; 8]>::try_from(&since[..]).ok());
                let since = since.map_or(self.now_ms, u64::from_be_bytes);
                let page = page.map(|page| ValuePage {
                    bytes: page.to_vec(),
                    age_ms: self.now_ms.saturating_sub(since),
                });
                return Ok(Next::Done(ManifestAnswer::MigratedPage(page)));
            }
        }
        match result.child::<RealmConfigDocument, GetConfigError>()? {
            Ok(config) => self.check(&config),
            Err(GetConfigError::DocumentNotFound) => {
                reject(format!("realm `{}` config unavailable", self.realm_id))
            }
            Err(error) => reject(error.to_string()),
        }
    }
}

#[cfg(test)]
#[path = "incoming_tests.rs"]
mod tests;
