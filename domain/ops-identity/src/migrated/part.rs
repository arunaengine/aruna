//! What one node of a migrated realm brings to the first meeting with the others.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::registers::RegisterWrite;
use super::{DecisionError, refused};
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::document::DocumentTarget;
use aruna_core::id::NodeId;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::Role;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use ulid::Ulid;

/// What one node holds of the config, the rights, the groups, the users and the published buckets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodePart {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub states: Vec<AdminDocumentState>,
    /// The roles as stored beside the states, which can know a role by its id alone.
    pub roles: Vec<(AdminDocumentTarget, Vec<Role>)>,
    /// Changes that did not reach every node.
    pub open_changes: Vec<OpenChange>,
    /// The saves of vaults that nobody needs any more, as this node proves.
    pub replaced_saves: Vec<DocumentTarget>,
    /// All writes of secrets and notification settings. Release 3.0.0-alpha.159 had none, and its
    /// rights and settings mean something else in places.
    pub writes: Option<Vec<RegisterWrite>>,
}

/// A change that did not reach every node. The decided state has to hold it, or it is shown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenChange {
    pub target: AdminDocumentTarget,
    pub event_id: Ulid,
    /// The node that made the change, and its number there.
    pub node_id: NodeId,
    pub sequence: u64,
    pub user_id: UserId,
    /// The kind of the change, and the places it sets, without their values.
    pub kind: String,
    pub paths: Vec<String>,
    pub cause: OpenCause,
}

/// Why a change is open on this node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpenCause {
    /// No other node is known to have it. The node that made it has taken it in.
    Unsent,
    /// This node received it and never took it in, such as when an earlier change is missing.
    Unapplied,
    /// This node refused it, for this reason.
    Refused { reason: String, seen: bool },
    /// This node waits for the node that published it to join the realm.
    Waiting,
}

/// The reasons of the old releases for a change of rights that the node did not judge: it lacked what
/// it needed for that, or the node that passed the change on was not the right one.
const NOT_JUDGED: [&str; 9] = [
    "group does not exist",
    "group authorization state is unavailable",
    "realm authorization state is unavailable",
    "current realm config is unavailable",
    "membership request is unavailable",
    "deletion participant set has not synchronized",
    "document sync target does not belong to the reconciled topic",
    "shard publisher is outside the current holder set",
    "relayed admin event publisher is not a realm relay node",
];

impl OpenCause {
    /// Whether the node looked at the change itself and refused it.
    pub(super) fn denies(&self) -> bool {
        matches!(self, Self::Refused { reason, .. } if !NOT_JUDGED.contains(&&reason[..]))
    }
}

impl NodePart {
    pub fn to_bytes(&self) -> Result<Vec<u8>, DecisionError> {
        postcard::to_allocvec(self).map_err(|error| refused(error.to_string()))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DecisionError> {
        match postcard::take_from_bytes(bytes) {
            Ok((part, [])) => Ok(part),
            Ok(_) => Err(refused("the part of a node is too long".to_string())),
            Err(error) => Err(refused(format!(
                "the part of a node is unreadable: {error}"
            ))),
        }
    }

    /// Names all that this node held, so that it sees whether a decision knew the same.
    pub fn sum(&self) -> Result<[u8; 32], DecisionError> {
        Ok(*blake3::hash(&self.to_bytes()?).as_bytes())
    }

    /// Refuses a part that lacks the written state of one of `documents`. It could not be decided,
    /// and nobody would see that.
    pub fn check_whole(&self, documents: &[AdminDocumentTarget]) -> Result<(), DecisionError> {
        let states = self.states.iter().filter(|state| !state.unwritten());
        let states: BTreeSet<_> = states
            .map(|state| reducer_state_key(&state.target))
            .collect();
        let bare = |target: &&AdminDocumentTarget| !states.contains(&reducer_state_key(target));
        match documents.iter().find(bare) {
            Some(target) => Err(refused(format!("{target:?} has no recorded state"))),
            None => Ok(()),
        }
    }
}
