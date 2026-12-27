//! Signs a whole admin document with the realm key, for nodes that hold none of its events. It is
//! how a realm goes on after its earlier events were left behind.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::admin_documents::AdminDocumentTarget;
use crate::document::DocumentTarget;
use crate::errors::ConversionError;
use crate::federation::{FederationError, Signable, Signed, Signer};
use crate::reducer::AdminDocumentState;
use crate::reducer::overlay::materialized_realm_config;
use crate::structs::identity::auth::NodeCapabilities;
use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
use crate::structs::identity::group_delete::GroupDeleteRecord;
use crate::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument, RealmId};
use crate::structs::identity::user::User;

/// Domain separator for the signature of the realm key over a state event.
pub const STATE_EVENT_DOMAIN: &str = "aruna-admin-state-event-v1";

/// Room for the rest of a signed event beside its one document event.
const EVENT_BYTES: usize = irokle::MAX_EVENT_BYTES - 64 * 1024;

#[derive(Debug, Error, PartialEq)]
pub enum StateEventError {
    #[error("only the realm key signs a state event, not the key of one node")]
    NoRealmKey,
    #[error("the state is of a document of another realm")]
    OtherRealm,
    #[error("the state does not hold the whole document: {0}")]
    Incomplete(String),
    #[error("the state event has {bytes} bytes and may have {EVENT_BYTES}")]
    TooLarge { bytes: usize },
    #[error(transparent)]
    Signature(#[from] FederationError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
}

/// The state of one document with its clocks. It is installed only where a node has no state of
/// that document, and changes nothing anywhere else.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEvent {
    pub event_id: Ulid,
    pub realm_id: RealmId,
    /// Counts how often the realm left its earlier events behind.
    pub cut: u64,
    pub state: AdminDocumentState,
}

impl Signable for StateEvent {
    const DOMAIN: &'static str = STATE_EVENT_DOMAIN;
    fn realm_id(&self) -> RealmId {
        self.realm_id
    }
}

impl StateEvent {
    /// The signed event. It refuses a state that other nodes could not install, a key that is not
    /// the realm key, and an event too large for a topic.
    pub fn sign(self, capabilities: &NodeCapabilities) -> Result<Signed<Self>, StateEventError> {
        self.document(0)?;
        let signed = Signed::sign(self, capabilities)?;
        if signed.signer != Signer::Realm {
            return Err(StateEventError::NoRealmKey);
        }
        let bytes = postcard::to_allocvec(&signed).map_err(ConversionError::from)?;
        match bytes.len() {
            bytes if bytes > EVENT_BYTES => Err(StateEventError::TooLarge { bytes }),
            _ => Ok(signed),
        }
    }

    /// The document whose topic carries the event; distribution sets use that of the config.
    pub fn sync_target(&self) -> DocumentTarget {
        sync_target(&self.state.target)
    }

    /// What the state says at `now_ms`, or why it is not a whole document of this realm.
    pub fn document(&self, now_ms: u64) -> Result<StatedDocument, StateEventError> {
        let state = &self.state;
        let deleted = state.group_deletion().is_some();
        if let Some(path) = state.undecided().filter(|_| !deleted) {
            let reason = format!("two changes gave `{path}` side by side");
            return Err(StateEventError::Incomplete(reason));
        }
        let whole = match state.target {
            AdminDocumentTarget::RealmConfig { realm_id } if realm_id == self.realm_id => {
                let now = state.revocation_floor.max(now_ms / 1_000);
                let index = state.revocation_index(now);
                let config = materialized_realm_config(realm_id, state, now, now_ms, Some(&index));
                let config = config.ok_or_else(|| "the realm config has no settings".to_string());
                config.map(|config| StatedDocument::Config(Box::new(config)))
            }
            AdminDocumentTarget::Realm { realm_id } if realm_id == self.realm_id => {
                state.whole_rights(realm_id).map(StatedDocument::Rights)
            }
            AdminDocumentTarget::User { user_id } if user_id.realm_id == self.realm_id => {
                Ok(StatedDocument::User(state.whole_user(user_id)))
            }
            AdminDocumentTarget::Group { group_id } => match state.group_deletion() {
                Some(record) => Ok(StatedDocument::DeletedGroup(Box::new(record))),
                None => match state.whole_group(group_id) {
                    Ok((group, _)) if group.realm_id != self.realm_id => {
                        return Err(StateEventError::OtherRealm);
                    }
                    whole => whole.map(|(group, roles)| StatedDocument::Group(group, roles)),
                },
            },
            AdminDocumentTarget::Distribution { realm_id, .. } if realm_id == self.realm_id => {
                let view = state.distribution_view();
                view.map(|_| StatedDocument::Distribution)
                    .ok_or_else(|| "the distribution set has no revision".to_string())
            }
            _ => return Err(StateEventError::OtherRealm),
        };
        whole.map_err(StateEventError::Incomplete)
    }
}

/// The document whose topic carries the changes of `target`.
pub fn sync_target(target: &AdminDocumentTarget) -> DocumentTarget {
    match *target {
        AdminDocumentTarget::Group { group_id } => DocumentTarget::GroupAuthorization { group_id },
        AdminDocumentTarget::Realm { realm_id } => DocumentTarget::RealmAuthorization { realm_id },
        AdminDocumentTarget::User { user_id } => DocumentTarget::User { user_id },
        AdminDocumentTarget::RealmConfig { realm_id }
        | AdminDocumentTarget::Distribution { realm_id, .. } => {
            DocumentTarget::RealmConfig { realm_id }
        }
    }
}

/// The documents a state event installs beside the state itself.
#[derive(Clone, Debug, PartialEq)]
pub enum StatedDocument {
    Config(Box<RealmConfigDocument>),
    Rights(RealmAuthorizationDocument),
    Group(Group, GroupAuthorizationDocument),
    DeletedGroup(Box<GroupDeleteRecord>),
    User(User),
    /// The state holds the signed revisions itself.
    Distribution,
}

/// Checks that the realm key itself signed the event, whoever brought it. A key that the realm
/// lends to a server is not enough: that server could found the realm anew.
pub fn verify_state(signed: &Signed<StateEvent>, realm_id: RealmId) -> Result<(), StateEventError> {
    if signed.signer != Signer::Realm {
        return Err(StateEventError::NoRealmKey);
    }
    Ok(signed.verify(&realm_id)?)
}

#[cfg(test)]
#[path = "state_event_tests.rs"]
mod tests;
