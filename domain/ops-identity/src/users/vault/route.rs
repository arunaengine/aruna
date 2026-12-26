//! Routes vault changes to a holder and serves vault fetches between realm nodes.
//! A holder checks the forwarded bearer token itself and serves a vault only to its own user.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::VaultQuery;
use aruna_core::events::PeerAuthRefusal;
use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::placement::{holds_placement, target_placement_ref};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::vault::{VaultRecords, VaultRevision};
use aruna_core::user::id::UserId;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use super::read::{AllHeadsOperation, LocalRecordsOperation, ReadVaultConfig, ReadVaultError};
use super::write::{AppendVaultConfig, AppendVaultError, AppendVaultOperation};
use crate::document_repository::{GetConfigError, GetConfigOperation};
use crate::forward::routing::{ForwardHoldersOperation, HolderWriteError};
use crate::forward::write_peer::WritePeerOperation;
use crate::realm::peer_trust::{is_sync_eligible, peer_acts_for};
use aruna_core::metadata::protocol::{
    MetadataReadError, MetadataTransportMessage, WriteAuthError, transport_message_kind,
};
use aruna_core::structs::identity::user::vault::{VaultAppended, VaultRefusal};

#[derive(Debug, Error, PartialEq)]
pub enum VaultRouteError {
    #[error(transparent)]
    Append(#[from] AppendVaultError),
    #[error(transparent)]
    Forward(#[from] HolderWriteError),
    #[error("a vault holder refused the change: {0:?}")]
    Refused(VaultRefusal),
}

impl From<IoError> for VaultRouteError {
    fn from(error: IoError) -> Self {
        Self::Forward(error.into())
    }
}

const PEER_HEADS_DEADLINE: Duration = Duration::from_secs(10);

/// One append on this node, resolving empty local deletes against peer holders.
fn append_call(config: &AppendVaultConfig, auth_token: Option<AuthToken>) -> IoCall {
    IoCall::child(CheckedAppendOperation::new(config.clone(), auth_token))
}

/// Appends on this node when it holds the user's vault, otherwise on one of the
/// holders; a change no holder accepts fails instead of waiting in an outbox.
#[derive(Debug, PartialEq)]
pub struct AppendRoutedOperation {
    config: AppendVaultConfig,
    auth_token: Option<AuthToken>,
    forwarded: bool,
}

impl AppendRoutedOperation {
    pub fn new(config: AppendVaultConfig, auth_token: Option<AuthToken>) -> Self {
        Self {
            config,
            auth_token,
            forwarded: false,
        }
    }

    fn forward(&mut self, holders: &[NodeId]) -> Next<VaultAppended> {
        let message = MetadataTransportMessage::ForwardVaultChange {
            auth_token: self.auth_token.take(),
            record_id: self.config.record_id,
            change: Box::new(self.config.change.clone()),
            created_at_ms: self.config.now_ms,
        };
        self.forwarded = true;
        let local = Some(self.config.node_id);
        let walk = ForwardHoldersOperation::new(local, holders, &message, None, false);
        Next::Call(IoCall::child(walk))
    }
}

impl Operation for AppendRoutedOperation {
    type Output = VaultAppended;
    type Error = VaultRouteError;

    fn first(&mut self) -> Result<Next<VaultAppended>, VaultRouteError> {
        Ok(Next::Call(append_call(
            &self.config,
            self.auth_token.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<VaultAppended>, VaultRouteError> {
        if !self.forwarded {
            return match result.child::<VaultAppended, AppendVaultError>()? {
                Err(AppendVaultError::NotHolder { holders }) => Ok(self.forward(&holders)),
                Err(AppendVaultError::PeerDenied) => Err(HolderWriteError::Forbidden.into()),
                Err(AppendVaultError::PeerUnavailable(reason)) => {
                    Err(HolderWriteError::Undeliverable(reason).into())
                }
                appended => Ok(Next::Done(appended?)),
            };
        }
        match result.child::<MetadataTransportMessage, HolderWriteError>()?? {
            MetadataTransportMessage::ForwardedVaultChange { result } => {
                Ok(Next::Done(result.map_err(VaultRouteError::Refused)?))
            }
            other => Err(HolderWriteError::Undeliverable(format!(
                "holder answered a vault change with {}",
                transport_message_kind(&other)
            ))
            .into()),
        }
    }
}

/// The user a forwarded bearer token names, checked again on this node. Internal
/// principals and path-restricted tokens never reach a vault.
#[derive(Debug, PartialEq)]
struct VaultCallerOperation {
    peer: NodeId,
    realm_id: RealmId,
    auth_token: Option<AuthToken>,
    auth: Option<AuthContext>,
}

impl VaultCallerOperation {
    fn new(peer: NodeId, realm_id: RealmId, auth_token: Option<AuthToken>) -> Self {
        Self {
            peer,
            realm_id,
            auth_token,
            auth: None,
        }
    }
}

impl Operation for VaultCallerOperation {
    type Output = UserId;
    type Error = MetadataReadError;

    fn first(&mut self) -> Result<Next<UserId>, MetadataReadError> {
        let Some(token @ AuthToken::Bearer(_)) = self.auth_token.take() else {
            return Err(MetadataReadError::Unauthorized);
        };
        let check = WritePeerOperation::new(self.peer, token);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<UserId>, MetadataReadError> {
        let Some(auth) = self.auth.take() else {
            let checked = result.child::<AuthContext, PeerAuthRefusal>()?;
            let auth = checked.map_err(|refusal| match refusal {
                PeerAuthRefusal::Unauthorized => MetadataReadError::Unauthorized,
                PeerAuthRefusal::Unavailable(_) => MetadataReadError::Unavailable,
            })?;
            self.auth = Some(auth);
            let read = GetConfigOperation::new(self.realm_id);
            return Ok(Next::Call(IoCall::child(read)));
        };
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(|_| MetadataReadError::Unavailable)?;
        if auth.realm_id != self.realm_id
            || auth.path_restrictions.is_some()
            || !peer_acts_for(&config, self.peer, auth.user_id)
        {
            return Err(MetadataReadError::Forbidden);
        }
        Ok(Next::Done(auth.user_id))
    }
}

type ApplyTurn = Result<Next<MetadataTransportMessage>, IoError>;

/// Runs one forwarded vault change for the user the forwarded token names.
#[derive(Debug, PartialEq)]
pub struct ApplyVaultOperation {
    local: Option<(NodeId, RealmId)>,
    peer: NodeId,
    message: MetadataTransportMessage,
    appending: bool,
}

impl ApplyVaultOperation {
    pub fn new(
        local: Option<(NodeId, RealmId)>,
        peer: NodeId,
        message: MetadataTransportMessage,
    ) -> Self {
        Self {
            local,
            peer,
            message,
            appending: false,
        }
    }

    fn append(&mut self, user_id: UserId) -> ApplyTurn {
        let (
            Some((node_id, realm_id)),
            MetadataTransportMessage::ForwardVaultChange {
                auth_token,
                record_id,
                change,
                created_at_ms,
            },
        ) = (self.local, &self.message)
        else {
            return Ok(Next::Done(
                MetadataTransportMessage::ForwardedWriteUnavailable,
            ));
        };
        let config = AppendVaultConfig {
            node_id,
            realm_id,
            user_id,
            record_id: *record_id,
            change: (**change).clone(),
            now_ms: *created_at_ms,
        };
        self.appending = true;
        Ok(Next::Call(append_call(&config, auth_token.clone())))
    }
}

impl Operation for ApplyVaultOperation {
    type Output = MetadataTransportMessage;
    type Error = IoError;

    fn first(&mut self) -> ApplyTurn {
        let MetadataTransportMessage::ForwardVaultChange { auth_token, .. } = &self.message else {
            return Ok(Next::Done(MetadataTransportMessage::Reject(
                "unexpected vault change".to_string(),
            )));
        };
        let Some((_, realm_id)) = self.local else {
            return Ok(Next::Done(
                MetadataTransportMessage::ForwardedWriteUnavailable,
            ));
        };
        let caller = VaultCallerOperation::new(self.peer, realm_id, auth_token.clone());
        Ok(Next::Call(IoCall::child(caller)))
    }

    fn next(&mut self, result: IoResult) -> ApplyTurn {
        if !self.appending {
            let denied = |error| MetadataTransportMessage::ForwardedWriteDenied { error };
            return match result.child::<UserId, MetadataReadError>()? {
                Ok(user_id) => self.append(user_id),
                Err(MetadataReadError::Unauthorized) => {
                    Ok(Next::Done(denied(WriteAuthError::Unauthorized)))
                }
                Err(MetadataReadError::Forbidden) => {
                    Ok(Next::Done(denied(WriteAuthError::Forbidden)))
                }
                Err(_) => Ok(Next::Done(
                    MetadataTransportMessage::ForwardedWriteUnavailable,
                )),
            };
        }
        let result = match result.child::<VaultAppended, AppendVaultError>()? {
            Ok(appended) => Ok(appended),
            Err(AppendVaultError::Record(_)) => Err(VaultRefusal::Invalid),
            Err(AppendVaultError::TooManyKeys) => Err(VaultRefusal::TooManyKeys),
            Err(AppendVaultError::PeerDenied) => {
                return Ok(Next::Done(MetadataTransportMessage::ForwardedWriteDenied {
                    error: WriteAuthError::Forbidden,
                }));
            }
            // Another holder may still accept it.
            Err(error) => {
                warn!(%error, "Forwarded vault change failed");
                return Ok(Next::Done(
                    MetadataTransportMessage::ForwardedWriteUnavailable,
                ));
            }
        };
        Ok(Next::Done(MetadataTransportMessage::ForwardedVaultChange {
            result,
        }))
    }
}

#[derive(Debug, PartialEq)]
enum ServeStage {
    Config,
    Caller(RealmConfigDocument),
    Records,
}

type ServeTurn = Result<Next<VaultRecords>, MetadataReadError>;

/// Serves this holder's records of one user to a peer.
#[derive(Debug, PartialEq)]
pub struct ServeVaultOperation {
    local: Option<(NodeId, RealmId)>,
    peer: NodeId,
    user_id: UserId,
    query: VaultQuery,
    stage: ServeStage,
}

impl ServeVaultOperation {
    pub fn new(
        local: Option<(NodeId, RealmId)>,
        peer: NodeId,
        user_id: UserId,
        query: VaultQuery,
    ) -> Self {
        Self {
            local,
            peer,
            user_id,
            query,
            stage: ServeStage::Config,
        }
    }

    fn local(&self) -> Result<(NodeId, RealmId), MetadataReadError> {
        self.local.ok_or(MetadataReadError::Unavailable)
    }

    /// A node that holds no replica has nothing to say, so the requester asks the next holder.
    fn read(
        &mut self,
        config: &RealmConfigDocument,
        heads: bool,
        after: Option<Ulid>,
    ) -> ServeTurn {
        let (node_id, realm_id) = self.local()?;
        let (user_id, record) = (self.user_id, Ulid::nil());
        let target = match heads {
            true => DocumentTarget::VaultRevision {
                realm_id,
                user_id,
                revision_id: record,
            },
            false => DocumentTarget::UserKey {
                realm_id,
                user_id,
                record_id: record,
            },
        };
        let placement = target_placement_ref(config, &target, Default::default());
        if !holds_placement(config, &placement, node_id) {
            return Err(MetadataReadError::Unavailable);
        }
        self.stage = ServeStage::Records;
        let read = match (heads, after) {
            (true, Some(after)) => LocalRecordsOperation::heads_after(user_id, after),
            _ => LocalRecordsOperation::new(user_id, heads),
        };
        Ok(Next::Call(IoCall::child(read)))
    }
}

impl Operation for ServeVaultOperation {
    type Output = VaultRecords;
    type Error = MetadataReadError;

    fn first(&mut self) -> ServeTurn {
        let (_, realm_id) = self.local()?;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(&mut self, result: IoResult) -> ServeTurn {
        match std::mem::replace(&mut self.stage, ServeStage::Records) {
            ServeStage::Config => {
                let config = result
                    .child::<RealmConfigDocument, GetConfigError>()?
                    .map_err(|_| MetadataReadError::Unavailable)?;
                match &self.query {
                    VaultQuery::Heads { auth_token } | VaultQuery::HeadsPage { auth_token, .. } => {
                        let (_, realm_id) = self.local()?;
                        let token = auth_token.clone();
                        let caller = VaultCallerOperation::new(self.peer, realm_id, token);
                        self.stage = ServeStage::Caller(config);
                        Ok(Next::Call(IoCall::child(caller)))
                    }
                    VaultQuery::Keys if is_sync_eligible(&config, self.peer) => {
                        self.read(&config, false, None)
                    }
                    VaultQuery::Keys => Err(MetadataReadError::Forbidden),
                }
            }
            ServeStage::Caller(config) => {
                if result.child::<UserId, MetadataReadError>()?? != self.user_id {
                    return Err(MetadataReadError::Forbidden);
                }
                let after = match self.query {
                    VaultQuery::HeadsPage { after, .. } => Some(after),
                    _ => None,
                };
                self.read(&config, true, after)
            }
            ServeStage::Records => {
                let records = result.child::<VaultRecords, MetadataReadError>()??;
                Ok(Next::Done(records))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckedStage {
    Local,
    Peers,
    Retry,
}

/// Runs a local vault append; a delete looks at the peer holders first, so a returning holder
/// also deletes saves that did not reach it yet.
#[derive(Debug, PartialEq)]
struct CheckedAppendOperation {
    config: AppendVaultConfig,
    auth_token: Option<AuthToken>,
    stage: CheckedStage,
    /// The heads a delete found here, and whether one of them is a save.
    local: (Vec<Ulid>, bool),
}

impl Operation for CheckedAppendOperation {
    type Output = VaultAppended;
    type Error = AppendVaultError;

    fn first(&mut self) -> Result<Next<VaultAppended>, AppendVaultError> {
        Ok(Next::Call(retry_append(&self.config, None)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<VaultAppended>, AppendVaultError> {
        match self.stage {
            CheckedStage::Local => match result.child::<VaultAppended, AppendVaultError>()? {
                Err(AppendVaultError::CheckPeers {
                    holders,
                    heads,
                    saved,
                }) => {
                    self.stage = CheckedStage::Peers;
                    self.local = (heads, saved);
                    let read = ReadVaultConfig {
                        node_id: self.config.node_id,
                        realm_id: self.config.realm_id,
                        user_id: self.config.user_id,
                        query: VaultQuery::Heads {
                            auth_token: self.auth_token.clone(),
                        },
                        deadline: PEER_HEADS_DEADLINE,
                    };
                    Ok(Next::Call(IoCall::child(AllHeadsOperation::from_peers(
                        read, holders,
                    ))))
                }
                outcome => Ok(Next::Done(outcome?)),
            },
            CheckedStage::Peers => {
                let (mut observed, mut saved) = std::mem::take(&mut self.local);
                match result.child::<Vec<VaultRevision>, ReadVaultError>()? {
                    Ok(heads) => {
                        saved |= heads.iter().any(|head| head.payload.is_some());
                        observed.extend(heads.iter().map(|head| head.revision_id));
                    }
                    // What is saved here is deleted also while another holder is off.
                    Err(_) if saved => {}
                    Err(ReadVaultError::Denied) => return Err(AppendVaultError::PeerDenied),
                    Err(error) => return Err(AppendVaultError::PeerUnavailable(error.to_string())),
                }
                if !saved {
                    observed.clear();
                }
                self.stage = CheckedStage::Retry;
                Ok(Next::Call(retry_append(&self.config, Some(observed))))
            }
            CheckedStage::Retry => Ok(Next::Done(
                result.child::<VaultAppended, AppendVaultError>()??,
            )),
        }
    }

    fn expected_error(error: &Self::Error) -> bool {
        AppendVaultOperation::expected_error(error)
    }
}

impl CheckedAppendOperation {
    fn new(config: AppendVaultConfig, auth_token: Option<AuthToken>) -> Self {
        Self {
            config,
            auth_token,
            stage: CheckedStage::Local,
            local: (Vec::new(), false),
        }
    }
}

fn retry_append(config: &AppendVaultConfig, observed: Option<Vec<Ulid>>) -> IoCall {
    let seed = config.record_id.to_bytes();
    let config = config.clone();
    let build = move || match &observed {
        Some(ids) => AppendVaultOperation::with_observed(config.clone(), ids.clone()),
        None => AppendVaultOperation::new(config.clone()),
    };
    IoCall::retry_with(build, &seed)
}

#[cfg(test)]
#[path = "route_tests.rs"]
mod tests;
