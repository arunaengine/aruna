//! Routes persistent identifier requests to the one node that owns that document's PID state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::placement::resolve_shard_holders;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::persistent_id::{PersistentIdMapping, PersistentIdStatus};
use aruna_core::structs::placement::binding_directory::BindingError;
use aruna_core::structs::placement::record::{
    DocumentClass, FIRST_GRANTABLE_HANDLE, PlacementScope,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_core::user::id::UserId;
use tracing::warn;
use ulid::Ulid;

use super::{MappingReadOperation, PidChange, PidChangeOperation};
use crate::metadata::api::MetadataApiError;
use crate::metadata::api::readable::RecordReadableOperation;
use crate::metadata::create_document::resolve_metadata_id;
use crate::metadata::forward::replay::{UnprojectedDocument, UnprojectedOperation};
use crate::metadata::forward::write::{MetadataWriteError, read_error, write_error};
use crate::metadata::id_mapping::PersistentIdError;
use crate::metadata::pid_transition::PidTransition;
use crate::metadata::record_reads::DocumentRecordOperation;
use aruna_core::errors::StorageReadError;
use aruna_core::metadata::protocol::{
    MetadataReadError, MetadataTransportMessage, PersistentIdOutcome, PersistentIdRequest,
    PersistentIdResolution,
};
use aruna_ops_identity::auth::bearer_token::AccountDeactivatedOperation;
use aruna_ops_identity::auth::error::{ArunaBearerError, AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::forward::authorize::ForwardAuthError;
use aruna_ops_identity::forward::authorize::ForwardedCallerOperation;
use aruna_ops_identity::forward::authorize::forward_auth_error;
use aruna_ops_identity::forward::authorize::write_check;
use aruna_ops_identity::forward::routing::{ForwardHoldersOperation, HolderWriteError};
use aruna_ops_identity::forward::transport::reject;
use aruna_ops_identity::realm::load_config::config_unavailable;
use aruna_ops_identity::realm::peer_trust::is_sync_eligible;

/// The realm a PID request is for and this node on the network, if it has one.
pub type PidNode = (RealmId, Option<NodeId>);

/// Runs one PID request on the document's authority: here when this node is it or has no
/// network, otherwise forwarded to it.
#[derive(Debug, PartialEq)]
pub struct PidRouteOperation {
    node: PidNode,
    document_id: Ulid,
    request: PersistentIdRequest,
    auth_token: Option<AuthToken>,
    caller: Option<AuthContext>,
    stage: RouteStage,
}

#[derive(Debug, PartialEq)]
enum RouteStage {
    Config,
    Local,
    Forward,
}

impl Operation for PidRouteOperation {
    type Output = PersistentIdOutcome;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        self.route()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        match self.stage {
            RouteStage::Config => {
                let config = pid_config(result)?;
                self.configured(config)
            }
            RouteStage::Local => Ok(Next::Done(
                result.child::<PersistentIdOutcome, MetadataApiError>()??,
            )),
            RouteStage::Forward => Ok(Next::Done(self.forwarded(result)?)),
        }
    }

    // A hidden or refused status is an ordinary answer of a public route, not a node fault.
    fn expected_error(error: &MetadataApiError) -> bool {
        matches!(
            error,
            MetadataApiError::NotFound
                | MetadataApiError::Forbidden
                | MetadataApiError::Unauthorized
        )
    }
}

impl PidRouteOperation {
    /// `caller` is checked for WRITE on the document before identifiers are added, and decides
    /// whether a private status may be shown.
    pub fn new(
        node: PidNode,
        document_id: Ulid,
        request: PersistentIdRequest,
        (auth_token, caller): (Option<AuthToken>, Option<AuthContext>),
    ) -> Self {
        Self {
            node,
            document_id,
            request,
            auth_token,
            caller,
            stage: RouteStage::Config,
        }
    }

    fn local(&mut self) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        self.stage = RouteStage::Local;
        let local = LocalPidOperation::new(
            self.node,
            self.document_id,
            self.request.clone(),
            self.caller.clone(),
        );
        Ok(Next::Call(IoCall::child(local)))
    }

    fn route(&mut self) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        let (realm_id, local_node) = self.node;
        if local_node.is_none() {
            return self.local();
        }
        self.stage = RouteStage::Config;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn configured(
        &mut self,
        config: RealmConfigDocument,
    ) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        let (realm_id, local_node) = self.node;
        let node_id = local_node.ok_or(MetadataApiError::ServiceUnavailable)?;
        let resolve = matches!(self.request, PersistentIdRequest::Resolve { .. });
        let missing = PersistentIdOutcome::Resolution(PersistentIdResolution::Missing);
        if resolve && outside_realm(&config, realm_id, self.document_id) {
            return Ok(Next::Done(missing));
        }
        let authority = match pid_authority_node(&config, realm_id, self.document_id) {
            Some(authority) => authority,
            None if resolve && unplaced(&config, self.document_id) => {
                let unplaced = PersistentIdResolution::Unplaced;
                return Ok(Next::Done(PersistentIdOutcome::Resolution(unplaced)));
            }
            None => return Err(MetadataApiError::ServiceUnavailable),
        };
        if authority == node_id {
            return self.local();
        }
        let config_digest = config
            .digest()
            .map_err(|_| MetadataApiError::ServiceUnavailable)?;
        let auth_token = match &self.request {
            // Identifiers and status reads carry the caller's authority to the authority's check.
            PersistentIdRequest::AddIdentifiers { .. } | PersistentIdRequest::Status => {
                self.caller.clone().map(AuthToken::internal)
            }
            _ => self.auth_token.clone(),
        };
        let message = MetadataTransportMessage::ForwardPersistentId {
            auth_token,
            config_digest,
            document_id: self.document_id,
            request: self.request.clone(),
        };
        self.stage = RouteStage::Forward;
        let forward =
            ForwardHoldersOperation::new(Some(node_id), &[authority], &message, None, false);
        Ok(Next::Call(IoCall::child(forward)))
    }

    fn forwarded(&self, result: IoResult) -> Result<PersistentIdOutcome, MetadataApiError> {
        let response = result.child::<MetadataTransportMessage, HolderWriteError>()?;
        let response = response
            .map_err(MetadataWriteError::from)
            .map_err(write_error)?;
        match response {
            MetadataTransportMessage::ForwardedPersistentId {
                result: Ok(outcome),
            } => Ok(outcome),
            MetadataTransportMessage::ForwardedPersistentId { result: Err(error) } => {
                Err(match error {
                    MetadataReadError::Unauthorized => MetadataApiError::Unauthorized,
                    MetadataReadError::Forbidden => MetadataApiError::Forbidden,
                    MetadataReadError::NotFound => MetadataApiError::NotFound,
                    MetadataReadError::Unavailable
                    | MetadataReadError::TooLarge
                    | MetadataReadError::Refused => MetadataApiError::ServiceUnavailable,
                })
            }
            _ => Err(MetadataApiError::ServiceUnavailable),
        }
    }
}

/// Applies a PID transition, or answers a landing resolution or status read, forwarded to this
/// node as the document's authority. A transition runs the origin's WRITE check again with the
/// caller's authority, and a mint is attributed only to the token's own subject.
#[derive(Debug, PartialEq)]
pub struct ServePidOperation {
    peer: NodeId,
    node: PidNode,
    config_digest: [u8; 32],
    document_id: Ulid,
    request: PersistentIdRequest,
    auth_token: Option<AuthToken>,
    /// Whether the sender is an infrastructure node; a device's internal token is its owner's.
    infrastructure: bool,
    /// The owner of a sending device, whose own token alone the device may forward.
    owner: Option<UserId>,
    stage: ServeStage,
}

#[derive(Debug, PartialEq)]
enum ServeStage {
    Config,
    /// A device's bearer waits for its owner's account status.
    Owner,
    Reader,
    Read,
    Caller,
    Record(AuthContext),
    Checked,
    Answer,
}

impl Operation for ServePidOperation {
    type Output = MetadataTransportMessage;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<MetadataTransportMessage>, MetadataApiError> {
        let (realm_id, _) = self.node;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<MetadataTransportMessage>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, ServeStage::Answer) {
            ServeStage::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.inspect_err(config_unavailable).ok();
                Ok(self.configured(config))
            }
            ServeStage::Owner => match result.child::<bool, ArunaBearerError>()? {
                Ok(false) => Ok(self.dispatch()),
                Ok(true) => Ok(self.refused(ForwardAuthError::Unauthorized)),
                Err(error) => Ok(self.refused(ForwardAuthError::Unavailable(error.to_string()))),
            },
            ServeStage::Reader => match result.child::<AuthContext, ForwardAuthError>()? {
                Ok(auth) => {
                    self.stage = ServeStage::Read;
                    Ok(Next::Call(self.local(Some(auth))))
                }
                Err(error) => Ok(Self::served(Err(read_error(write_denied(error))))),
            },
            ServeStage::Read => {
                let outcome = result.child::<PersistentIdOutcome, MetadataApiError>()?;
                Ok(Self::served(outcome.map_err(read_error)))
            }
            ServeStage::Caller => match result.child::<AuthContext, ForwardAuthError>()? {
                Ok(auth) => Ok(self.caller(auth)),
                Err(error) => Ok(Next::Done(forward_auth_error(error))),
            },
            ServeStage::Record(auth) => {
                match result.child::<Option<MetadataRegistryRecord>, StorageReadError>()? {
                    Ok(record) => Ok(self.recorded(auth, record)),
                    Err(error) => Ok(Next::Done(reject(format!(
                        "metadata registry read failed: {error:?}"
                    )))),
                }
            }
            ServeStage::Checked => match result.child::<(), AuthorizeError>()? {
                Ok(()) => Ok(self.apply()),
                Err(error) => Ok(Next::Done(forward_auth_error(check_failure(error)))),
            },
            ServeStage::Answer => self.answered(result),
        }
    }
}

impl ServePidOperation {
    /// `None` when `message` is no forwarded PID request.
    pub fn new(
        peer: NodeId,
        (realm_id, node_id): (RealmId, NodeId),
        message: MetadataTransportMessage,
    ) -> Option<Self> {
        let MetadataTransportMessage::ForwardPersistentId {
            auth_token,
            config_digest,
            document_id,
            request,
        } = message
        else {
            return None;
        };
        Some(Self {
            peer,
            node: (realm_id, Some(node_id)),
            config_digest,
            document_id,
            request,
            auth_token,
            infrastructure: false,
            owner: None,
            stage: ServeStage::Config,
        })
    }

    fn local(&self, caller: Option<AuthContext>) -> IoCall {
        let local =
            LocalPidOperation::new(self.node, self.document_id, self.request.clone(), caller);
        IoCall::child(local)
    }

    fn served(
        result: Result<PersistentIdOutcome, MetadataReadError>,
    ) -> Next<MetadataTransportMessage> {
        Next::Done(MetadataTransportMessage::ForwardedPersistentId { result })
    }

    fn configured(
        &mut self,
        config: Option<RealmConfigDocument>,
    ) -> Next<MetadataTransportMessage> {
        let (realm_id, local_node) = self.node;
        let Some(node_id) = local_node else {
            return Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable);
        };
        let Some(config) = config.filter(|config| config.digest().ok() == Some(self.config_digest))
        else {
            return Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable);
        };
        if pid_authority_node(&config, realm_id, self.document_id) != Some(node_id) {
            return Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable);
        }
        self.infrastructure = is_sync_eligible(&config, self.peer);
        self.owner = config.node_kind(&self.peer).and_then(|kind| kind.owner());
        let bearer = matches!(self.auth_token, Some(AuthToken::Bearer(_)));
        let resolve = matches!(self.request, PersistentIdRequest::Resolve { .. });
        // Only cutoffs judge a bearer, so a device forwards one only while its owner is active.
        if let Some(owner) = self.owner.filter(|_| bearer && !resolve) {
            self.stage = ServeStage::Owner;
            return Next::Call(IoCall::child(AccountDeactivatedOperation::new(&owner)));
        }
        self.dispatch()
    }

    /// Resolves the caller the token names, or answers a request that needs none.
    fn dispatch(&mut self) -> Next<MetadataTransportMessage> {
        // A status read shows a private mapping only to the caller its token names.
        if let (PersistentIdRequest::Status, Some(token)) = (&self.request, &self.auth_token) {
            self.stage = ServeStage::Reader;
            return self.caller_check(Some(token.clone()));
        }
        if matches!(
            self.request,
            PersistentIdRequest::Resolve { .. } | PersistentIdRequest::Status
        ) {
            self.stage = ServeStage::Read;
            return Next::Call(self.local(None));
        }
        self.stage = ServeStage::Caller;
        self.caller_check(self.auth_token.clone())
    }

    /// The caller `token` names; a device forwards only its owner's, as for other forwarded writes.
    fn caller_check(&self, token: Option<AuthToken>) -> Next<MetadataTransportMessage> {
        let (realm_id, _) = self.node;
        let caller = match (self.owner, token) {
            (Some(_), Some(token)) => {
                ForwardedCallerOperation::owner_token(self.peer, realm_id, token)
            }
            (_, token) => ForwardedCallerOperation::for_token(self.peer, realm_id, token),
        };
        Next::Call(IoCall::child(caller))
    }

    /// A caller refused before its request ran, answered as that request expects.
    fn refused(&self, error: ForwardAuthError) -> Next<MetadataTransportMessage> {
        match self.request {
            PersistentIdRequest::Status => Self::served(Err(read_error(write_denied(error)))),
            _ => Next::Done(forward_auth_error(error)),
        }
    }

    fn caller(&mut self, auth: AuthContext) -> Next<MetadataTransportMessage> {
        // The minting subject is the token's own subject: a routing hop may not attribute a
        // mint to a user it merely relays for.
        let subject = match &self.request {
            PersistentIdRequest::Mint { minted_by, .. } => Some(*minted_by),
            PersistentIdRequest::Withdraw { withdrawn_by, .. } => Some(*withdrawn_by),
            _ => None,
        };
        if subject.is_some_and(|subject| subject != auth.user_id) {
            return Next::Done(forward_auth_error(ForwardAuthError::Forbidden));
        }
        self.stage = ServeStage::Record(auth);
        Next::Call(IoCall::child(DocumentRecordOperation::new(
            self.document_id,
        )))
    }

    fn recorded(
        &mut self,
        auth: AuthContext,
        record: Option<MetadataRegistryRecord>,
    ) -> Next<MetadataTransportMessage> {
        let (realm_id, _) = self.node;
        // Only the mint job on an infrastructure node skips the check; a device is checked.
        let internal =
            self.infrastructure && matches!(&self.auth_token, Some(AuthToken::Internal(_)));
        let path = match (&self.request, record.as_ref()) {
            (PersistentIdRequest::Fail { .. }, _) if !internal => {
                return Next::Done(forward_auth_error(ForwardAuthError::Forbidden));
            }
            (PersistentIdRequest::Mint { .. } | PersistentIdRequest::Fail { .. }, _)
                if internal =>
            {
                return self.apply();
            }
            (PersistentIdRequest::Withdraw { .. }, Some(_)) => {
                format!("/{realm_id}/admin/pids/{}", self.document_id)
            }
            (_, Some(record)) => record.permission_path.clone(),
            // Without a registry row there is no permission path that can authorize it.
            (_, None) => return Next::Done(MetadataTransportMessage::WriteNotFound),
        };
        self.stage = ServeStage::Checked;
        Next::Call(IoCall::child(write_check(&auth, &path)))
    }

    /// The change itself; identifiers were checked above, so the local answer needs no caller.
    fn apply(&mut self) -> Next<MetadataTransportMessage> {
        self.stage = ServeStage::Answer;
        if let PersistentIdRequest::AddIdentifiers { .. } = &self.request {
            let change = transition(&self.request);
            if let Some(change) = change {
                let change = PidChangeOperation::new(self.node, self.document_id, change);
                return Next::Call(IoCall::child(change));
            }
        }
        Next::Call(self.local(None))
    }

    fn answered(
        &self,
        result: IoResult,
    ) -> Result<Next<MetadataTransportMessage>, MetadataApiError> {
        let outcome = match &self.request {
            PersistentIdRequest::AddIdentifiers { .. } => {
                let changed = result.child::<(PersistentIdMapping, bool), PersistentIdError>()?;
                changed
                    .map(|(mapping, changed)| PersistentIdOutcome::Mapping {
                        mapping: Box::new(mapping),
                        changed,
                    })
                    .map_err(pid_error)
            }
            _ => result.child::<PersistentIdOutcome, MetadataApiError>()?,
        };
        Ok(Next::Done(match outcome {
            Ok(outcome) => MetadataTransportMessage::ForwardedPersistentId {
                result: Ok(outcome),
            },
            Err(MetadataApiError::NotFound) => MetadataTransportMessage::WriteNotFound,
            Err(error) => {
                warn!(document_id = %self.document_id, ?error, "Forwarded persistent id request failed");
                MetadataTransportMessage::ForwardedWriteUnavailable
            }
        }))
    }
}

/// Answers one PID request on this node as its authority. Adding identifiers needs the
/// caller's WRITE on the document first; a private status needs its READ on the document, or
/// the WRITE on the PID administration path a withdrawal needs.
#[derive(Debug, PartialEq)]
pub struct LocalPidOperation {
    node: PidNode,
    document_id: Ulid,
    request: PersistentIdRequest,
    caller: Option<AuthContext>,
    stage: LocalStage,
}

#[derive(Debug, PartialEq)]
enum LocalStage {
    Answer,
    Record,
    Checked,
    /// A stored status waits for the registry row that says whether it is public now.
    Visibility(Box<PersistentIdMapping>),
    /// A status without a registry row waits for whether the document is hidden or comes yet.
    Unprojected(Box<PersistentIdMapping>),
    /// A private status waits for the caller's READ on the document.
    Reader(Box<PersistentIdMapping>),
    /// A private status waits for the caller's WRITE on the PID administration path.
    Admin(Box<PersistentIdMapping>),
}

impl Operation for LocalPidOperation {
    type Output = PersistentIdOutcome;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        if !matches!(self.request, PersistentIdRequest::AddIdentifiers { .. }) {
            return self.answer();
        }
        self.stage = LocalStage::Record;
        Ok(Next::Call(IoCall::child(DocumentRecordOperation::new(
            self.document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        match std::mem::replace(&mut self.stage, LocalStage::Answer) {
            LocalStage::Record => {
                let record = result.child::<Option<MetadataRegistryRecord>, StorageReadError>()?;
                let record = record
                    .map_err(|error| {
                        MetadataApiError::Internal(format!(
                            "metadata registry read failed: {error:?}"
                        ))
                    })?
                    .ok_or(MetadataApiError::NotFound)?;
                let caller = self.caller.as_ref().ok_or(MetadataApiError::Unauthorized)?;
                self.stage = LocalStage::Checked;
                Ok(Next::Call(IoCall::child(write_check(
                    caller,
                    &record.permission_path,
                ))))
            }
            LocalStage::Checked => {
                let checked = result.child::<(), AuthorizeError>()?;
                checked.map_err(check_failure).map_err(write_denied)?;
                self.answer()
            }
            LocalStage::Answer => match self.answered(result)? {
                PersistentIdOutcome::Status(Some(mapping)) => Ok(self.visibility(mapping)),
                outcome => Ok(Next::Done(outcome)),
            },
            LocalStage::Visibility(mapping) => {
                let record = result.child::<Option<MetadataRegistryRecord>, StorageReadError>()?;
                let record = record.map_err(|error| {
                    MetadataApiError::Internal(format!("metadata registry read failed: {error:?}"))
                })?;
                if record.is_none() && !mapping.is_retired() {
                    self.stage = LocalStage::Unprojected(mapping);
                    let unprojected = UnprojectedOperation::new(self.document_id);
                    return Ok(Next::Call(IoCall::child(unprojected)));
                }
                self.judged(mapping, record)
            }
            LocalStage::Unprojected(mut mapping) => {
                let unprojected = result.child::<UnprojectedDocument, IoError>()??;
                let record = match unprojected {
                    UnprojectedDocument::Landed(record) => Some(*record),
                    // Active promises that the landing answers, which waits for the projection.
                    UnprojectedDocument::Pending if mapping.is_active() => {
                        mapping.status = PersistentIdStatus::Requested;
                        (mapping.minted_at_ms, mapping.minted_by) = (None, None);
                        None
                    }
                    UnprojectedDocument::Pending
                    | UnprojectedDocument::Deleted
                    | UnprojectedDocument::Unknown => None,
                    // Who could read it when the id was minted says nothing about today.
                    UnprojectedDocument::Hidden => {
                        return Ok(Next::Done(PersistentIdOutcome::Status(None)));
                    }
                };
                self.judged(mapping, record)
            }
            LocalStage::Reader(mapping) => {
                let checked = result.child::<(), AuthorizeError>()?;
                match checked.map_err(check_failure) {
                    Ok(()) => Ok(shown(mapping)),
                    Err(ForwardAuthError::Forbidden) => self.admin_check(mapping),
                    Err(error) => Err(write_denied(error)),
                }
            }
            LocalStage::Admin(mapping) => {
                let checked = result.child::<(), AuthorizeError>()?;
                checked.map_err(check_failure).map_err(write_denied)?;
                Ok(shown(mapping))
            }
        }
    }
}

impl LocalPidOperation {
    pub fn new(
        node: PidNode,
        document_id: Ulid,
        request: PersistentIdRequest,
        caller: Option<AuthContext>,
    ) -> Self {
        Self {
            node,
            document_id,
            request,
            caller,
            stage: LocalStage::Answer,
        }
    }

    fn answer(&mut self) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        let (realm_id, local_node) = self.node;
        self.stage = LocalStage::Answer;
        let call = match &self.request {
            PersistentIdRequest::Status => {
                IoCall::child(MappingReadOperation::new(self.document_id))
            }
            PersistentIdRequest::Resolve { pid } => IoCall::child(LocalResolveOperation::new(
                realm_id,
                self.document_id,
                pid.clone(),
            )),
            request => {
                let change = transition(request).ok_or(MetadataApiError::BadRequest)?;
                let change =
                    PidChangeOperation::new((realm_id, local_node), self.document_id, change);
                IoCall::child(change)
            }
        };
        Ok(Next::Call(call))
    }

    fn answered(&self, result: IoResult) -> Result<PersistentIdOutcome, MetadataApiError> {
        Ok(match &self.request {
            PersistentIdRequest::Status => {
                let mapping = result.child::<Option<PersistentIdMapping>, PersistentIdError>()?;
                PersistentIdOutcome::Status(mapping.map_err(pid_error)?.map(Box::new))
            }
            PersistentIdRequest::Resolve { .. } => PersistentIdOutcome::Resolution(
                result.child::<PersistentIdResolution, MetadataApiError>()??,
            ),
            _ => {
                let changed = result.child::<(PersistentIdMapping, bool), PersistentIdError>()?;
                let (mapping, changed) = changed.map_err(pid_error)?;
                PersistentIdOutcome::Mapping {
                    mapping: Box::new(mapping),
                    changed,
                }
            }
        })
    }

    fn visibility(&mut self, mapping: Box<PersistentIdMapping>) -> Next<PersistentIdOutcome> {
        self.stage = LocalStage::Visibility(mapping);
        Next::Call(IoCall::child(DocumentRecordOperation::new(
            self.document_id,
        )))
    }

    /// The registry row's visibility now wins over the one frozen with the intent; without a
    /// caller a private mapping stays hidden.
    fn judged(
        &mut self,
        mapping: Box<PersistentIdMapping>,
        record: Option<MetadataRegistryRecord>,
    ) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        let public = record
            .as_ref()
            .map(|record| record.public)
            .or(mapping.public);
        if public == Some(true) {
            return Ok(shown(mapping));
        }
        let caller = self.caller.as_ref().ok_or(MetadataApiError::NotFound)?;
        let (realm_id, _) = self.node;
        let path = (mapping.permission_path.clone())
            .or_else(|| record.map(|record| record.permission_path))
            .unwrap_or_else(|| format!("/{realm_id}/admin/pids/**"));
        let check = path_check(realm_id, caller, &path, Permission::READ);
        self.stage = LocalStage::Reader(mapping);
        Ok(Next::Call(check))
    }

    /// Whoever may withdraw the identifier may also read its status.
    fn admin_check(
        &mut self,
        mapping: Box<PersistentIdMapping>,
    ) -> Result<Next<PersistentIdOutcome>, MetadataApiError> {
        let caller = self.caller.as_ref().ok_or(MetadataApiError::NotFound)?;
        let (realm_id, _) = self.node;
        let path = format!("/{realm_id}/admin/pids/{}", self.document_id);
        let check = path_check(realm_id, caller, &path, Permission::WRITE);
        self.stage = LocalStage::Admin(mapping);
        Ok(Next::Call(check))
    }
}

/// The authority's own landing answer: a withdrawn mapping of a public intent is a permanent
/// 410, an active one redirects only while the document is anonymously readable now, and
/// everything else is indistinguishable from unminted.
#[derive(Debug, PartialEq)]
pub struct LocalResolveOperation {
    realm_id: RealmId,
    document_id: Ulid,
    expected_pid: String,
    stage: ResolveStage,
}

#[derive(Debug, PartialEq)]
enum ResolveStage {
    Mapping,
    Record(PersistentIdMapping),
    Unprojected(PersistentIdMapping),
    Readable,
}

impl Operation for LocalResolveOperation {
    type Output = PersistentIdResolution;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<PersistentIdResolution>, MetadataApiError> {
        Ok(Next::Call(IoCall::child(MappingReadOperation::new(
            self.document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PersistentIdResolution>, MetadataApiError> {
        let unavailable = |_| MetadataApiError::ServiceUnavailable;
        match std::mem::replace(&mut self.stage, ResolveStage::Readable) {
            ResolveStage::Mapping => {
                let mapping = result.child::<Option<PersistentIdMapping>, PersistentIdError>()?;
                Ok(self.mapped(mapping.map_err(pid_error)?))
            }
            ResolveStage::Record(mapping) => {
                let record = result.child::<Option<MetadataRegistryRecord>, StorageReadError>()?;
                match record.map_err(unavailable)? {
                    Some(record) => {
                        let readable = RecordReadableOperation::new(self.realm_id, None, record);
                        Ok(Next::Call(IoCall::child(readable)))
                    }
                    // An active mapping without a registry row is a permanent 410 only once
                    // this node has evidence the document was created here and is gone.
                    None => {
                        self.stage = ResolveStage::Unprojected(mapping);
                        let unprojected = UnprojectedOperation::new(self.document_id);
                        Ok(Next::Call(IoCall::child(unprojected)))
                    }
                }
            }
            ResolveStage::Unprojected(mapping) => {
                match result.child::<UnprojectedDocument, IoError>()? {
                    Ok(UnprojectedDocument::Deleted) => {
                        Ok(Next::Done(PersistentIdResolution::Gone {
                            pid: mapping.pid,
                        }))
                    }
                    // A create commits its identifier as active before its document is readable.
                    // A hidden document is not gone for good, so its identifier is not either.
                    Ok(UnprojectedDocument::Pending | UnprojectedDocument::Hidden) => {
                        Ok(Next::Done(PersistentIdResolution::Missing))
                    }
                    Ok(UnprojectedDocument::Landed(record)) => {
                        let readable = RecordReadableOperation::new(self.realm_id, None, *record);
                        Ok(Next::Call(IoCall::child(readable)))
                    }
                    Ok(UnprojectedDocument::Unknown) | Err(_) => {
                        Err(MetadataApiError::ServiceUnavailable)
                    }
                }
            }
            ResolveStage::Readable => match result.child::<(), MetadataApiError>()? {
                Ok(()) => Ok(Next::Done(PersistentIdResolution::Redirect)),
                Err(_) => Ok(Next::Done(PersistentIdResolution::Missing)),
            },
        }
    }
}

impl LocalResolveOperation {
    pub fn new(realm_id: RealmId, document_id: Ulid, expected_pid: String) -> Self {
        Self {
            realm_id,
            document_id,
            expected_pid,
            stage: ResolveStage::Mapping,
        }
    }

    fn mapped(&mut self, mapping: Option<PersistentIdMapping>) -> Next<PersistentIdResolution> {
        let Some(mapping) = mapping.filter(|mapping| mapping.pid == self.expected_pid) else {
            return Next::Done(PersistentIdResolution::Missing);
        };
        if mapping.is_retired() {
            // The record may be gone, so a withdrawal keeps the visibility frozen at creation.
            return Next::Done(match mapping.public {
                Some(false) => PersistentIdResolution::Missing,
                _ => PersistentIdResolution::Gone { pid: mapping.pid },
            });
        }
        if !mapping.is_active() {
            return Next::Done(PersistentIdResolution::Missing);
        }
        self.stage = ResolveStage::Record(mapping);
        Next::Call(IoCall::child(DocumentRecordOperation::new(
            self.document_id,
        )))
    }
}

/// The one node that owns a document's PID state: rank-0 holder of the placement
/// derived from the structured id, never the registry row (a delete removes it
/// while the mapping must survive for a permanent 410). All nodes derive the same.
pub fn pid_authority_node(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    document_id: Ulid,
) -> Option<NodeId> {
    let placement = resolve_metadata_id(config, realm_id, None, document_id).ok()?;
    resolve_shard_holders(config, &placement).first().copied()
}

/// The mapping and whether this call changed it, from a mapping outcome.
pub fn outcome_mapping(
    outcome: PersistentIdOutcome,
) -> Result<(PersistentIdMapping, bool), MetadataApiError> {
    match outcome {
        PersistentIdOutcome::Mapping { mapping, changed } => Ok((*mapping, changed)),
        _ => Err(MetadataApiError::ServiceUnavailable),
    }
}

/// The stored mapping, from a status outcome.
pub fn outcome_status(
    outcome: PersistentIdOutcome,
) -> Result<Option<PersistentIdMapping>, MetadataApiError> {
    match outcome {
        PersistentIdOutcome::Status(mapping) => Ok(mapping.map(|mapping| *mapping)),
        _ => Err(MetadataApiError::ServiceUnavailable),
    }
}

/// The landing answer, from a resolution outcome.
pub fn outcome_resolution(
    outcome: PersistentIdOutcome,
) -> Result<PersistentIdResolution, MetadataApiError> {
    match outcome {
        PersistentIdOutcome::Resolution(resolution) => Ok(resolution),
        _ => Err(MetadataApiError::ServiceUnavailable),
    }
}

pub fn pid_error(error: PersistentIdError) -> MetadataApiError {
    match error {
        PersistentIdError::DocumentMissing | PersistentIdError::IntentMissing => {
            MetadataApiError::NotFound
        }
        error => MetadataApiError::Internal(error.to_string()),
    }
}

/// True only when the id provably names no metadata placement of this realm: it is no
/// structured id, or its binding has another class or realm. Unknown, conflicting or partial
/// bindings may still be replicating, so they stay an unreachable authority.
fn outside_realm(config: &RealmConfigDocument, realm_id: RealmId, document_id: Ulid) -> bool {
    let Ok(id) = MetaResourceId::from_bytes(document_id.to_bytes()) else {
        return true;
    };
    let bucket_count = |strategy_id: Ulid| {
        config
            .strategy(&strategy_id)
            .and_then(|strategy| u16::try_from(strategy.shard_count).ok())
    };
    match config.binding_directory().resolve_id(&id, bucket_count) {
        Ok(binding) => {
            binding.document_class != DocumentClass::Metadata
                || matches!(binding.scope, PlacementScope::Realm(owner) if owner != realm_id)
        }
        Err(_) => false,
    }
}

/// True when the id's handle has no binding here and lies in no granted handle range, so no
/// node can have bound it yet; a covered handle may still be replicating its binding.
fn unplaced(config: &RealmConfigDocument, document_id: Ulid) -> bool {
    let Ok(id) = MetaResourceId::from_bytes(document_id.to_bytes()) else {
        return false;
    };
    let handle = id.placement_handle();
    let unbound = matches!(
        config.binding_directory().resolve(handle),
        Err(BindingError::Unknown(_))
    );
    unbound
        && handle.get() >= FIRST_GRANTABLE_HANDLE
        && !config
            .placement_handle_ranges
            .iter()
            .any(|range| range.contains(handle.get()))
}

/// The realm config a PID route needs, or why it has none.
fn pid_config(result: IoResult) -> Result<RealmConfigDocument, MetadataApiError> {
    (result.child::<RealmConfigDocument, GetConfigError>()?).map_err(|error| {
        config_unavailable(&error);
        MetadataApiError::ServiceUnavailable
    })
}

/// The change a transition request asks for.
fn transition(request: &PersistentIdRequest) -> Option<PidChange> {
    let transition = match request.clone() {
        PersistentIdRequest::Mint {
            minted_by,
            minted_at_ms,
        } => PidTransition::Mint {
            minted_by,
            minted_at_ms,
        },
        PersistentIdRequest::Withdraw {
            withdrawn_by,
            reason,
            withdrawn_at_ms,
        } => PidTransition::Withdraw {
            withdrawn_by,
            reason,
            withdrawn_at_ms,
        },
        PersistentIdRequest::Fail { failure } => PidTransition::Fail { failure },
        PersistentIdRequest::AddIdentifiers {
            identifiers,
            occurred_at_ms,
        } => {
            return Some(PidChange::AddIdentifiers {
                identifiers,
                occurred_at_ms,
            });
        }
        PersistentIdRequest::Resolve { .. } | PersistentIdRequest::Status => return None,
    };
    Some(PidChange::Transition(transition))
}

/// The status a caller was allowed to see.
fn shown(mapping: Box<PersistentIdMapping>) -> Next<PersistentIdOutcome> {
    Next::Done(PersistentIdOutcome::Status(Some(mapping)))
}

/// The caller's `permission` on `path`, judged as the REST routes judge it.
fn path_check(
    realm_id: RealmId,
    caller: &AuthContext,
    path: &str,
    permission: Permission,
) -> IoCall {
    let extras = PolicyRequestExtras::rest();
    IoCall::child(AuthorizeOperation::new(
        realm_id,
        caller,
        path,
        &permission,
        extras,
    ))
}

fn write_denied(error: ForwardAuthError) -> MetadataApiError {
    match error {
        ForwardAuthError::Unauthorized => MetadataApiError::Unauthorized,
        ForwardAuthError::Forbidden => MetadataApiError::Forbidden,
        ForwardAuthError::Unavailable(_) => MetadataApiError::ServiceUnavailable,
    }
}

/// A failed check of a PID request: an unreadable policy state stays a retryable outage, never
/// a refusal that hides an identifier or denies its change.
fn check_failure(error: AuthorizeError) -> ForwardAuthError {
    match error {
        AuthorizeError::Policy(PolicyEnforcementError::Unavailable(reason)) => {
            ForwardAuthError::Unavailable(reason)
        }
        error => ForwardAuthError::from(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::metadata::protocol::WriteAuthError;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::structs::persistent_id::{PersistentIdFailure, PersistentIdRevision};
    use aruna_core::structs::placement::record::{
        FIRST_GRANTABLE_HANDLE, HANDLE_RANGE_SIZE, HandleRange, METADATA_HANDLE, PlacementBinding,
        PlacementRef,
    };
    use aruna_core::structured_id::{BucketId, PlacementHandle, StructuredId};
    use aruna_ops_identity::forward::write_peer::WritePeerOperation;

    type LocalTurn = Result<Next<PersistentIdOutcome>, MetadataApiError>;
    type ServeTurn = Result<Next<MetadataTransportMessage>, MetadataApiError>;

    fn minted(handle: u32) -> Ulid {
        let handle = PlacementHandle::new(handle).unwrap();
        let bucket = BucketId::new(0).unwrap();
        MetaResourceId::from_parts(1, handle, bucket, 7)
            .unwrap()
            .as_ulid()
    }

    #[test]
    fn outside_only_provably() {
        let realm_id = RealmId::from_bytes([5; 32]);
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.seed_default_placement();
        let strategy_id = config.default_strategy_id.unwrap();
        let owner = iroh::SecretKey::from_bytes(&[8; 32]).public();
        let range_id = Ulid::from_bytes([19; 16]);
        config.placement_handle_ranges.push(HandleRange {
            range_id,
            owner,
            start: FIRST_GRANTABLE_HANDLE,
            end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
        });
        let bind = |handle, scope, document_class| PlacementBinding {
            handle: PlacementHandle::new(handle).unwrap(),
            scope,
            document_class,
            strategy_id,
            allocator_range_id: Some(range_id),
            allocated_by: Some(owner),
            allocated_at_ms: Some(1),
        };
        let other = RealmId::from_bytes([6; 32]);
        config.placement_bindings.extend([
            bind(
                500,
                PlacementScope::Realm(realm_id),
                DocumentClass::JobControl,
            ),
            bind(501, PlacementScope::Realm(other), DocumentClass::Metadata),
            bind(
                502,
                PlacementScope::Group(Ulid::from_bytes([1; 16])),
                DocumentClass::Metadata,
            ),
            bind(
                504,
                PlacementScope::Realm(realm_id),
                DocumentClass::Metadata,
            ),
            bind(504, PlacementScope::Realm(other), DocumentClass::Metadata),
        ]);
        // No structured id, another class or another realm: never minted here, a 404.
        let reserved = Ulid::from_parts(1_700_000_000_000, 0x1234_5678);
        assert!(outside_realm(&config, realm_id, reserved));
        assert!(outside_realm(&config, realm_id, minted(500)));
        assert!(outside_realm(&config, realm_id, minted(501)));
        assert!(!outside_realm(&config, realm_id, minted(METADATA_HANDLE)));
        assert!(!outside_realm(&config, realm_id, minted(502)));
        // An unbound, conflicting or out of range placement, as a v2 id carries, may still be
        // replicating: unavailable, not 404.
        let legacy = Ulid::from_string("01H8Y3R7Z5X9C2V4B6N8M0Q1W3").unwrap();
        assert!(!outside_realm(&config, realm_id, legacy));
        assert!(!outside_realm(&config, realm_id, minted(503)));
        assert!(!outside_realm(&config, realm_id, minted(504)));
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let far = MetaResourceId::from_parts(1, handle, BucketId::new(4095).unwrap(), 7).unwrap();
        assert!(!outside_realm(&config, realm_id, far.as_ulid()));
        // Only an unbound handle that no granted range covers is unplaced; the rest may replicate.
        assert!(unplaced(
            &config,
            minted(FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE)
        ));
        for handle in [METADATA_HANDLE, 2, 503, 504] {
            assert!(!unplaced(&config, minted(handle)), "{handle}");
        }
        assert!(!unplaced(&config, reserved));
        // A strategy unknown here is indeterminate too.
        config
            .strategies
            .retain(|strategy| strategy.strategy_id != strategy_id);
        assert!(!outside_realm(&config, realm_id, minted(METADATA_HANDLE)));
    }

    fn realm() -> RealmId {
        RealmId::from_bytes([8; 32])
    }

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn document() -> Ulid {
        let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
        let id = MetaResourceId::from_parts(1, handle, BucketId::new(9).unwrap(), 1).unwrap();
        id.as_ulid()
    }

    fn caller(seed: u8) -> AuthContext {
        AuthContext {
            user_id: UserId::local(Ulid::from_bytes([seed; 16]), realm()),
            ..AuthContext::anonymous(realm())
        }
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn permission_path() -> String {
        let group_id = Ulid::from_bytes([3; 16]);
        MetadataRegistryRecord::permission_path_for(&realm(), group_id, "docs/one", document())
    }

    /// A stored mapping whose intent froze `public`.
    fn mapping(public: bool) -> PersistentIdMapping {
        let revision = PersistentIdRevision {
            event_id: Ulid::from_bytes([5; 16]),
            actor: node(1),
            occurred_at_ms: 1,
        };
        let job_id = JobId::from_bytes([6; 16]);
        let requested_by = caller(1).user_id;
        let path = permission_path();
        PersistentIdMapping::requested(
            document(),
            false,
            requested_by,
            job_id,
            public,
            path,
            revision,
        )
    }

    /// The document's registry row, `public` now.
    fn record(public: bool) -> MetadataRegistryRecord {
        MetadataRegistryRecord {
            realm_id: realm(),
            group_id: Ulid::from_bytes([3; 16]),
            document_id: document(),
            document_path: "docs/one".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document()),
            public,
            permission_path: permission_path(),
            placement: PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: Ulid::from_bytes([1; 16]),
            last_event_id: Ulid::from_bytes([1; 16]),
        }
    }

    /// A status read by `viewer` of `stored`, answered up to its registry row read.
    fn status_read(viewer: Option<AuthContext>, stored: PersistentIdMapping) -> LocalPidOperation {
        let request = PersistentIdRequest::Status;
        let mut local = LocalPidOperation::new((realm(), None), document(), request, viewer);
        let read = IoCall::child(MappingReadOperation::new(document()));
        assert_eq!(local.first(), Ok(Next::Call(read)));
        let row = IoCall::child(DocumentRecordOperation::new(document()));
        let asked = local.next(child(Ok::<_, PersistentIdError>(Some(stored))));
        assert_eq!(asked, Ok(Next::Call(row)));
        local
    }

    fn row(record: Option<MetadataRegistryRecord>) -> IoResult {
        child(Ok::<_, StorageReadError>(record))
    }

    fn shown_status(stored: PersistentIdMapping) -> LocalTurn {
        Ok(Next::Done(PersistentIdOutcome::Status(Some(Box::new(
            stored,
        )))))
    }

    /// The permission check a status read asks for, built independently of the operation.
    fn asked_check(viewer: &AuthContext, path: &str, permission: Permission) -> LocalTurn {
        let extras = PolicyRequestExtras::rest();
        let check = AuthorizeOperation::new(realm(), viewer, path, &permission, extras);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn admin_path() -> String {
        format!("/{}/admin/pids/{}", realm(), document())
    }

    fn allowed() -> IoResult {
        child(Ok::<(), AuthorizeError>(()))
    }

    fn denied() -> IoResult {
        child(Err::<(), _>(AuthorizeError::PermissionDenied))
    }

    #[test]
    fn private_status_hidden() {
        // Without a caller a private mapping is refused like a missing document.
        let mut local = status_read(None, mapping(false));
        let answer = local.next(row(Some(record(false))));
        assert_eq!(answer, Err(MetadataApiError::NotFound));
    }

    #[test]
    fn public_status_shown() {
        let mut local = status_read(None, mapping(true));
        assert_eq!(
            local.next(row(Some(record(true)))),
            shown_status(mapping(true))
        );
        // Without a registry row the visibility frozen with the intent decides, unless the document
        // is hidden, which looks unminted whatever it was.
        let unread = |public, known| {
            let mut local = status_read(None, mapping(public));
            assert_eq!(local.next(row(None)), Ok(Next::Call(unprojected())));
            local.next(child(Ok::<_, IoError>(known)))
        };
        let pending = UnprojectedDocument::Pending;
        assert_eq!(unread(true, pending.clone()), shown_status(mapping(true)));
        assert_eq!(unread(false, pending), Err(MetadataApiError::NotFound));
        let unminted = Ok(Next::Done(PersistentIdOutcome::Status(None)));
        assert_eq!(unread(true, UnprojectedDocument::Hidden), unminted);
    }

    /// Asks what the projection of a document without a registry row does.
    fn unprojected() -> IoCall {
        IoCall::child(UnprojectedOperation::new(document()))
    }

    fn activated() -> PersistentIdMapping {
        let mut mapping = mapping(true);
        assert!(mapping.activate(caller(1).user_id, mapping.revision));
        mapping
    }

    // An identifier that is active before its document is readable shows as requested, since
    // active promises that its landing answers.
    #[test]
    fn unprojected_status_requested() {
        for (known, shown) in [
            (UnprojectedDocument::Pending, mapping(true)),
            (UnprojectedDocument::Unknown, activated()),
            (
                UnprojectedDocument::Landed(Box::new(record(true))),
                activated(),
            ),
        ] {
            let mut local = status_read(None, activated());
            assert_eq!(local.next(row(None)), Ok(Next::Call(unprojected())));
            assert_eq!(
                local.next(child(Ok::<_, IoError>(known))),
                shown_status(shown)
            );
        }
    }

    // Only a deleted document is gone for good; one still to be projected looks unminted.
    #[test]
    fn unprojected_landing_missing() {
        let pid = activated().pid;
        let landing = |known| {
            let mut resolve = LocalResolveOperation::new(realm(), document(), pid.clone());
            resolve.first().unwrap();
            resolve
                .next(child(Ok::<_, PersistentIdError>(Some(activated()))))
                .unwrap();
            assert_eq!(resolve.next(row(None)), Ok(Next::Call(unprojected())));
            resolve.next(child(Ok::<_, IoError>(known)))
        };
        for known in [UnprojectedDocument::Pending, UnprojectedDocument::Hidden] {
            let missing = PersistentIdResolution::Missing;
            assert_eq!(landing(known), Ok(Next::Done(missing)));
        }
        let gone = PersistentIdResolution::Gone { pid: pid.clone() };
        assert_eq!(landing(UnprojectedDocument::Deleted), Ok(Next::Done(gone)));
        assert_eq!(
            landing(UnprojectedDocument::Unknown),
            Err(MetadataApiError::ServiceUnavailable)
        );
        let readable = RecordReadableOperation::new(realm(), None, record(true));
        assert_eq!(
            landing(UnprojectedDocument::Landed(Box::new(record(true)))),
            Ok(Next::Call(IoCall::child(readable)))
        );
    }

    #[test]
    fn live_visibility_wins() {
        // The registry row's visibility now overrides the frozen one in both directions.
        let mut published = status_read(None, mapping(false));
        let answer = published.next(row(Some(record(true))));
        assert_eq!(answer, shown_status(mapping(false)));
        let mut withdrawn = status_read(None, mapping(true));
        let answer = withdrawn.next(row(Some(record(false))));
        assert_eq!(answer, Err(MetadataApiError::NotFound));
    }

    #[test]
    fn reader_sees_status() {
        let reader = caller(2);
        let mut local = status_read(Some(reader.clone()), mapping(false));
        let asked = local.next(row(Some(record(false))));
        assert_eq!(
            asked,
            asked_check(&reader, &permission_path(), Permission::READ)
        );
        assert_eq!(local.next(allowed()), shown_status(mapping(false)));
    }

    #[test]
    fn admin_sees_status() {
        // Whoever may withdraw the identifier reads its status without READ on the document.
        let admin = caller(3);
        let mut local = status_read(Some(admin.clone()), mapping(false));
        let asked = local.next(row(Some(record(false))));
        assert_eq!(
            asked,
            asked_check(&admin, &permission_path(), Permission::READ)
        );
        let asked = local.next(denied());
        assert_eq!(asked, asked_check(&admin, &admin_path(), Permission::WRITE));
        assert_eq!(local.next(allowed()), shown_status(mapping(false)));
    }

    #[test]
    fn stranger_refused() {
        let stranger = caller(4);
        let mut local = status_read(Some(stranger.clone()), mapping(false));
        let asked = local.next(row(Some(record(false))));
        assert_eq!(
            asked,
            asked_check(&stranger, &permission_path(), Permission::READ)
        );
        let asked = local.next(denied());
        assert_eq!(
            asked,
            asked_check(&stranger, &admin_path(), Permission::WRITE)
        );
        assert_eq!(local.next(denied()), Err(MetadataApiError::Forbidden));
        // A failed check is an outage, never a verdict.
        let mut failed = status_read(Some(stranger), mapping(false));
        let asked = failed.next(row(Some(record(false))));
        assert!(matches!(asked, Ok(Next::Call(IoCall::Child(_)))));
        let broken = child(Err::<(), _>(AuthorizeError::CheckFailed(
            "down".to_string(),
        )));
        assert_eq!(
            failed.next(broken),
            Err(MetadataApiError::ServiceUnavailable)
        );
    }

    #[test]
    fn policy_outage_retryable() {
        // An unreadable policy state is an outage at every PID check, never a refusal that would
        // hide the mapping or deny the change.
        let outage = || {
            let down = PolicyEnforcementError::Unavailable("down".to_string());
            child(Err::<(), _>(AuthorizeError::Policy(down)))
        };
        let unavailable: LocalTurn = Err(MetadataApiError::ServiceUnavailable);
        let stranger = caller(4);
        let mut reader = status_read(Some(stranger.clone()), mapping(false));
        reader.next(row(Some(record(false)))).unwrap();
        assert_eq!(reader.next(outage()), unavailable);
        let mut admin = status_read(Some(stranger.clone()), mapping(false));
        admin.next(row(Some(record(false)))).unwrap();
        let asked = admin.next(denied());
        assert_eq!(
            asked,
            asked_check(&stranger, &admin_path(), Permission::WRITE)
        );
        assert_eq!(admin.next(outage()), unavailable);
        let request = PersistentIdRequest::AddIdentifiers {
            identifiers: Vec::new(),
            occurred_at_ms: 1,
        };
        let mut add = LocalPidOperation::new((realm(), None), document(), request, Some(stranger));
        add.first().unwrap();
        add.next(row(Some(record(false)))).unwrap();
        assert_eq!(add.next(outage()), unavailable);
        let mut serve = transition_read(node(9), mint_request());
        serve.next(row(Some(record(false)))).unwrap();
        let retryable = MetadataTransportMessage::ForwardedWriteUnavailable;
        assert_eq!(serve.next(outage()), Ok(Next::Done(retryable)));
    }

    #[test]
    fn missing_mapping_answers() {
        let request = PersistentIdRequest::Status;
        let mut local = LocalPidOperation::new((realm(), None), document(), request, None);
        local.first().unwrap();
        let missing = child(Ok::<Option<PersistentIdMapping>, PersistentIdError>(None));
        let answer = local.next(missing);
        assert_eq!(answer, Ok(Next::Done(PersistentIdOutcome::Status(None))));
    }

    #[test]
    fn refusals_are_expected() {
        let refusals = [
            MetadataApiError::NotFound,
            MetadataApiError::Forbidden,
            MetadataApiError::Unauthorized,
        ];
        for error in refusals {
            assert!(PidRouteOperation::expected_error(&error), "{error:?}");
        }
        let faults = [
            MetadataApiError::ServiceUnavailable,
            MetadataApiError::Internal("down".to_string()),
        ];
        for error in faults {
            assert!(!PidRouteOperation::expected_error(&error), "{error:?}");
        }
    }

    /// Four servers and the device `node(9)` of the user `caller(2)`.
    fn served_config() -> RealmConfigDocument {
        let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
        config.seed_default_placement();
        for seed in 1..=4 {
            config.ensure_node(node(seed), RealmNodeKind::Server);
        }
        let owner = caller(2).user_id;
        config.ensure_node(node(9), RealmNodeKind::User { owner });
        config
    }

    fn authority() -> NodeId {
        pid_authority_node(&served_config(), realm(), document()).unwrap()
    }

    /// A `request` the device `node(9)` forwards with `token`, past its first call.
    fn forwarded(token: Option<AuthToken>, request: PersistentIdRequest) -> ServePidOperation {
        sent_by(node(9), token, request)
    }

    /// A `request` that `peer` forwards with `token`, past its first call.
    fn sent_by(
        peer: NodeId,
        token: Option<AuthToken>,
        request: PersistentIdRequest,
    ) -> ServePidOperation {
        let config_digest = served_config().digest().unwrap();
        let message = MetadataTransportMessage::ForwardPersistentId {
            auth_token: token,
            config_digest,
            document_id: document(),
            request,
        };
        let mut serve = ServePidOperation::new(peer, (realm(), authority()), message).unwrap();
        let config = IoCall::child(GetConfigOperation::new(realm()));
        assert_eq!(serve.first(), Ok(Next::Call(config)));
        serve
    }

    fn config_answer() -> IoResult {
        child(Ok::<_, GetConfigError>(served_config()))
    }

    fn forwarded_answer(result: Result<PersistentIdOutcome, MetadataReadError>) -> ServeTurn {
        Ok(Next::Done(
            MetadataTransportMessage::ForwardedPersistentId { result },
        ))
    }

    #[test]
    fn tokenless_status_public() {
        // Without a token the authority answers as it would answer an anonymous caller.
        let mut serve = forwarded(None, PersistentIdRequest::Status);
        let request = PersistentIdRequest::Status;
        let local = LocalPidOperation::new((realm(), Some(authority())), document(), request, None);
        assert_eq!(
            serve.next(config_answer()),
            Ok(Next::Call(IoCall::child(local)))
        );
        let hidden = child(Err::<PersistentIdOutcome, _>(MetadataApiError::NotFound));
        let answer = serve.next(hidden);
        assert_eq!(answer, forwarded_answer(Err(MetadataReadError::NotFound)));
    }

    #[test]
    fn device_reads_owner() {
        // A device forwarding its owner's token gets the status read as that owner.
        let owner = caller(2);
        let token = AuthToken::internal(owner.clone());
        let mut serve = forwarded(Some(token.clone()), PersistentIdRequest::Status);
        let resolve = ForwardedCallerOperation::owner_token(node(9), realm(), token);
        assert_eq!(
            serve.next(config_answer()),
            Ok(Next::Call(IoCall::child(resolve)))
        );
        let request = PersistentIdRequest::Status;
        let local = (realm(), Some(authority()));
        let local = LocalPidOperation::new(local, document(), request, Some(owner.clone()));
        let resolved = child(Ok::<_, ForwardAuthError>(owner));
        assert_eq!(serve.next(resolved), Ok(Next::Call(IoCall::child(local))));
        let outcome = PersistentIdOutcome::Status(Some(Box::new(mapping(false))));
        let answer = serve.next(child(Ok::<_, MetadataApiError>(outcome.clone())));
        assert_eq!(answer, forwarded_answer(Ok(outcome)));
    }

    #[test]
    fn refused_device_unauthorized() {
        // The caller check is the peer check that refuses a device of a deactivated owner.
        let token = AuthToken::internal(caller(2));
        let mut resolve = ForwardedCallerOperation::owner_token(node(9), realm(), token.clone());
        let peer_check = WritePeerOperation::new(node(9), token.clone());
        assert_eq!(resolve.first(), Ok(Next::Call(IoCall::child(peer_check))));
        let mut serve = forwarded(Some(token), PersistentIdRequest::Status);
        serve.next(config_answer()).unwrap();
        let refused = child(Err::<AuthContext, _>(ForwardAuthError::Unauthorized));
        let answer = serve.next(refused);
        assert_eq!(
            answer,
            forwarded_answer(Err(MetadataReadError::Unauthorized))
        );
    }

    fn mint_request() -> PersistentIdRequest {
        let minted_by = caller(2).user_id;
        PersistentIdRequest::Mint {
            minted_by,
            minted_at_ms: 5,
        }
    }

    fn fail_request() -> PersistentIdRequest {
        let failure = PersistentIdFailure {
            message: "down".to_string(),
            retryable: true,
            recorded_at_ms: 5,
        };
        PersistentIdRequest::Fail { failure }
    }

    /// A transition `peer` forwards with the internal token of `caller(2)`, past its row read.
    fn transition_read(peer: NodeId, request: PersistentIdRequest) -> ServePidOperation {
        let owner = caller(2);
        let token = AuthToken::internal(owner.clone());
        let mut serve = sent_by(peer, Some(token.clone()), request);
        let resolve = match peer == node(9) {
            true => ForwardedCallerOperation::owner_token(peer, realm(), token),
            false => ForwardedCallerOperation::for_token(peer, realm(), Some(token)),
        };
        assert_eq!(
            serve.next(config_answer()),
            Ok(Next::Call(IoCall::child(resolve)))
        );
        let row_read = IoCall::child(DocumentRecordOperation::new(document()));
        let resolved = child(Ok::<_, ForwardAuthError>(owner));
        assert_eq!(serve.next(resolved), Ok(Next::Call(row_read)));
        serve
    }

    fn denied_write() -> ServeTurn {
        Ok(Next::Done(MetadataTransportMessage::ForwardedWriteDenied {
            error: WriteAuthError::Forbidden,
        }))
    }

    /// The transition run on this node, after every check passed.
    fn applied(request: PersistentIdRequest) -> ServeTurn {
        let local = LocalPidOperation::new((realm(), Some(authority())), document(), request, None);
        Ok(Next::Call(IoCall::child(local)))
    }

    #[test]
    fn device_fail_refused() {
        // A device's internal token is its owner's, and no user records a mint failure.
        let mut serve = transition_read(node(9), fail_request());
        assert_eq!(serve.next(row(Some(record(false)))), denied_write());
    }

    #[test]
    fn device_mint_checked() {
        // A device mints only with its owner's WRITE on the document, else it gets no mapping.
        let owner = caller(2);
        let check = || IoCall::child(write_check(&owner, &permission_path()));
        let mut refused = transition_read(node(9), mint_request());
        let asked = refused.next(row(Some(record(false))));
        assert_eq!(asked, Ok(Next::Call(check())));
        assert_eq!(refused.next(denied()), denied_write());
        let mut served = transition_read(node(9), mint_request());
        let asked = served.next(row(Some(record(false))));
        assert_eq!(asked, Ok(Next::Call(check())));
        assert_eq!(served.next(allowed()), applied(mint_request()));
        let outcome = PersistentIdOutcome::Mapping {
            mapping: Box::new(mapping(false)),
            changed: true,
        };
        let answer = served.next(child(Ok::<_, MetadataApiError>(outcome.clone())));
        assert_eq!(answer, forwarded_answer(Ok(outcome)));
    }

    #[test]
    fn infrastructure_skips_check() {
        // The mint job on an infrastructure node records its mint and failure unchecked.
        for request in [mint_request(), fail_request()] {
            let mut serve = transition_read(node(1), request.clone());
            let answer = serve.next(row(Some(record(false))));
            assert_eq!(answer, applied(request));
        }
    }

    #[test]
    fn device_bearer_bound() {
        // A device forwards a bearer only while its owner is active, and then only the owner's
        // own; an infrastructure node forwards any caller's bearer unchecked as before.
        let bearer = AuthToken::bearer("caller-token").unwrap();
        let status = || IoCall::child(AccountDeactivatedOperation::new(&caller(2).user_id));
        let mut active = forwarded(Some(bearer.clone()), mint_request());
        assert_eq!(active.next(config_answer()), Ok(Next::Call(status())));
        let bound = ForwardedCallerOperation::owner_token(node(9), realm(), bearer.clone());
        let answer = active.next(child(Ok::<_, ArunaBearerError>(false)));
        assert_eq!(answer, Ok(Next::Call(IoCall::child(bound))));
        let status_answer = |request, deactivated: Result<bool, ArunaBearerError>| {
            let mut serve = forwarded(Some(bearer.clone()), request);
            assert_eq!(serve.next(config_answer()), Ok(Next::Call(status())));
            serve.next(child(deactivated))
        };
        let unauthorized = MetadataTransportMessage::ForwardedWriteDenied {
            error: WriteAuthError::Unauthorized,
        };
        let refused = status_answer(mint_request(), Ok(true));
        assert_eq!(refused, Ok(Next::Done(unauthorized)));
        let hidden = status_answer(PersistentIdRequest::Status, Ok(true));
        assert_eq!(
            hidden,
            forwarded_answer(Err(MetadataReadError::Unauthorized))
        );
        // A failed status read is the node's outage, never a refusal.
        let down = Err(ArunaBearerError::RevocationUnavailable);
        let failed = status_answer(mint_request(), down);
        let unavailable = MetadataTransportMessage::ForwardedWriteUnavailable;
        assert_eq!(failed, Ok(Next::Done(unavailable)));
        let mut server = sent_by(node(1), Some(bearer.clone()), mint_request());
        let any = ForwardedCallerOperation::for_token(node(1), realm(), Some(bearer));
        assert_eq!(
            server.next(config_answer()),
            Ok(Next::Call(IoCall::child(any)))
        );
    }

    #[test]
    fn resolve_stays_public() {
        // A landing lookup needs no caller, here or forwarded with a token.
        let pid = MetadataRegistryRecord::graph_iri_for(document());
        let request = PersistentIdRequest::Resolve { pid: pid.clone() };
        let mut local = LocalPidOperation::new((realm(), None), document(), request.clone(), None);
        let resolve = LocalResolveOperation::new(realm(), document(), pid);
        assert_eq!(local.first(), Ok(Next::Call(IoCall::child(resolve))));
        let token = Some(AuthToken::internal(caller(2)));
        let mut serve = forwarded(token, request.clone());
        let local = LocalPidOperation::new((realm(), Some(authority())), document(), request, None);
        assert_eq!(
            serve.next(config_answer()),
            Ok(Next::Call(IoCall::child(local)))
        );
    }
}
