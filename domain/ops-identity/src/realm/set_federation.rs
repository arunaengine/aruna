//! Replaces the realm federation settings and signs the realm descriptor from them.
//! It writes through the shared admin document path, so concurrent changes converge.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::effects::Effect;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::federation::{
    AcceptedRealms, FederationSettings, LoginProvider, PUBLISH_SOON, RealmDescriptor,
    RegistrationMode, Signed,
};
use aruna_core::id_mint::IdMint;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::{CONFIG_DESCRIPTION_PATH, CONFIG_FEDERATION_PATH};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::policy::document::policy_admin_path;
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::Value;
use thiserror::Error;
use url::Url;

use super::COMMIT_ATTEMPTS;
use crate::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation, check_verdict,
};
use crate::auth::checked_write::CheckedWrite;
use crate::realm::mutate_placement::is_management;
use crate::realm::write_stage::{WriteStage, WriteStep};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;

use std::sync::Arc;
#[derive(Debug, Clone, PartialEq)]
pub struct SetFederationConfig {
    pub actor: Actor,
    /// The caller's own token context, so a path-restricted credential stays
    /// restricted; it is never derived from `actor`. `None` when the node itself acts.
    pub auth_context: Option<AuthContext>,
    /// Signs the descriptor; only a management node passes the node check.
    pub node_capabilities: NodeCapabilities,
    pub name: String,
    /// `None` keeps the stored description, or the realm description at first setup.
    /// A given description also replaces the realm description.
    pub description: Option<String>,
    /// `None` keeps the stored contact, `Some(None)` clears it.
    pub contact: Option<Option<String>>,
    /// Ids of configured OIDC providers to show in the descriptor; `None` keeps the stored ones
    /// that the realm still has.
    pub login_providers: Option<Vec<String>>,
    pub api_url: Url,
    pub portal_url: Url,
    pub registry_url: Option<Url>,
    pub registration: RegistrationMode,
    pub accepted_realms: AcceptedRealms,
    /// Digest of the settings the caller read; `None` requires that none are stored.
    pub expected: Option<String>,
    /// Unix seconds; the descriptor's `issued_at` never goes below the stored one.
    pub now: u64,
}

#[derive(Debug, Error, PartialEq)]
pub enum SetFederationError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error("caller may not write the realm configuration")]
    Unauthorized,
    #[error("this node is not a realm management node")]
    NotManagementNode,
    #[error("invalid federation settings: {reason}")]
    InvalidSettings { reason: String },
    #[error("the federation settings changed since they were read")]
    SettingsChanged,
    #[error("operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for SetFederationError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "SetFederation".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// Checks the caller's config permission, then writes the change in a write transaction that
/// reruns after a lost conflict, since a background config write can win its commit.
#[derive(Debug, PartialEq)]
pub struct SetFederationOperation {
    config: Arc<SetFederationConfig>,
    authorized: bool,
}

impl Operation for SetFederationOperation {
    type Output = RealmConfigDocument;
    type Error = SetFederationError;

    /// The node itself acts without a caller context, so only a caller's change is checked.
    fn first(&mut self) -> Result<Next<Self::Output>, SetFederationError> {
        let Some(check) = self.check() else {
            self.authorized = true;
            return Ok(Next::Call(self.change()));
        };
        if check.auth_context.realm_id != self.config.actor.realm_id {
            return Err(SetFederationError::Unauthorized);
        }
        let check = CheckPermissionsOperation::new(check);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetFederationError> {
        if self.authorized {
            return result
                .child::<Option<RealmConfigDocument>, SetFederationError>()??
                .map(Next::Done)
                .ok_or(SetFederationError::Unauthorized);
        }
        let verdict = result.child::<bool, AuthorizationError>()?;
        if !check_verdict(verdict, "Realm federation")? {
            return Err(SetFederationError::Unauthorized);
        }
        self.authorized = true;
        Ok(Next::Call(self.change()))
    }
}

impl SetFederationOperation {
    pub fn new(config: SetFederationConfig) -> Self {
        Self {
            config: Arc::new(config),
            authorized: false,
        }
    }

    fn check(&self) -> Option<CheckPermissionsConfig> {
        Some(CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone()?,
            path: policy_admin_path(self.config.actor.realm_id),
            required_permission: Permission::WRITE,
        })
    }

    fn change(&self) -> IoCall {
        let config = Arc::clone(&self.config);
        let seed = self.config.actor.user_id.to_bytes();
        let check = self.check();
        let build =
            move || CheckedWrite::new(check.clone(), FederationWrite::new(Arc::clone(&config)));
        IoCall::retry_with(build, &seed)
    }
}

/// Reads the realm config and its admin state, then stores the change and its queued admin
/// events in one write transaction.
#[derive(Debug, PartialEq)]
struct FederationWrite {
    config: Arc<SetFederationConfig>,
    write: WriteStage,
    document: Option<RealmConfigDocument>,
}

impl Operation for FederationWrite {
    type Output = RealmConfigDocument;
    type Error = SetFederationError;

    fn seed(&mut self, entropy: u128) {
        self.write.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.write.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        COMMIT_ATTEMPTS as u32 - 1
    }

    fn first(&mut self) -> Result<Next<Self::Output>, SetFederationError> {
        let reads = crate::realm::document_reads(self.document_ref(), &self.admin_target());
        Ok(Next::Call(reads))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetFederationError> {
        match self.write.step(result)? {
            WriteStep::Read([document, reducer]) => self.emit_document_write(document, reducer),
            WriteStep::Call(call) => Ok(Next::Call(call)),
            WriteStep::Done => self.finish(),
        }
    }
}

impl FederationWrite {
    fn new(config: Arc<SetFederationConfig>) -> Self {
        Self {
            config,
            write: WriteStage::default(),
            document: None,
        }
    }

    fn document_ref(&self) -> DocumentTarget {
        DocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn admin_target(&self) -> AdminDocumentTarget {
        AdminDocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn emit_document_write(
        &mut self,
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    ) -> Result<Next<RealmConfigDocument>, SetFederationError> {
        let Some(document_value) = document_value else {
            return Err(SetFederationError::ConfigMissing);
        };
        let mut document = RealmConfigDocument::from_bytes(&document_value)?;
        if !is_management(&document, self.config.actor.node_id) {
            return Err(SetFederationError::NotManagementNode);
        }
        let current = document
            .federation
            .as_ref()
            .map(FederationSettings::digest)
            .transpose()
            .map_err(|error| SetFederationError::InvalidSettings {
                reason: error.to_string(),
            })?;
        if current != self.config.expected {
            return Err(SetFederationError::SettingsChanged);
        }

        let target = self.admin_target();
        let previous_reducer_state = reducer_state_value
            .as_ref()
            .map(|value| {
                aruna_core::reducer::decode_reducer_state(value.as_ref())
                    .map_err(ConversionError::from)
            })
            .transpose()?;
        if previous_reducer_state
            .as_ref()
            .is_some_and(|state| state.target != target)
        {
            return Err(AdminDocumentError::TargetMismatch.into());
        }

        let mut reducer_state = previous_reducer_state
            .clone()
            .unwrap_or_else(|| AdminDocumentState::new(target));
        let settings = self.signed_settings(&document, &reducer_state)?;
        let admin_event = reducer_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigFederationSet {
                settings: Box::new(settings),
            },
            self.write.ids.mint_event(self.write.now_ms),
        )?;
        // Materialized reducer state keeps local and replicated conflict outcomes equal.
        apply_reducer_federation(&mut document, &reducer_state);
        let mut admin_events = vec![admin_event];
        if let Some(description) = self.config.description.clone()
            && description != document.description
        {
            admin_events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::ConfigDescriptionSet { description },
                self.write.ids.mint_event(self.write.now_ms),
            )?);
            if !reducer_state
                .conflicts
                .contains_key(CONFIG_DESCRIPTION_PATH)
                && let Some(description) = reducer_state.materialized_realm_description()
            {
                document.description = description;
            }
        }

        let stale_conflict_deletes =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let document_target = self.document_ref();
        let placement = target_placement_ref(&document, &document_target, Default::default());
        let mut writes = vec![
            (
                document_target.storage_keyspace(),
                document_target.storage_key(),
                document.to_bytes(&self.config.actor)?.into(),
            ),
            reducer_state_entry(&reducer_state)?,
        ];
        for admin_event in admin_events {
            let record = new_identified_record(
                admin_event.event_id,
                self.config.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::admin(admin_event),
                placement,
                false,
            );
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        self.document = Some(document.clone());
        self.write.written(stale_conflict_deletes, false);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn signed_settings(
        &self,
        document: &RealmConfigDocument,
        reducer_state: &AdminDocumentState,
    ) -> Result<FederationSettings, SetFederationError> {
        let config = &self.config;
        let stored = document.federation.as_ref();
        let description = config.description.clone().unwrap_or_else(|| {
            stored.map_or_else(|| document.description.clone(), |s| s.description.clone())
        });
        let contact = config.contact.clone();
        let contact = contact.unwrap_or_else(|| stored.and_then(|s| s.contact.clone()));
        let login_providers = config.login_providers.clone();
        let login_providers =
            login_providers.unwrap_or_else(|| stored.map_or_else(Vec::new, |s| kept(s, document)));
        let draft = FederationDraft {
            realm_id: config.actor.realm_id,
            name: config.name.clone(),
            description,
            contact,
            login_providers,
            api_url: config.api_url.clone(),
            portal_url: config.portal_url.clone(),
            registry_url: config.registry_url.clone(),
            registration: config.registration,
            accepted_realms: config.accepted_realms.clone(),
        };
        sign_settings(
            draft,
            document,
            reducer_state,
            &config.node_capabilities,
            config.now,
        )
        .map_err(|reason| SetFederationError::InvalidSettings { reason })
    }

    /// A failed drain or publication timer leaves the outbox and the renewal retryable.
    fn finish(&mut self) -> Result<Next<RealmConfigDocument>, SetFederationError> {
        let output = self
            .document
            .take()
            .ok_or(SetFederationError::NotFinished)?;
        let mut calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        calls.extend(publication(&output));
        Ok(Next::Then { output, calls })
    }
}

/// Unsigned federation settings to resolve against the realm's providers and sign.
pub(super) struct FederationDraft {
    pub(super) realm_id: RealmId,
    pub(super) name: String,
    pub(super) description: String,
    pub(super) contact: Option<String>,
    pub(super) login_providers: Vec<String>,
    pub(super) api_url: Url,
    pub(super) portal_url: Url,
    pub(super) registry_url: Option<Url>,
    pub(super) registration: RegistrationMode,
    pub(super) accepted_realms: AcceptedRealms,
}

impl FederationDraft {
    pub(super) fn from_settings(
        realm_id: RealmId,
        settings: &FederationSettings,
        login_providers: Vec<String>,
    ) -> Self {
        Self {
            realm_id,
            name: settings.name.clone(),
            description: settings.description.clone(),
            contact: settings.contact.clone(),
            login_providers,
            api_url: settings.api_url.clone(),
            portal_url: settings.portal_url.clone(),
            registry_url: settings.registry_url.clone(),
            registration: settings.registration,
            accepted_realms: settings.accepted_realms.clone(),
        }
    }
}

/// Resolves `draft.login_providers`, raises `issued_at` above stored and conflicting descriptors,
/// then signs and validates the settings.
pub(super) fn sign_settings(
    draft: FederationDraft,
    document: &RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    capabilities: &NodeCapabilities,
    now: u64,
) -> Result<FederationSettings, String> {
    let previous = latest_issued(document, reducer_state);
    let login_providers = draft
        .login_providers
        .iter()
        .map(|id| {
            let provider = document.oidc_providers.iter().find(|p| p.id == *id);
            provider
                .map(|provider| LoginProvider {
                    id: provider.id.clone(),
                    issuer: provider.issuer.clone(),
                })
                .ok_or_else(|| format!("{id}: no such login provider"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let descriptor = RealmDescriptor {
        realm_id: draft.realm_id,
        name: draft.name.clone(),
        description: draft.description.clone(),
        api_url: draft.api_url.clone(),
        portal_url: draft.portal_url.clone(),
        contact: draft.contact.clone(),
        login_providers,
        issued_at: now.max(previous.saturating_add(1)),
    };
    let signed = Signed::sign(descriptor, capabilities).map_err(|error| error.to_string())?;
    let settings = FederationSettings {
        name: draft.name,
        description: draft.description,
        contact: draft.contact,
        login_providers: draft.login_providers,
        api_url: draft.api_url,
        portal_url: draft.portal_url,
        registry_url: draft.registry_url,
        registration: draft.registration,
        accepted_realms: draft.accepted_realms,
        descriptor: signed,
    };
    settings
        .validate(&draft.realm_id)
        .map_err(|error| error.to_string())?;
    Ok(settings)
}

/// The stored login providers that the realm still has.
pub(super) fn kept(settings: &FederationSettings, document: &RealmConfigDocument) -> Vec<String> {
    let exists = |id: &&String| document.oidc_providers.iter().any(|p| p.id == **id);
    settings
        .login_providers
        .iter()
        .filter(exists)
        .cloned()
        .collect()
}

/// With a registry URL, publishes soon instead of at the next 6 hour renewal.
pub(super) fn publication(document: &RealmConfigDocument) -> Option<IoCall> {
    let has_registry = document
        .federation
        .as_ref()
        .is_some_and(|settings| settings.registry_url.is_some());
    let shorten = Effect::Task(TaskEffect::ShortenTimer {
        key: TaskKey::PublishRegistration,
        after: PUBLISH_SOON,
    });
    has_registry.then(|| IoCall::Effect(Box::new(shorten)))
}

/// The highest descriptor issue time among the stored settings and every reducer candidate,
/// so a newly signed descriptor supersedes all sides of a conflict.
fn latest_issued(document: &RealmConfigDocument, reducer_state: &AdminDocumentState) -> u64 {
    let materialized = reducer_state
        .user_subject_ids
        .get(CONFIG_FEDERATION_PATH)
        .and_then(|version| version.value.as_deref());
    let conflicting = reducer_state
        .conflicts
        .get(CONFIG_FEDERATION_PATH)
        .into_iter()
        .flat_map(|conflict| &conflict.values)
        .filter_map(|candidate| candidate.value.as_deref());
    materialized
        .into_iter()
        .chain(conflicting)
        .filter_map(|value| serde_json::from_str::<FederationSettings>(value).ok())
        .chain(document.federation.clone())
        .map(|settings| settings.descriptor.payload.issued_at)
        .max()
        .unwrap_or(0)
}

/// Overlays the reducer's materialized federation settings onto the document,
/// mirroring the replicated materialization in `net::irokle`.
pub(super) fn apply_reducer_federation(
    document: &mut RealmConfigDocument,
    reducer_state: &AdminDocumentState,
) {
    if !reducer_state.conflicts.contains_key(CONFIG_FEDERATION_PATH)
        && let Some(settings) = reducer_state.materialized_realm_federation()
    {
        document.federation = Some(settings);
    }
}

#[cfg(test)]
#[path = "set_federation_tests.rs"]
pub(super) mod tests;
