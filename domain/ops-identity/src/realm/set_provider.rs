//! Adds, replaces or removes one realm OIDC provider entry and keeps the list order.
//! It writes through the shared admin document path, so the change reaches every node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::federation::{FederationSettings, valid_federation_url};
use aruna_core::id_mint::IdMint;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::{CONFIG_FEDERATION_PATH, config_oidc_path};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities, Permission};
use aruna_core::structs::identity::realm::{OidcProviderConfig, RealmConfigDocument};
use aruna_core::structs::placement::policy::document::policy_admin_path;
use aruna_core::types::Value;
use thiserror::Error;
use url::Url;

use super::COMMIT_ATTEMPTS;
use super::set_federation::{
    FederationDraft, apply_reducer_federation, kept, publication, sign_settings,
};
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

const MAX_ID_LEN: usize = 64;

#[derive(Debug, Clone, PartialEq)]
pub enum ProviderChange {
    /// Replaces the entry with this id in place, or appends a new one.
    Upsert(OidcProviderConfig),
    Remove(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SetProviderConfig {
    pub actor: Actor,
    /// The caller's own token context, so a path-restricted credential stays
    /// restricted; it is never derived from `actor`.
    pub auth_context: AuthContext,
    /// Signs the descriptor when federation settings list the changed provider.
    pub node_capabilities: NodeCapabilities,
    pub change: ProviderChange,
    /// Unix seconds; a re-signed descriptor's `issued_at` never goes below the stored one.
    pub now: u64,
}

/// Checks the caller's config permission, then writes the change in a write transaction that
/// reruns after a lost conflict, since a background config write can win its commit.
#[derive(Debug, PartialEq)]
pub struct SetProviderOperation {
    config: Arc<SetProviderConfig>,
    authorized: bool,
}

#[derive(Debug, Error, PartialEq)]
pub enum SetProviderError {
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
    #[error("invalid OIDC provider: {reason}")]
    InvalidProvider { reason: String },
    #[error("no OIDC provider with this id")]
    UnknownProvider,
    #[error("the last OIDC provider cannot be removed")]
    LastProvider,
    #[error("failed to update federation settings: {reason}")]
    FederationFailed { reason: String },
    #[error("operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

/// Checks the id and fields; URLs must be HTTPS, or HTTP to a loopback host for development.
pub fn validate_provider(provider: &OidcProviderConfig) -> Result<(), String> {
    validate_id(&provider.id)?;
    if provider.audience.trim().is_empty() {
        return Err("audience must not be empty".to_string());
    }
    for (field, value) in [
        ("issuer", &provider.issuer),
        ("discovery_url", &provider.discovery_url),
    ] {
        if !Url::parse(value).is_ok_and(|url| valid_federation_url(&url)) {
            return Err(format!("{field} must be an HTTPS URL"));
        }
    }
    Ok(())
}

fn validate_id(id: &str) -> Result<(), String> {
    let allowed = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    if id.is_empty() || id.len() > MAX_ID_LEN || !id.chars().all(allowed) {
        return Err(format!(
            "id must hold 1 to {MAX_ID_LEN} characters of a-z, A-Z, 0-9, - and _"
        ));
    }
    Ok(())
}

impl From<IoError> for SetProviderError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "SetProvider".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

impl SetProviderOperation {
    pub fn new(config: SetProviderConfig) -> Self {
        Self {
            config: Arc::new(config),
            authorized: false,
        }
    }

    fn check(&self) -> CheckPermissionsConfig {
        CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path: policy_admin_path(self.config.actor.realm_id),
            required_permission: Permission::WRITE,
        }
    }

    fn change(&self) -> IoCall {
        let config = Arc::clone(&self.config);
        let seed = self.config.actor.user_id.to_bytes();
        let check = Some(self.check());
        let build =
            move || CheckedWrite::new(check.clone(), ProviderWrite::new(Arc::clone(&config)));
        IoCall::retry_with(build, &seed)
    }
}

impl Operation for SetProviderOperation {
    type Output = RealmConfigDocument;
    type Error = SetProviderError;

    fn first(&mut self) -> Result<Next<Self::Output>, SetProviderError> {
        if self.config.auth_context.realm_id != self.config.actor.realm_id {
            return Err(SetProviderError::Unauthorized);
        }
        let valid = match &self.config.change {
            ProviderChange::Upsert(provider) => validate_provider(provider),
            ProviderChange::Remove(id) => validate_id(id),
        };
        if let Err(reason) = valid {
            return Err(SetProviderError::InvalidProvider { reason });
        }
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            self.check(),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetProviderError> {
        if self.authorized {
            return result
                .child::<Option<RealmConfigDocument>, SetProviderError>()??
                .map(Next::Done)
                .ok_or(SetProviderError::Unauthorized);
        }
        let verdict = result.child::<bool, AuthorizationError>()?;
        if !check_verdict(verdict, "Realm OIDC provider")? {
            return Err(SetProviderError::Unauthorized);
        }
        self.authorized = true;
        Ok(Next::Call(self.change()))
    }
}

/// Reads the realm config and its admin state, then stores the change and its queued admin
/// events in one write transaction.
#[derive(Debug, PartialEq)]
struct ProviderWrite {
    config: Arc<SetProviderConfig>,
    write: WriteStage,
    document: Option<RealmConfigDocument>,
    federation_changed: bool,
}

impl Operation for ProviderWrite {
    type Output = RealmConfigDocument;
    type Error = SetProviderError;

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

    fn first(&mut self) -> Result<Next<Self::Output>, SetProviderError> {
        let reads = crate::realm::document_reads(self.document_ref(), &self.admin_target());
        Ok(Next::Call(reads))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetProviderError> {
        match self.write.step(result)? {
            WriteStep::Read([document, reducer]) => self.emit_document_write(document, reducer),
            WriteStep::Call(call) => Ok(Next::Call(call)),
            WriteStep::Done => self.finish(),
        }
    }
}

impl ProviderWrite {
    fn new(config: Arc<SetProviderConfig>) -> Self {
        Self {
            config,
            write: WriteStage::default(),
            document: None,
            federation_changed: false,
        }
    }

    fn provider_id(&self) -> &str {
        match &self.config.change {
            ProviderChange::Upsert(provider) => &provider.id,
            ProviderChange::Remove(id) => id,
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
    ) -> Result<Next<RealmConfigDocument>, SetProviderError> {
        let Some(document_value) = document_value else {
            return Err(SetProviderError::ConfigMissing);
        };
        let mut document = RealmConfigDocument::from_bytes(&document_value)?;
        if !is_management(&document, self.config.actor.node_id) {
            return Err(SetProviderError::NotManagementNode);
        }
        let operation = match &self.config.change {
            ProviderChange::Upsert(provider) => AdminDocumentOperation::OidcProviderUpserted {
                provider: provider.clone(),
            },
            ProviderChange::Remove(id) => {
                if !document.oidc_providers.iter().any(|p| p.id == *id) {
                    return Err(SetProviderError::UnknownProvider);
                }
                if document.oidc_providers.len() == 1 {
                    return Err(SetProviderError::LastProvider);
                }
                AdminDocumentOperation::OidcProviderRemoved {
                    provider_id: id.clone(),
                }
            }
        };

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
        let admin_event = reducer_state.apply_operation(
            &self.config.actor,
            operation,
            self.write.ids.mint(self.write.now_ms),
        )?;
        // Materialized reducer state keeps local and replicated conflict outcomes equal.
        apply_reducer_provider(&mut document, &reducer_state, self.provider_id());
        let mut admin_events = vec![admin_event];
        if let Some(settings) = self.updated_federation(&document, &reducer_state)? {
            admin_events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::ConfigFederationSet {
                    settings: Box::new(settings),
                },
                self.write.ids.mint(self.write.now_ms),
            )?);
            apply_reducer_federation(&mut document, &reducer_state);
            self.federation_changed = true;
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

        self.document = Some(document);
        self.write.written(stale_conflict_deletes, false);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Re-signed federation settings when this change drops or alters a listed login provider.
    fn updated_federation(
        &self,
        document: &RealmConfigDocument,
        reducer_state: &AdminDocumentState,
    ) -> Result<Option<FederationSettings>, SetProviderError> {
        // Two saved settings that conflict wait for a person: a write here would drop one of them.
        if (reducer_state.conflicts).contains_key(CONFIG_FEDERATION_PATH) {
            return Ok(None);
        }
        let Some(current) = document.federation.as_ref() else {
            return Ok(None);
        };
        if !current
            .login_providers
            .iter()
            .any(|id| id == self.provider_id())
        {
            return Ok(None);
        }
        let signed = &current.descriptor.payload.login_providers;
        if let ProviderChange::Upsert(provider) = &self.config.change
            && (signed.iter()).any(|item| item.id == provider.id && item.issuer == provider.issuer)
        {
            return Ok(None);
        }
        // A provider that an earlier version removed leaves the list too.
        let login_providers = kept(current, document);
        let draft =
            FederationDraft::from_settings(self.config.actor.realm_id, current, login_providers);
        let settings = sign_settings(
            draft,
            document,
            reducer_state,
            &self.config.node_capabilities,
            self.config.now,
        )
        .map_err(|reason| SetProviderError::FederationFailed { reason })?;
        Ok(Some(settings))
    }

    /// A failed drain or publication timer leaves the outbox and the renewal retryable.
    fn finish(&mut self) -> Result<Next<RealmConfigDocument>, SetProviderError> {
        let output = self.document.take().ok_or(SetProviderError::NotFinished)?;
        let mut calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        if self.federation_changed {
            calls.extend(publication(&output));
        }
        Ok(Next::Then { output, calls })
    }
}

/// Overlays the reducer's outcome for this provider onto the document, mirroring the
/// replicated materialization in `net::document_sync`; a conflict withholds the entry.
fn apply_reducer_provider(
    document: &mut RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    provider_id: &str,
) {
    let conflicted = reducer_state
        .conflicts
        .contains_key(&config_oidc_path(provider_id));
    match reducer_state
        .materialized_oidc_providers()
        .remove(provider_id)
    {
        Some(provider) if !conflicted => document.upsert_provider(provider),
        _ => document.oidc_providers.retain(|p| p.id != provider_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    fn realm_key() -> ed25519_dalek::SigningKey {
        ed25519_dalek::SigningKey::from_bytes(&[9u8; 32])
    }

    fn actor() -> Actor {
        let realm_id = RealmId::from_bytes(realm_key().verifying_key().to_bytes());
        Actor {
            node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
            user_id: UserId::local(Ulid::from_bytes([1u8; 16]), realm_id),
            realm_id,
        }
    }

    fn provider(id: &str, issuer: &str) -> OidcProviderConfig {
        OidcProviderConfig {
            id: id.to_string(),
            issuer: issuer.to_string(),
            audience: "client".to_string(),
            discovery_url: format!("{issuer}/.well-known/openid-configuration"),
        }
    }

    fn operation(change: ProviderChange) -> SetProviderOperation {
        SetProviderOperation::new(config_for(change))
    }

    fn config_for(change: ProviderChange) -> SetProviderConfig {
        let actor = actor();
        SetProviderConfig {
            auth_context: AuthContext {
                user_id: actor.user_id,
                realm_id: actor.realm_id,
                path_restrictions: None,
                session: None,
            },
            actor,
            node_capabilities: NodeCapabilities::management_node(realm_key()).unwrap(),
            change,
            now: 100,
        }
    }

    /// Runs the write transaction of `change` against a management node config to its
    /// document write; the error when it fails there instead.
    fn written(
        change: ProviderChange,
        providers: Vec<OidcProviderConfig>,
    ) -> Result<RealmConfigDocument, SetProviderError> {
        let actor = actor();
        let mut config = RealmConfigDocument::new(actor.realm_id, providers, 3);
        config.ensure_node(actor.node_id, RealmNodeKind::Management);
        let mut write = ProviderWrite::new(Arc::new(config_for(change)));
        write.first().unwrap();
        let read = IoResult::Values(vec![Some(config.to_bytes(&actor).unwrap().into()), None]);
        match write.next(read)? {
            Next::Call(IoCall::Write(writes)) => {
                Ok(RealmConfigDocument::from_bytes(&writes[0].2).unwrap())
            }
            _ => panic!("expected the config write"),
        }
    }

    fn ids(document: &RealmConfigDocument) -> Vec<&str> {
        document
            .oidc_providers
            .iter()
            .map(|p| p.id.as_str())
            .collect()
    }

    #[test]
    fn allowed_runs_write() {
        // The change runs as a write child only after the permission check allowed it.
        for (allowed, runs) in [(true, true), (false, false)] {
            let mut operation =
                operation(ProviderChange::Upsert(provider("ls", "https://ls.example")));
            assert!(matches!(
                operation.first(),
                Ok(Next::Call(IoCall::Child(_)))
            ));
            let checked = IoResult::Child(ChildOutcome::new(Ok::<_, AuthorizationError>(allowed)));
            let turn = operation.next(checked);
            match runs {
                true => assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_))))),
                false => assert_eq!(turn, Err(SetProviderError::Unauthorized)),
            }
        }
        crate::realm::commit_retry::retries_conflicts::<ProviderWrite>();
    }

    #[test]
    fn rejects_invalid_fields() {
        // Validation runs before any effect, so a bad entry never reaches storage.
        let mut plain_http = provider("ls", "http://ls.example");
        let mut blank_audience = provider("ls", "https://ls.example");
        blank_audience.audience = " ".to_string();
        let bad_id = provider("l s", "https://ls.example");
        plain_http.discovery_url = "https://ls.example/discovery".to_string();
        for invalid in [plain_http, blank_audience, bad_id] {
            let mut operation = operation(ProviderChange::Upsert(invalid));
            assert!(matches!(
                operation.first(),
                Err(SetProviderError::InvalidProvider { .. })
            ));
        }
        assert!(validate_provider(&provider("dev", "http://127.0.0.1:8080")).is_ok());
    }

    #[test]
    fn upsert_keeps_order() {
        let main = provider("main", "https://keycloak.example");
        let ls = provider("ls", "https://ls.example");
        let document = written(ProviderChange::Upsert(ls.clone()), vec![main.clone()]).unwrap();
        assert_eq!(ids(&document), ["main", "ls"]);

        let replaced = provider("main", "https://replaced.example");
        let change = ProviderChange::Upsert(replaced.clone());
        let document = written(change, vec![main, ls.clone()]).unwrap();
        assert_eq!(document.oidc_providers, vec![replaced, ls]);
    }

    #[test]
    fn upsert_completes() {
        // The written config is the output, and it comes only with the drain wake after the commit.
        let actor = actor();
        let main = provider("main", "https://keycloak.example");
        let mut config = RealmConfigDocument::new(actor.realm_id, vec![main], 3);
        config.ensure_node(actor.node_id, RealmNodeKind::Management);
        let change = ProviderChange::Upsert(provider("ls", "https://ls.example"));
        let mut write = ProviderWrite::new(Arc::new(config_for(change)));
        let (written, output) = crate::realm::commit_retry::write_once(&mut write, &actor, &config);
        assert_eq!(ids(&output), ["main", "ls"]);
        assert_eq!(output, written);
    }

    #[test]
    fn remove_guards_last() {
        let main = provider("main", "https://keycloak.example");
        let ls = provider("ls", "https://ls.example");
        let remove = ProviderChange::Remove("ls".to_string());
        let document = written(remove, vec![main.clone(), ls]).unwrap();
        assert_eq!(ids(&document), ["main"]);

        let last = ProviderChange::Remove("main".to_string());
        assert_eq!(
            written(last, vec![main.clone()]),
            Err(SetProviderError::LastProvider)
        );
        let unknown = ProviderChange::Remove("ls".to_string());
        assert_eq!(
            written(unknown, vec![main]),
            Err(SetProviderError::UnknownProvider)
        );
    }

    fn seeded_config(
        actor: &Actor,
        registry: Option<&str>,
    ) -> (RealmConfigDocument, AdminDocumentState) {
        use aruna_core::federation::{AcceptedRealms, RegistrationMode};

        let providers = vec![
            provider("main", "https://main.example"),
            provider("extra", "https://extra.example"),
            provider("other", "https://other.example"),
        ];
        let mut config = RealmConfigDocument::new(actor.realm_id, providers.clone(), 3);
        config.ensure_node(actor.node_id, RealmNodeKind::Management);
        let target = AdminDocumentTarget::RealmConfig {
            realm_id: actor.realm_id,
        };
        let mut state = AdminDocumentState::new(target);
        for (index, item) in providers.into_iter().enumerate() {
            let op = AdminDocumentOperation::OidcProviderUpserted { provider: item };
            let id = Ulid::from_parts(10_000, (index + 1) as u128);
            state.apply_operation(actor, op, id).unwrap();
        }
        let draft = FederationDraft {
            realm_id: actor.realm_id,
            name: "Realm".to_string(),
            description: String::new(),
            contact: None,
            login_providers: vec!["main".to_string(), "extra".to_string()],
            api_url: Url::parse("https://api.example").unwrap(),
            portal_url: Url::parse("https://portal.example").unwrap(),
            registry_url: registry.map(|value| Url::parse(value).unwrap()),
            registration: RegistrationMode::Enabled,
            accepted_realms: AcceptedRealms::None,
        };
        let caps = NodeCapabilities::management_node(realm_key()).unwrap();
        let settings = sign_settings(draft, &config, &state, &caps, 100).unwrap();
        let op = AdminDocumentOperation::ConfigFederationSet {
            settings: Box::new(settings.clone()),
        };
        state
            .apply_operation(actor, op, Ulid::from_parts(10_000, 4))
            .unwrap();
        config.federation = Some(settings);
        (config, state)
    }

    fn run_write(
        change: ProviderChange,
        config: &RealmConfigDocument,
        state: &AdminDocumentState,
    ) -> (
        RealmConfigDocument,
        Vec<aruna_core::admin_documents::AdminDocumentEvent>,
        Vec<IoCall>,
    ) {
        use aruna_core::document::DocumentOutboxRecord;
        use aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE;

        let actor = actor();
        let mut write = ProviderWrite::new(Arc::new(config_for(change)));
        write.seed(1);
        write.stamp(100_000);
        write.first().unwrap();
        let config_bytes = config.to_bytes(&actor).unwrap().into();
        let state_bytes = postcard::to_allocvec(state).unwrap().into();
        let read = IoResult::Values(vec![Some(config_bytes), Some(state_bytes)]);
        let Ok(Next::Call(IoCall::Write(writes))) = write.next(read) else {
            panic!("expected one batch write");
        };
        let events = writes
            .iter()
            .filter(|(space, _, _)| *space == SYNC_OUTBOX_KEYSPACE)
            .map(|(_, _, value)| {
                let record: DocumentOutboxRecord = postcard::from_bytes(value).unwrap();
                match record.event {
                    DocumentOutboxEvent::AdminOperation { event, .. } => *event,
                    other => panic!("expected an admin operation, got {other:?}"),
                }
            })
            .collect();
        let Ok(Next::Then { output, calls }) = write.next(IoResult::Done) else {
            panic!("expected completion with follow-up calls");
        };
        (output, events, calls)
    }

    #[test]
    fn federation_write_events() {
        // Listed changes shorten publication; unlisted or same-issuer writes emit one op.
        use aruna_core::effects::Effect;
        use aruna_core::federation::PUBLISH_SOON;
        use aruna_core::task::{TaskEffect, TaskKey};

        let actor = actor();
        let (with_reg, state) = seeded_config(&actor, Some("https://registry.example"));
        let shorten = IoCall::Effect(Box::new(Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::PublishRegistration,
            after: PUBLISH_SOON,
        })));

        let remove = ProviderChange::Remove("extra".to_string());
        let (_, events, calls) = run_write(remove, &with_reg, &state);
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].op,
            AdminDocumentOperation::OidcProviderRemoved { .. }
        ));
        assert!(matches!(
            events[1].op,
            AdminDocumentOperation::ConfigFederationSet { .. }
        ));
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1], shorten);

        let mut same = provider("extra", "https://extra.example");
        same.audience = "other-client".to_string();
        let (_, events, calls) = run_write(ProviderChange::Upsert(same), &with_reg, &state);
        assert_eq!(events.len(), 1);
        assert_eq!(calls.len(), 1);

        let unlisted = ProviderChange::Remove("other".to_string());
        let (_, events, calls) = run_write(unlisted, &with_reg, &state);
        assert_eq!(events.len(), 1);
        assert_eq!(calls.len(), 1);

        let (no_reg, no_state) = seeded_config(&actor, None);
        let remove = ProviderChange::Remove("extra".to_string());
        let (_, events, calls) = run_write(remove, &no_reg, &no_state);
        assert_eq!(events.len(), 2);
        assert_eq!(calls.len(), 1);
    }

    #[test]
    fn replicated_order_converges() {
        // Applying the provider and federation events in either order reaches the same state.
        use aruna_core::reducer::AdminApplyStatus;
        use aruna_core::reducer::overlay::overlay_realm_config;

        let actor = actor();
        let (config, state) = seeded_config(&actor, None);
        let remove = ProviderChange::Remove("extra".to_string());
        let (expected, events, _) = run_write(remove, &config, &state);
        assert_eq!(events.len(), 2);

        let apply_order = |ordered: [&aruna_core::admin_documents::AdminDocumentEvent; 2]| {
            let mut doc = config.clone();
            let mut reduced = state.clone();
            for event in ordered {
                assert_eq!(reduced.apply(event), Ok(AdminApplyStatus::Applied));
                overlay_realm_config(&mut doc, &reduced, 100, 100_000, None);
            }
            (doc, reduced)
        };
        let (first_doc, first_state) = apply_order([&events[0], &events[1]]);
        let (second_doc, second_state) = apply_order([&events[1], &events[0]]);
        assert_eq!(first_state, second_state);
        assert_eq!(first_doc, second_doc);
        assert_eq!(first_doc, expected);
    }
}
