//! Creates a realm: its config, its authorization document and the founding node entry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
    KnownClocks,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{
    METADATA_REPLICATION_FACTOR, OidcProviderConfig, RealmAuthorizationDocument,
    RealmConfigDocument, RealmNodeKind,
};
use aruna_core::structs::placement::record::{
    BandPool, DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_BANDS, HANDLE_RANGE_SIZE, HandleRange,
    NodePlacementEntry, PlacementBinding, PlacementScope, band_start, normalize_placement_input,
};
use aruna_core::structured_id::{FieldError, PlacementHandle};
use aruna_core::types::{Key, Value};
use thiserror::Error;

use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;

/// The created realm config and authorization document.
pub type CreatedRealm = (RealmConfigDocument, RealmAuthorizationDocument);

#[derive(Clone, Debug, PartialEq)]
pub struct CreateRealmConfig {
    pub actor: Actor,
    pub realm_description: String,
    pub oidc_providers: Vec<OidcProviderConfig>,
    /// Creating node's placement location (`None` ⇒ realm default).
    pub node_location: Option<String>,
    /// Creating node's placement weight (`None` ⇒ default weight).
    pub node_weight: Option<u32>,
    /// Creating node's placement labels (config-sourced, reserved key rejected
    /// at parse time). Flow into the node's placement-map entry.
    pub node_labels: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateRealmError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("authorization document not found")]
    DocNotFound,
    #[error("realm config document not found")]
    ConfigDocMissing,
    #[error("realm_admin role not found")]
    AdminRoleMissing,
    #[error("placement location must be at most 64 characters")]
    LongNodeLocation,
    #[error(transparent)]
    InvalidHandle(#[from] FieldError),
    #[error("realm config seed produced no default placement strategy")]
    DefaultStrategyMissing,
    #[error("creating realm did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for CreateRealmError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "CreateRealm".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

/// Writes the realm's authorization document, its config with the founding node and the seeded
/// admin events in one write transaction.
#[derive(Debug, PartialEq)]
pub struct CreateRealmOperation {
    config: CreateRealmConfig,
    replication_factor: u32,
    auth_doc: Option<RealmAuthorizationDocument>,
    config_doc: Option<RealmConfigDocument>,
    now_ms: u64,
    ids: IdMint,
}

impl Operation for CreateRealmOperation {
    type Output = CreatedRealm;
    type Error = CreateRealmError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<CreatedRealm>, CreateRealmError> {
        let mut writes = vec![self.auth_write()?];
        writes.extend(self.config_writes()?);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A failed drain timer leaves the durable outbox retryable.
    fn next(&mut self, result: IoResult) -> Result<Next<CreatedRealm>, CreateRealmError> {
        result.done()?;
        let (Some(config), Some(auth)) = (self.config_doc.clone(), self.auth_doc.clone()) else {
            return Err(CreateRealmError::ConfigDocMissing);
        };
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then {
            output: (config, auth),
            calls,
        })
    }
}

impl CreateRealmOperation {
    pub fn new(config: CreateRealmConfig) -> Self {
        CreateRealmOperation {
            config,
            replication_factor: METADATA_REPLICATION_FACTOR,
            auth_doc: None,
            config_doc: None,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    /// The number of metadata copies the realm starts with, also for its default strategies.
    pub fn with_replication_factor(mut self, factor: u32) -> Self {
        self.replication_factor = factor;
        self
    }

    /// The default authorization document of the realm.
    fn auth_write(&mut self) -> Result<(&'static str, Key, Value), CreateRealmError> {
        let realm_id = self.config.actor.realm_id;
        let auth_doc = RealmAuthorizationDocument::default_realm_doc(realm_id);
        let value = auth_doc.to_bytes(&self.config.actor)?.into();
        self.auth_doc = Some(auth_doc);
        Ok((AUTH_KEYSPACE, (*realm_id.as_bytes()).into(), value))
    }

    /// The config document with the founding node, its placement seeds and the seeded admin
    /// state and events.
    fn config_writes(&mut self) -> Result<Vec<(&'static str, Key, Value)>, CreateRealmError> {
        let realm_id = self.config.actor.realm_id;
        let providers = self.config.oidc_providers.clone();
        let mut config_doc = RealmConfigDocument::new(realm_id, providers, self.replication_factor);
        config_doc.description = self.config.realm_description.clone();
        config_doc.ensure_node(self.config.actor.node_id, RealmNodeKind::Management);
        // The creator owns the root pool and consumes its first band before onboarding peers.
        config_doc.band_pools.push(BandPool {
            pool_id: self.ids.mint(self.now_ms),
            parent: None,
            issuer: self.config.actor.node_id,
            owner: self.config.actor.node_id,
            start: FIRST_GRANTABLE_HANDLE,
            end: band_start(HANDLE_BANDS),
        });
        let creator_range = HandleRange {
            range_id: self.ids.mint(self.now_ms),
            owner: self.config.actor.node_id,
            start: FIRST_GRANTABLE_HANDLE,
            end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
        };
        config_doc.placement_handle_ranges.push(creator_range);
        seed_placement_defaults(&mut config_doc);
        // The band's reserved first handle is the creator's JobControl handle.
        let handle = PlacementHandle::new(creator_range.start)?;
        let strategy_id = config_doc
            .default_strategy_id
            .ok_or(CreateRealmError::DefaultStrategyMissing)?;
        config_doc.placement_bindings.push(PlacementBinding {
            handle,
            scope: PlacementScope::Realm(realm_id),
            document_class: DocumentClass::JobControl,
            strategy_id,
            allocator_range_id: Some(creator_range.range_id),
            allocated_by: Some(self.config.actor.node_id),
            allocated_at_ms: Some(self.now_ms),
        });
        config_doc
            .placement_map
            .push(self.creating_node_placement()?);
        // Epoch one and its reducer events make the creator's seeded activations advanceable.
        config_doc.snapshot_candidate_map();
        self.config_doc = Some(config_doc.clone());

        let key = (*realm_id.as_bytes()).into();
        let value = config_doc.to_bytes(&self.config.actor)?.into();
        let mut writes = vec![(REALM_CONFIG_KEYSPACE, key, value)];
        writes.extend(self.reducer_seed_writes()?);
        Ok(writes)
    }

    fn creating_node_placement(&self) -> Result<NodePlacementEntry, CreateRealmError> {
        let (location, weight) = normalize_placement_input(
            self.config.node_location.as_deref(),
            self.config.node_weight,
        )
        .map_err(|_| CreateRealmError::LongNodeLocation)?;
        Ok(NodePlacementEntry {
            node_id: self.config.actor.node_id,
            location,
            weight,
            full: false,
            draining: false,
            labels: self.config.node_labels.clone(),
        })
    }

    fn reducer_seed_writes(&mut self) -> Result<Vec<(&'static str, Key, Value)>, CreateRealmError> {
        let realm_id = self.config.actor.realm_id;
        let config_doc = self
            .config_doc
            .as_ref()
            .ok_or(CreateRealmError::ConfigDocMissing)?;
        let auth_doc = self
            .auth_doc
            .as_ref()
            .ok_or(CreateRealmError::DocNotFound)?;
        let realm_admin_role = auth_doc
            .roles
            .values()
            .find(|role| role.name == "realm_admin")
            .ok_or(CreateRealmError::AdminRoleMissing)?;

        let realm_target = AdminDocumentTarget::Realm { realm_id };
        let mut realm_state = AdminDocumentState::new(realm_target);
        let realm_role_event = realm_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::RealmRoleCreated {
                role: AdminRoleDefinition::from(realm_admin_role),
            },
            self.ids.mint_event(self.now_ms),
        )?;

        let config_target = AdminDocumentTarget::RealmConfig { realm_id };
        let mut config_state = AdminDocumentState::new(config_target);
        let config_node_event = config_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigNodeEnsured {
                node_id: self.config.actor.node_id,
                kind: RealmNodeKind::Management,
            },
            self.ids.mint_event(self.now_ms),
        )?;
        let mut config_events = vec![config_node_event];
        for pool in &config_doc.band_pools {
            config_events.push(config_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::BandPoolAssigned { pool: *pool },
                self.ids.mint_event(self.now_ms),
            )?);
        }
        for range in &config_doc.placement_handle_ranges {
            config_events.push(config_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::HandleRangeGranted { range: *range },
                self.ids.mint_event(self.now_ms),
            )?);
        }
        let mut oidc_providers = self.config.oidc_providers.clone();
        oidc_providers.sort_by(|left, right| left.id.cmp(&right.id));
        for provider in oidc_providers {
            config_events.push(config_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::OidcProviderUpserted { provider },
                self.ids.mint_event(self.now_ms),
            )?);
        }
        config_events.push(config_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigSettingsSet {
                metadata_replication: config_doc.metadata_replication.clone(),
                discovery: config_doc.discovery.clone(),
            },
            self.ids.mint_event(self.now_ms),
        )?);
        config_events.push(config_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigDescriptionSet {
                description: config_doc.description.clone(),
            },
            self.ids.mint_event(self.now_ms),
        )?);
        config_events.extend(seed_placement_events(
            &mut config_state,
            &self.config.actor,
            config_doc,
            &mut self.ids,
            self.now_ms,
        )?);
        config_events.push(config_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::NodePlacementSet {
                entry: self.creating_node_placement()?,
            },
            self.ids.mint_event(self.now_ms),
        )?);
        for map in &config_doc.candidate_maps {
            config_events.push(config_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::CandidateMapPublished { map: map.clone() },
                self.ids.mint_event(self.now_ms),
            )?);
            for strategy in &config_doc.strategies {
                config_events.push(config_state.apply_operation(
                    &self.config.actor,
                    AdminDocumentOperation::ConfigActivationsInitialized {
                        strategy_id: strategy.strategy_id,
                        candidate_map_epoch: map.epoch,
                    },
                    self.ids.mint_event(self.now_ms),
                )?);
            }
        }
        // The creating node runs account merges until it hands that role on.
        config_events.push(config_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::MergeCoordinatorSet {
                node_id: self.config.actor.node_id,
            },
            self.ids.mint_event(self.now_ms),
        )?);

        let realm_auth_target = DocumentTarget::RealmAuthorization { realm_id };
        let realm_config_target = DocumentTarget::RealmConfig { realm_id };
        let realm_auth_placement =
            target_placement_ref(config_doc, &realm_auth_target, Default::default());
        let realm_config_placement =
            target_placement_ref(config_doc, &realm_config_target, Default::default());
        let known = KnownClocks {
            nodes: config_state.node_clock(),
            ..KnownClocks::default()
        };
        let realm_auth_record = new_identified_record(
            realm_role_event.event_id,
            self.config.actor.node_id,
            realm_auth_target,
            Vec::new(),
            DocumentOutboxEvent::known_admin(realm_role_event, &known),
            realm_auth_placement,
            true,
        );
        let mut writes = vec![
            reducer_state_entry(&realm_state)?,
            reducer_state_entry(&config_state)?,
            outbox_write_entry(&realm_auth_record).map_err(ConversionError::from)?,
        ];
        for event in config_events {
            let record = new_identified_record(
                event.event_id,
                self.config.actor.node_id,
                realm_config_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::admin(event),
                realm_config_placement,
                true,
            );
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }

        Ok(writes)
    }
}

fn seed_placement_defaults(config: &mut RealmConfigDocument) {
    config.seed_default_placement();
}

/// Reducer events that seed one fresh realm config's placement identity:
/// strategies, seeded placement bindings, default/job-family strategies and class
/// bindings. Every bootstrap path applies them, so rebuilds materialize identically.
pub fn seed_placement_events(
    state: &mut AdminDocumentState,
    actor: &Actor,
    document: &RealmConfigDocument,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let mut events = Vec::new();
    for strategy in &document.strategies {
        events.push(state.apply_operation(
            actor,
            AdminDocumentOperation::PlacementStrategyUpserted {
                strategy: strategy.clone(),
            },
            ids.mint_event(now_ms),
        )?);
    }
    for binding in &document.placement_bindings {
        events.push(state.apply_operation(
            actor,
            AdminDocumentOperation::PlacementBindingAppended {
                binding: binding.clone(),
            },
            ids.mint_event(now_ms),
        )?);
    }
    if let Some(strategy_id) = document.default_strategy_id {
        events.push(state.apply_operation(
            actor,
            AdminDocumentOperation::ConfigStrategySet { strategy_id },
            ids.mint_event(now_ms),
        )?);
    }
    events.push(state.apply_operation(
        actor,
        AdminDocumentOperation::JobFamilySet {
            strategy_id: document.family_strategy_id,
        },
        ids.mint_event(now_ms),
    )?);
    for binding in &document.strategy_bindings {
        events.push(state.apply_operation(
            actor,
            AdminDocumentOperation::StrategyBindingSet {
                binding: binding.clone(),
            },
            ids.mint_event(now_ms),
        )?);
    }
    Ok(events)
}

#[cfg(test)]
#[path = "create_realm_tests.rs"]
mod test;
