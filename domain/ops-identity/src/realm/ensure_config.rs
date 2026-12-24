//! Makes sure the realm config exists and lists the target node with its kind and handles.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::{config_node_path, parse_config_node};
use aruna_core::reducer::placement::overlay_placement;
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::rows::values;
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, reducer_state_key, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group_delete::MembershipFence;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::placement::record::{
    BandPool, DocumentClass, FIRST_GRANTABLE_HANDLE, HANDLE_BANDS, HANDLE_RANGE_SIZE, HandleRange,
    PlacementBinding, PlacementScope, band_start, coordinator_spans, owned_pools,
};
use aruna_core::structured_id::PlacementHandle;
use aruna_core::types::{Key, KeySpace, Value};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;

type EnsureTurn = Result<Next<RealmConfigDocument>, EnsureConfigError>;

#[derive(Debug, Clone, PartialEq)]
pub struct EnsureConfigParams {
    pub actor: Actor,
    pub target_node_id: NodeId,
    pub target_node_kind: RealmNodeKind,
    pub metadata_replication_factor: u32,
    pub realm_description: String,
    pub create_if_missing: bool,
    pub reject_kind_mismatch: bool,
}

#[derive(Debug, Error, PartialEq)]
pub enum EnsureConfigError {
    #[error("realm membership is frozen while group deletion is pending")]
    DeletionPending,
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error("realm config node {node_id} already exists with a different kind")]
    NodeKindMismatch { node_id: NodeId },
    #[error("realm handle space is fully assigned")]
    HandleSpaceExhausted,
    #[error("onboarding coordinator {node_id} has no band pool")]
    CoordinatorPoolMissing { node_id: NodeId },
    #[error("realm config has no placement strategy for the job-control binding")]
    DefaultStrategyMissing,
    #[error("granted band start is not a valid placement handle")]
    InvalidBandStart,
    #[error("operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for EnsureConfigError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "EnsureConfig".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

/// Ensures the target node's entry, handle range and job-control binding in the realm config in
/// one write transaction; an unchanged config commits nothing. Callers rerun it after a lost
/// commit.
#[derive(Debug, PartialEq)]
pub struct EnsureConfigOperation {
    config: EnsureConfigParams,
    membership: MembershipFence,
    stage: Stage,
    document: Option<RealmConfigDocument>,
    deletes: Vec<(KeySpace, Key)>,
    now_ms: u64,
    ids: IdMint,
}

struct EnsureResources {
    seed_pool: Option<BandPool>,
    assigned_range: HandleRange,
    range_is_noop: bool,
    job_binding: Option<PlacementBinding>,
    transfer_pool: Option<BandPool>,
}

/// What the ensure transaction waits for.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stage {
    Read,
    Write,
    Delete,
}

impl Operation for EnsureConfigOperation {
    type Output = RealmConfigDocument;
    type Error = EnsureConfigError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> EnsureTurn {
        let document = self.document_ref();
        let target = self.admin_target();
        Ok(Next::Call(IoCall::Read(vec![
            (document.storage_keyspace(), document.storage_key()),
            (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target)),
            (
                aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
                MembershipFence::key(self.config.actor.realm_id),
            ),
        ])))
    }

    fn next(&mut self, result: IoResult) -> EnsureTurn {
        match self.stage {
            Stage::Read => {
                let [document, reducer, membership] = values::<3>(result)?;
                self.membership = MembershipFence::from_value(membership.as_deref())?;
                self.emit_document_write(document, reducer)
            }
            Stage::Write if !self.deletes.is_empty() => {
                result.done()?;
                self.stage = Stage::Delete;
                Ok(Next::Call(IoCall::Delete(std::mem::take(
                    &mut self.deletes,
                ))))
            }
            Stage::Write | Stage::Delete => {
                result.done()?;
                self.finish()
            }
        }
    }
}

impl EnsureConfigOperation {
    pub fn new(config: EnsureConfigParams) -> Self {
        Self {
            config,
            membership: MembershipFence::default(),
            stage: Stage::Read,
            document: None,
            deletes: Vec::new(),
            now_ms: 0,
            ids: IdMint::default(),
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

    fn plan_resources(
        &mut self,
        document: &RealmConfigDocument,
        reducer_state: &AdminDocumentState,
        fresh: bool,
    ) -> Result<EnsureResources, EnsureConfigError> {
        let seed_pool = (fresh && document.band_pools.is_empty()).then(|| BandPool {
            pool_id: self.ids.mint(self.now_ms),
            parent: None,
            issuer: self.config.actor.node_id,
            owner: self.config.actor.node_id,
            start: FIRST_GRANTABLE_HANDLE,
            end: band_start(HANDLE_BANDS),
        });
        let mut pools = document.band_pools.clone();
        pools.extend(seed_pool);

        let directory = document.handle_range_directory();
        let usable_ranges = directory.granted_to(&self.config.target_node_id);
        // Reuse a grant or consume the lowest free band from the coordinator's disjoint pool.
        let assigned_range = match usable_ranges.first() {
            Some(usable) => *usable,
            None => {
                let spans = coordinator_spans(&pools, &self.config.actor.node_id);
                if spans.is_empty() {
                    return Err(EnsureConfigError::CoordinatorPoolMissing {
                        node_id: self.config.actor.node_id,
                    });
                }
                let (start, end) = directory
                    .free_band_in(&spans)
                    .ok_or(EnsureConfigError::HandleSpaceExhausted)?;
                HandleRange {
                    range_id: self.ids.mint(self.now_ms),
                    owner: self.config.target_node_id,
                    start,
                    end,
                }
            }
        };
        let range_is_noop = reducer_state
            .materialized_handle_ranges()
            .get(&assigned_range.range_id)
            == Some(&assigned_range);
        let job_handle = PlacementHandle::new(assigned_range.start)
            .map_err(|_| EnsureConfigError::InvalidBandStart)?;
        let job_binding = if document
            .placement_bindings
            .iter()
            .any(|binding| binding.handle == job_handle)
        {
            None
        } else {
            let strategy_id = document
                .default_strategy_id
                .or_else(|| {
                    document
                        .strategies
                        .first()
                        .map(|strategy| strategy.strategy_id)
                })
                .ok_or(EnsureConfigError::DefaultStrategyMissing)?;
            Some(PlacementBinding {
                handle: job_handle,
                scope: PlacementScope::Realm(self.config.actor.realm_id),
                document_class: DocumentClass::JobControl,
                strategy_id,
                allocator_range_id: Some(assigned_range.range_id),
                allocated_by: Some(self.config.target_node_id),
                allocated_at_ms: Some(self.now_ms),
            })
        };
        let transfer_pool = self.transfer_pool(document, &pools, assigned_range);
        Ok(EnsureResources {
            seed_pool,
            assigned_range,
            range_is_noop,
            job_binding,
            transfer_pool,
        })
    }

    fn transfer_pool(
        &mut self,
        document: &RealmConfigDocument,
        pools: &[BandPool],
        assigned_range: HandleRange,
    ) -> Option<BandPool> {
        if self.config.target_node_kind != RealmNodeKind::Management
            || self.config.target_node_id == self.config.actor.node_id
            || !coordinator_spans(pools, &self.config.target_node_id).is_empty()
        {
            return None;
        }
        let spans = coordinator_spans(pools, &self.config.actor.node_id);
        let mut consumed = document.placement_handle_ranges.clone();
        consumed.push(assigned_range);
        let child = pool_transfer_slice(&spans, &consumed).and_then(|(start, end)| {
            owned_pools(pools, &self.config.actor.node_id)
                .into_iter()
                .find(|pool| pool.start <= start && end <= pool.end)
                .map(|parent| BandPool {
                    pool_id: self.ids.mint(self.now_ms),
                    parent: Some(parent.pool_id),
                    issuer: self.config.actor.node_id,
                    owner: self.config.target_node_id,
                    start,
                    end,
                })
        });
        if child.is_none() {
            warn!(
                target_node = %self.config.target_node_id,
                "New coordinator gets no band pool: the acting pool cannot be split"
            );
        }
        child
    }

    fn apply_config_events(
        &mut self,
        reducer_state: &mut AdminDocumentState,
        document: &RealmConfigDocument,
        fresh: bool,
        node_is_noop: bool,
        resources: EnsureResources,
    ) -> Result<Vec<AdminDocumentEvent>, EnsureConfigError> {
        let mut events = Vec::with_capacity(5);
        if !node_is_noop {
            events.push(apply_node_ensure(
                reducer_state,
                &self.config.actor,
                self.config.target_node_id,
                self.config.target_node_kind.clone(),
                self.ids.mint(self.now_ms),
            )?);
        }
        if let Some(pool) = resources.seed_pool {
            events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::BandPoolAssigned { pool },
                self.ids.mint(self.now_ms),
            )?);
        }
        if !resources.range_is_noop {
            events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::HandleRangeGranted {
                    range: resources.assigned_range,
                },
                self.ids.mint(self.now_ms),
            )?);
        }
        if let Some(binding) = resources.job_binding {
            events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::PlacementBindingAppended { binding },
                self.ids.mint(self.now_ms),
            )?);
        }
        if let Some(pool) = resources.transfer_pool {
            events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::BandPoolAssigned { pool },
                self.ids.mint(self.now_ms),
            )?);
        }
        // Reducer events preserve fresh placement identity and family routing during rebuilds.
        if fresh
            && reducer_state.materialized_family_strategy().is_none()
            && reducer_state.materialized_strategies().is_empty()
        {
            events.extend(crate::realm::create_realm::seed_placement_events(
                reducer_state,
                &self.config.actor,
                document,
                &mut self.ids,
                self.now_ms,
            )?);
        }
        Ok(events)
    }

    fn emit_document_write(
        &mut self,
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    ) -> EnsureTurn {
        let fresh = document_value.is_none();
        let mut document = match document_value.as_deref() {
            Some(value) => RealmConfigDocument::from_bytes(value)?,
            None if self.config.create_if_missing => {
                let mut document = RealmConfigDocument::new(
                    self.config.actor.realm_id,
                    Vec::new(),
                    self.config.metadata_replication_factor,
                );
                document.description = self.config.realm_description.clone();
                // Seed default placement so no production path ever constructs a
                // strategy-less config (placement resolution needs strategies).
                document.seed_default_placement();
                document
            }
            None => return Err(EnsureConfigError::ConfigMissing),
        };

        if self.config.reject_kind_mismatch {
            let target_node_id = self.config.target_node_id.to_string();
            if document.nodes.iter().any(|node| {
                node.node_id == target_node_id && node.kind != self.config.target_node_kind
            }) {
                return Err(EnsureConfigError::NodeKindMismatch {
                    node_id: self.config.target_node_id,
                });
            }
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
        overlay_reducer_state(&mut document, &reducer_state, self.now_ms);

        let node_is_noop = previous_reducer_state.as_ref().is_some_and(|state| {
            node_ensure_noop(
                &document,
                state,
                &self.config.target_node_id,
                &self.config.target_node_kind,
            )
        });
        if !node_is_noop && !self.membership.pending.is_empty() {
            return Err(EnsureConfigError::DeletionPending);
        }
        let resources = self.plan_resources(&document, &reducer_state, fresh)?;
        if node_is_noop
            && resources.range_is_noop
            && resources.job_binding.is_none()
            && resources.seed_pool.is_none()
            && resources.transfer_pool.is_none()
        {
            return Ok(Next::Done(document));
        }

        let admin_events = self.apply_config_events(
            &mut reducer_state,
            &document,
            fresh,
            node_is_noop,
            resources,
        )?;
        overlay_reducer_state(&mut document, &reducer_state, self.now_ms);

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
        self.deletes = stale_conflict_deletes;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A failed drain timer leaves the durable outbox retryable.
    fn finish(&mut self) -> EnsureTurn {
        let output = self.document.take().ok_or(EnsureConfigError::NotFinished)?;
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then { output, calls })
    }
}

/// Upper half of the largest free band run of `spans`; `None` when fewer than
/// two free bands remain (the new coordinator then starts without a pool).
fn pool_transfer_slice(spans: &[(u32, u32)], consumed: &[HandleRange]) -> Option<(u32, u32)> {
    let mut best: Option<(u32, u32)> = None;
    for (span_start, span_end) in spans {
        let mut run_start = None;
        let bands = span_end.saturating_sub(*span_start) / HANDLE_RANGE_SIZE;
        for band in 0..=bands {
            let start = span_start + band * HANDLE_RANGE_SIZE;
            let free = band < bands
                && !consumed
                    .iter()
                    .any(|range| range.start < start + HANDLE_RANGE_SIZE && start < range.end);
            match (free, run_start) {
                (true, None) => run_start = Some(start),
                (false, Some(from)) => {
                    if best
                        .is_none_or(|(best_start, best_end)| start - from > best_end - best_start)
                    {
                        best = Some((from, start));
                    }
                    run_start = None;
                }
                _ => {}
            }
        }
    }
    let (start, end) = best?;
    let bands = (end - start) / HANDLE_RANGE_SIZE;
    (bands >= 2).then(|| (start + bands.div_ceil(2) * HANDLE_RANGE_SIZE, end))
}

fn apply_node_ensure(
    state: &mut AdminDocumentState,
    actor: &Actor,
    node_id: NodeId,
    kind: RealmNodeKind,
    event_id: Ulid,
) -> Result<AdminDocumentEvent, AdminDocumentError> {
    let observed = state.clock.clone();
    let event = AdminDocumentEvent {
        event_id,
        target: state.target.clone(),
        origin_node_id: actor.node_id,
        origin_seq: observed.sequence_for(&actor.node_id) + 1,
        observed,
        known_clocks: None,
        actor: actor.clone(),
        op: AdminDocumentOperation::ConfigNodeEnsured { node_id, kind },
    };
    state.apply(&event)?;
    Ok(event)
}

pub fn overlay_reducer_state(
    config: &mut RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    now_ms: u64,
) {
    for path in reducer_state.conflicts.keys() {
        if let Some(node_id) = parse_config_node(path) {
            remove_config_node(config, &node_id);
        }
    }

    for node_id in reducer_state.removed_config_nodes() {
        remove_config_node(config, &node_id);
    }

    for (node_id, kind) in reducer_state.materialized_config_nodes() {
        let path = config_node_path(&node_id);
        if reducer_state.conflicts.contains_key(&path) {
            remove_config_node(config, &node_id);
            continue;
        }
        config.ensure_node(node_id, kind);
    }

    overlay_placement(config, reducer_state, now_ms);
}

fn node_ensure_noop(
    document: &RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    node_id: &NodeId,
    kind: &RealmNodeKind,
) -> bool {
    let path = config_node_path(node_id);
    !reducer_state.conflicts.contains_key(&path)
        && reducer_state
            .materialized_config_nodes()
            .get(node_id)
            .is_some_and(|materialized_kind| materialized_kind == kind)
        && config_node_kind(document, node_id, kind)
}

fn config_node_kind(
    document: &RealmConfigDocument,
    node_id: &NodeId,
    kind: &RealmNodeKind,
) -> bool {
    let node_id = node_id.to_string();
    let mut matches = document.nodes.iter().filter(|node| node.node_id == node_id);
    matches.next().is_some_and(|node| node.kind == *kind) && matches.all(|node| node.kind == *kind)
}

fn remove_config_node(config: &mut RealmConfigDocument, node_id: &NodeId) {
    let node_id = node_id.to_string();
    config.nodes.retain(|node| node.node_id != node_id);
}

#[cfg(test)]
#[path = "ensure_config_tests.rs"]
mod pure_tests;
