//! Owns a document's persistent identifier state, moving it from requested to active.
//! Each step is a compare-and-set that also queues its publish, so replay cannot mint twice.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#[path = "persistent_id_forward.rs"]
pub mod forward;

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::ID_MAPPING_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::persistent_id::{PersistentIdMapping, persistent_id_key};
use aruna_core::structs::secondary_id::SecondaryIdentifier;
use ulid::Ulid;

use crate::metadata::id_mapping::{MappingRoute, PersistentIdError, mapping_route_for};
use crate::metadata::pid_transition::{PidOutcome, PidTransition, PidTransitionOperation};
use crate::metadata::secondary_ids::{AddIdentifiersInput, AddIdentifiersOperation};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::load_config::config_unavailable;
use aruna_ops_identity::sync::outbox::record::schedule_drain_effect;

/// Reads one document's persistent identifier mapping, if it has one.
#[derive(Debug, PartialEq)]
pub struct MappingReadOperation {
    document_id: Ulid,
}

impl MappingReadOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self { document_id }
    }
}

impl Operation for MappingReadOperation {
    type Output = Option<PersistentIdMapping>;
    type Error = PersistentIdError;

    fn first(&mut self) -> Result<Next<Option<PersistentIdMapping>>, PersistentIdError> {
        let key = persistent_id_key(self.document_id);
        Ok(Next::Call(read_row(ID_MAPPING_KEYSPACE, key)))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<Option<PersistentIdMapping>>, PersistentIdError> {
        let mapping = result
            .value()?
            .map(|bytes| PersistentIdMapping::from_bytes(bytes.as_ref()))
            .transpose()
            .map_err(PersistentIdError::Conversion)?;
        Ok(Next::Done(mapping))
    }
}

/// One change of a document's mapping on this node.
#[derive(Clone, Debug, PartialEq)]
pub enum PidChange {
    /// Mint, fail or withdraw the mapping. A mint without a projected registry row commits
    /// `Processing` and the caller defers.
    Transition(PidTransition),
    /// Adds external identifiers; callers route to the PID authority first.
    AddIdentifiers {
        identifiers: Vec<SecondaryIdentifier>,
        occurred_at_ms: u64,
    },
}

#[derive(Debug, PartialEq)]
enum ChangeStage {
    Config,
    Change,
}

/// Applies one [`PidChange`] in a transaction that reruns after a lost conflict, fenced by the
/// mapping's placement when this node has a network, and wakes the outbox drain after a commit.
/// The output is the authoritative mapping and whether this change applied.
#[derive(Debug, PartialEq)]
pub struct PidChangeOperation {
    realm_id: RealmId,
    local_node: Option<NodeId>,
    document_id: Ulid,
    change: Option<PidChange>,
    adding: bool,
    stage: ChangeStage,
}

impl PidChangeOperation {
    /// `local_node` is this node on the network; without one the change is not fenced.
    pub fn new(
        (realm_id, local_node): (RealmId, Option<NodeId>),
        document_id: Ulid,
        change: PidChange,
    ) -> Self {
        Self {
            realm_id,
            local_node,
            document_id,
            adding: matches!(change, PidChange::AddIdentifiers { .. }),
            change: Some(change),
            stage: ChangeStage::Config,
        }
    }

    fn route(
        &self,
        config: &RealmConfigDocument,
        node: NodeId,
    ) -> Result<MappingRoute, PersistentIdError> {
        mapping_route_for(config, self.realm_id, self.document_id, node).ok_or_else(|| {
            PersistentIdError::Unavailable("persistent id placement is unavailable".to_string())
        })
    }

    fn change(
        &mut self,
        route: Option<MappingRoute>,
    ) -> Result<Next<(PersistentIdMapping, bool)>, PersistentIdError> {
        let change = self.change.take().ok_or_else(|| {
            PersistentIdError::Unavailable("the change was already started".to_string())
        })?;
        let document_id = self.document_id;
        let seed = document_id.to_bytes();
        let child = match change {
            PidChange::Transition(transition) => IoCall::retry_with(
                move || PidTransitionOperation::new(route.clone(), document_id, transition.clone()),
                &seed,
            ),
            PidChange::AddIdentifiers {
                identifiers,
                occurred_at_ms,
            } => {
                let input = AddIdentifiersInput {
                    document_id,
                    identifiers,
                    route,
                    occurred_at_ms,
                };
                IoCall::retry_with(move || AddIdentifiersOperation::new(input.clone()), &seed)
            }
        };
        self.stage = ChangeStage::Change;
        Ok(Next::Call(child))
    }

    /// The result, with a drain wake once a change committed.
    fn changed(
        &self,
        (mapping, applied): (PersistentIdMapping, bool),
        committed: bool,
    ) -> Next<(PersistentIdMapping, bool)> {
        let output = (mapping, applied);
        match committed {
            true => Next::Then {
                output,
                calls: vec![IoCall::from(schedule_drain_effect())],
            },
            false => Next::Done(output),
        }
    }
}

impl Operation for PidChangeOperation {
    type Output = (PersistentIdMapping, bool);
    type Error = PersistentIdError;

    fn first(&mut self) -> Result<Next<(PersistentIdMapping, bool)>, PersistentIdError> {
        if self.local_node.is_none() {
            return self.change(None);
        }
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<(PersistentIdMapping, bool)>, PersistentIdError> {
        match self.stage {
            ChangeStage::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|error| {
                    config_unavailable(&error);
                    PersistentIdError::Unavailable(
                        "realm placement config is unavailable".to_string(),
                    )
                })?;
                let node = self.local_node.ok_or_else(|| {
                    PersistentIdError::Unavailable(
                        "persistent id placement is unavailable".to_string(),
                    )
                })?;
                let route = self.route(&config, node)?;
                self.change(Some(route))
            }
            // Added identifiers commit exactly when they change the mapping.
            ChangeStage::Change if self.adding => {
                let added = result.child::<(PersistentIdMapping, bool), PersistentIdError>()??;
                let committed = added.1;
                Ok(self.changed(added, committed))
            }
            ChangeStage::Change => {
                let outcome = result.child::<PidOutcome, PersistentIdError>()??;
                let committed = outcome.committed;
                Ok(self.changed((outcome.mapping, outcome.applied), committed))
            }
        }
    }
}

#[cfg(test)]
#[path = "id_lifecycle_tests.rs"]
mod tests;
