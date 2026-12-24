//! Applies placement events for node entries, strategies, bindings and overrides.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::placement::candidate_map_value;
use super::super::{AdminApplyStatus, AdminDocumentError, AdminDocumentState};
use crate::admin_documents::{AdminDocumentEvent, AdminDocumentOperation};
use crate::reducer::paths::{
    CONFIG_STRATEGY_PATH, JOB_FAMILY_PATH, placement_entry_value, placement_override_value,
    placement_strategy_value, strategy_binding_value,
};
use crate::reducer::placement::{
    activation_path, candidate_map_path, decode_placement_strategy, placement_node_path,
    placement_override_path, placement_strategy_path, strategy_binding_path,
};
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::record::MAX_SHARD_COUNT;
use crate::structs::storage::node_info::reserved_label;
use std::collections::BTreeSet;

impl AdminDocumentState {
    pub(super) fn apply_placement(
        &mut self,
        event: &AdminDocumentEvent,
        realm_id: &RealmId,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        match &event.op {
            AdminDocumentOperation::NodePlacementSet { entry } => {
                if let Some(label) = reserved_label(&entry.labels) {
                    return Err(AdminDocumentError::ReservedPlacementLabel(
                        label.to_string(),
                    ));
                }
                self.apply_value(
                    event,
                    placement_node_path(&entry.node_id),
                    Some(placement_entry_value(entry)),
                );
            }
            AdminDocumentOperation::NodePlacementRemoved { node_id } => {
                self.apply_value(event, placement_node_path(node_id), None);
            }
            AdminDocumentOperation::PlacementStrategyUpserted { strategy } => {
                if strategy.replica_count == Some(0) {
                    return Err(AdminDocumentError::ZeroReplicaCount);
                }
                if strategy.shard_count == 0
                    || !strategy.shard_count.is_power_of_two()
                    || strategy.shard_count > MAX_SHARD_COUNT
                {
                    return Err(AdminDocumentError::InvalidShardCount);
                }
                // Judged by what the author had seen, or nodes would answer each in its own way.
                let path = placement_strategy_path(&strategy.strategy_id);
                let seen = self.value_seen(event, &path);
                if (seen.as_deref().and_then(decode_placement_strategy))
                    .is_some_and(|seen| seen.shard_count != strategy.shard_count)
                {
                    return Err(AdminDocumentError::ShardCountChanged);
                }
                self.apply_value(event, path, Some(placement_strategy_value(strategy)));
            }
            AdminDocumentOperation::PlacementStrategyRemoved { strategy_id } => {
                if self.value_seen(event, JOB_FAMILY_PATH) == Some(strategy_id.to_string()) {
                    return Err(AdminDocumentError::JobFamilyRemoved);
                }
                self.apply_value(event, placement_strategy_path(strategy_id), None);
            }
            AdminDocumentOperation::ConfigStrategySet { strategy_id } => {
                self.apply_config_setting(event, CONFIG_STRATEGY_PATH, strategy_id.to_string());
            }
            AdminDocumentOperation::JobFamilySet { strategy_id } => {
                if strategy_id.is_nil() {
                    return Err(AdminDocumentError::NilJobFamily);
                }
                if (self.value_seen(event, JOB_FAMILY_PATH))
                    .is_some_and(|seen| seen != strategy_id.to_string())
                {
                    return Err(AdminDocumentError::JobFamilyChanged);
                }
                self.apply_config_setting(event, JOB_FAMILY_PATH, strategy_id.to_string());
            }
            AdminDocumentOperation::StrategyBindingSet { binding } => {
                self.apply_value(
                    event,
                    strategy_binding_path(&binding.scope),
                    Some(strategy_binding_value(binding)),
                );
            }
            AdminDocumentOperation::StrategyBindingRemoved { scope } => {
                self.apply_value(event, strategy_binding_path(scope), None);
            }
            AdminDocumentOperation::PlacementOverrideSet { record } => {
                self.apply_value(
                    event,
                    placement_override_path(&record.subject),
                    Some(placement_override_value(record)),
                );
            }
            AdminDocumentOperation::PlacementOverrideRemoved { subject } => {
                self.apply_value(event, placement_override_path(subject), None);
            }
            AdminDocumentOperation::PlacementBindingAppended { binding } => {
                self.apply_placement_binding(event, binding);
            }
            AdminDocumentOperation::CandidateMapPublished { map } => {
                // Epoch zero is reserved for "no map", and a map naming a node
                // twice would make its selection weight ambiguous.
                let mut seen = BTreeSet::new();
                if map.epoch == 0 || !map.nodes.iter().all(|node| seen.insert(node.node_id)) {
                    return Err(AdminDocumentError::InvalidCandidateMap);
                }
                self.apply_immutable_value(
                    event,
                    candidate_map_path(map.epoch),
                    candidate_map_value(map),
                );
            }
            AdminDocumentOperation::ConfigActivationsInitialized {
                strategy_id,
                candidate_map_epoch,
            } => {
                if *candidate_map_epoch == 0 {
                    return Err(AdminDocumentError::InvalidCandidateMap);
                }
                self.apply_immutable_value(
                    event,
                    activation_path(strategy_id),
                    candidate_map_epoch.to_string(),
                );
            }
            _ => return self.apply_transition(event, realm_id),
        }
        Ok(AdminApplyStatus::Applied)
    }
}
