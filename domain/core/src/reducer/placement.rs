//! Materializes placement state into the realm config and builds its attribute paths.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::paths::{
    CONFIG_STRATEGY_PATH, JOB_FAMILY_PATH, binding_scope_key, decode_node_kind,
    normalized_strategy_binding, parse_config_node, placement_binding_value,
};
use super::{AdminAttributeVersion, AdminDocumentState};
use crate::admin_documents::{AdminDocumentDot, AdminDocumentEvent, AdminDocumentTarget};
use crate::id::NodeId;
use crate::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use crate::structs::placement::record::{
    BandPool, BindingScope, HandleRange, NodePlacementEntry, PlacementBinding, PlacementOverride,
    PlacementRef, PlacementStrategy, StrategyBinding,
};
use crate::structs::placement::transition::{
    BucketBarrier, BucketCompletion, BucketForceFinalize, BucketPlan, CandidatePlacementMap,
    CompletionProof, DrainLimit, PlacementActivation, PlacementTransition, StallReport,
    TransitionPlan, TransitionStatus,
};
use crate::structured_id::PlacementHandle;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use ulid::Ulid;

/// Materializes reducer-owned placement state and repairs dangling references with the lowest live
/// strategy. `now_ms` prunes expired terminal transitions but never changes activation routing.
pub fn overlay_placement(
    config: &mut RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    now_ms: u64,
) {
    if reducer_state
        .user_subject_ids
        .contains_key(CONFIG_STRATEGY_PATH)
        || reducer_state.conflicts.contains_key(CONFIG_STRATEGY_PATH)
    {
        config.default_strategy_id = reducer_state.materialized_default_strategy();
    }

    // The stored family strategy is immutable, so a materialized value always
    // wins and an absent one never clears what the document already carries.
    if let Some(strategy_id) = reducer_state.materialized_family_strategy() {
        config.family_strategy_id = strategy_id;
    }

    let materialized_placement_map = reducer_state.materialized_placement_map();
    for path in reducer_state.conflicts.keys() {
        if let Some(node_id) = parse_placement_node(path) {
            config
                .placement_map
                .retain(|entry| entry.node_id != node_id);
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(node_id) = parse_placement_node(path) else {
            continue;
        };
        config
            .placement_map
            .retain(|entry| entry.node_id != node_id);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(entry) = materialized_placement_map.get(&node_id) {
            config.placement_map.push(entry.clone());
        }
    }

    let materialized_strategies = reducer_state.materialized_strategies();
    for path in reducer_state.conflicts.keys() {
        if let Some(strategy_id) = parse_placement_strategy(path) {
            config
                .strategies
                .retain(|strategy| strategy.strategy_id != strategy_id);
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(strategy_id) = parse_placement_strategy(path) else {
            continue;
        };
        config
            .strategies
            .retain(|strategy| strategy.strategy_id != strategy_id);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(strategy) = materialized_strategies.get(&strategy_id) {
            config.strategies.push(strategy.clone());
        }
    }

    let materialized_bindings = reducer_state.materialized_strategy_bindings();
    for path in reducer_state.conflicts.keys() {
        if let Some(scope_key) = parse_strategy_scope(path) {
            config
                .strategy_bindings
                .retain(|binding| binding_scope_key(&binding.scope) != scope_key);
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(scope_key) = parse_strategy_scope(path) else {
            continue;
        };
        config
            .strategy_bindings
            .retain(|binding| binding_scope_key(&binding.scope) != scope_key);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(binding) = materialized_bindings.get(scope_key) {
            config.strategy_bindings.push(binding.clone());
        }
    }

    let materialized_overrides = reducer_state.materialized_placement_overrides();
    for path in reducer_state.conflicts.keys() {
        if let Some(subject_key) = parse_override_subject(path) {
            config
                .placement_overrides
                .retain(|record| hex::encode(&record.subject) != subject_key);
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(subject_key) = parse_override_subject(path) else {
            continue;
        };
        config
            .placement_overrides
            .retain(|record| hex::encode(&record.subject) != subject_key);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(record) = materialized_overrides.get(subject_key) {
            config.placement_overrides.push(record.clone());
        }
    }

    // Immutable placement conflicts retain every divergent value so binding resolution fails closed,
    // unlike strategy-binding conflicts that drop the conflicted scope.
    let materialized_bindings = reducer_state.materialized_placement_bindings();
    for (path, conflict) in &reducer_state.conflicts {
        let Some(handle) = placement_binding_handle(path) else {
            continue;
        };
        config
            .placement_bindings
            .retain(|binding| binding.handle != handle);
        for value in &conflict.values {
            if let Some(binding) = value.value.as_deref().and_then(parse_placement_binding) {
                config.placement_bindings.push(binding);
            }
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(handle) = placement_binding_handle(path) else {
            continue;
        };
        config
            .placement_bindings
            .retain(|binding| binding.handle != handle);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(binding) = materialized_bindings.get(&handle) {
            config.placement_bindings.push(binding.clone());
        }
    }

    // Same-id grant conflicts retain every value; the range directory derives
    // distinct-id overlap conflicts.
    let materialized_ranges = reducer_state.materialized_handle_ranges();
    for (path, conflict) in &reducer_state.conflicts {
        let Some(range_id) = handle_range_id(path) else {
            continue;
        };
        config
            .placement_handle_ranges
            .retain(|range| range.range_id != range_id);
        for value in &conflict.values {
            if let Some(range) = value.value.as_deref().and_then(parse_handle_range) {
                config.placement_handle_ranges.push(range);
            }
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(range_id) = handle_range_id(path) else {
            continue;
        };
        config
            .placement_handle_ranges
            .retain(|range| range.range_id != range_id);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(range) = materialized_ranges.get(&range_id) {
            config.placement_handle_ranges.push(*range);
        }
    }

    // Band pools mirror handle ranges: same-id divergence retains every value.
    let materialized_pools = reducer_state.materialized_band_pools();
    for (path, conflict) in &reducer_state.conflicts {
        let Some(pool_id) = band_pool_id(path) else {
            continue;
        };
        config.band_pools.retain(|pool| pool.pool_id != pool_id);
        for value in &conflict.values {
            if let Some(pool) = value.value.as_deref().and_then(parse_band_pool) {
                config.band_pools.push(pool);
            }
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(pool_id) = band_pool_id(path) else {
            continue;
        };
        config.band_pools.retain(|pool| pool.pool_id != pool_id);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(pool) = materialized_pools.get(&pool_id) {
            config.band_pools.push(*pool);
        }
    }

    overlay_placement_transitions(config, reducer_state, now_ms);
    repair_placement_refs(config);
}

/// Overlays candidate maps and transitions, then re-derives every activation they govern. A conflicted
/// map epoch keeps all its divergent values (the epoch stays unusable); a conflicted plan or activation
/// drops the record entirely, so the affected buckets resolve nothing.
fn overlay_placement_transitions(
    config: &mut RealmConfigDocument,
    reducer_state: &AdminDocumentState,
    now_ms: u64,
) {
    let materialized_maps = reducer_state.materialized_candidate_maps();
    for (path, conflict) in &reducer_state.conflicts {
        let Some(epoch) = candidate_map_epoch(path) else {
            continue;
        };
        config.candidate_maps.retain(|map| map.epoch != epoch);
        for value in &conflict.values {
            if let Some(map) = value.value.as_deref().and_then(decode_candidate_map) {
                config.candidate_maps.push(map);
            }
        }
    }
    for path in reducer_state.user_subject_ids.keys() {
        let Some(epoch) = candidate_map_epoch(path) else {
            continue;
        };
        config.candidate_maps.retain(|map| map.epoch != epoch);
        if reducer_state.conflicts.contains_key(path) {
            continue;
        }
        if let Some(map) = materialized_maps.get(&epoch) {
            config.candidate_maps.push(map.clone());
        }
    }

    let transitions = reducer_state.agreed_transitions();
    for transition in &transitions {
        config
            .placement_transitions
            .retain(|existing| existing.plan.transition_id != transition.plan.transition_id);
    }
    // Released records leave the document but remain in the reduced chain so replay preserves cutovers
    // instead of regressing buckets to earlier activations.
    config.placement_transitions.extend(
        transitions
            .iter()
            .filter(|transition| !transition.released(now_ms))
            .cloned(),
    );

    let epochs = reducer_state.materialized_activation_epochs();
    let mut initialized: Vec<(Ulid, u32, u64)> = Vec::new();
    for path in reducer_state
        .user_subject_ids
        .keys()
        .chain(reducer_state.conflicts.keys())
    {
        let Some(strategy_id) = activation_strategy(path) else {
            continue;
        };
        config
            .placement_activations
            .retain(|activation| activation.strategy_id != strategy_id);
        if let (Some(epoch), Some(strategy)) =
            (epochs.get(&strategy_id), config.strategy(&strategy_id))
        {
            initialized.push((strategy_id, strategy.shard_count, *epoch));
        }
    }
    for (strategy_id, shard_count, epoch) in initialized {
        for shard in 0..shard_count {
            let mut activation = PlacementActivation {
                strategy_id,
                shard,
                activation_epoch: 1,
                candidate_map_epoch: epoch,
                transition_id: None,
            };
            for (bucket_plan, transition) in bucket_chain(&transitions, strategy_id, shard) {
                // Predecessor gate: a plan derived from another activation epoch never applies to this bucket, in any
                // replay order, so concurrent same-base plans cannot chain (see BucketPlan).
                if bucket_plan.predecessor_epoch != activation.activation_epoch {
                    continue;
                }
                if transition.bucket_ready(shard) {
                    activation.candidate_map_epoch = transition.plan.target_map_epoch;
                    activation.activation_epoch += 1;
                    activation.transition_id = None;
                } else if matches!(transition.status, TransitionStatus::Active) {
                    activation.transition_id = Some(transition.plan.transition_id);
                }
            }
            config.placement_activations.push(activation);
        }
    }
    retain_referenced_maps(config);
}

/// The plans of a bucket by the epoch each moves it from. Issuers' clocks differ, so a successor
/// may carry the smaller id; ids only rank the rivals of one epoch.
fn bucket_chain(
    transitions: &[PlacementTransition],
    strategy_id: Ulid,
    shard: u32,
) -> Vec<(&BucketPlan, &PlacementTransition)> {
    let mut chain: Vec<_> = (transitions.iter())
        .filter(|transition| transition.plan.strategy_id == strategy_id)
        .filter_map(|transition| Some((transition.plan.bucket_plan(shard)?, transition)))
        .collect();
    chain.sort_by_key(|(bucket, transition)| {
        (bucket.predecessor_epoch, transition.plan.transition_id)
    });
    chain
}

/// Drops maps nothing can select from any more: no activation names them, no
/// retained transition targets them, and they are not the newest - which the
/// next transition would target.
fn retain_referenced_maps(config: &mut RealmConfigDocument) {
    let Some(newest) = config.newest_map_epoch() else {
        return;
    };
    let referenced: BTreeSet<u64> = config
        .placement_activations
        .iter()
        .map(|activation| activation.candidate_map_epoch)
        .chain(
            config
                .placement_transitions
                .iter()
                .map(|transition| transition.plan.target_map_epoch),
        )
        .chain(std::iter::once(newest))
        .collect();
    config
        .candidate_maps
        .retain(|map| referenced.contains(&map.epoch));
}

fn order_bucket_node(left: &BucketBarrier, right: &BucketBarrier) -> Ordering {
    left.bucket.cmp(&right.bucket).then_with(|| {
        left.reported_by
            .as_bytes()
            .cmp(right.reported_by.as_bytes())
    })
}

fn order_proofs(left: &CompletionProof, right: &CompletionProof) -> Ordering {
    left.bucket
        .cmp(&right.bucket)
        .then_with(|| left.holder.as_bytes().cmp(right.holder.as_bytes()))
}

fn order_stalls(left: &StallReport, right: &StallReport) -> Ordering {
    left.bucket.cmp(&right.bucket).then_with(|| {
        left.reported_by
            .as_bytes()
            .cmp(right.reported_by.as_bytes())
    })
}

fn repair_placement_refs(config: &mut RealmConfigDocument) {
    // `placement_bindings` are intentionally exempt: they are immutable, so a binding naming a removed
    // strategy fails closed at resolve rather than being repaired here.
    let live_strategy_ids: BTreeSet<_> = config
        .strategies
        .iter()
        .map(|strategy| strategy.strategy_id)
        .collect();
    let fallback_strategy_id = live_strategy_ids.first().copied();

    let Some(fallback_strategy_id) = fallback_strategy_id else {
        config.default_strategy_id = None;
        config.strategy_bindings.clear();
        for record in &mut config.placement_overrides {
            record.strategy_id = None;
        }
        return;
    };

    if config
        .default_strategy_id
        .is_none_or(|strategy_id| !live_strategy_ids.contains(&strategy_id))
    {
        config.default_strategy_id = Some(fallback_strategy_id);
    }
    for binding in &mut config.strategy_bindings {
        if !live_strategy_ids.contains(&binding.strategy_id) {
            binding.strategy_id = fallback_strategy_id;
        }
    }
    for record in &mut config.placement_overrides {
        if record
            .strategy_id
            .is_some_and(|strategy_id| !live_strategy_ids.contains(&strategy_id))
        {
            record.strategy_id = Some(fallback_strategy_id);
        }
    }
}

impl AdminDocumentState {
    pub fn materialized_config_nodes(&self) -> BTreeMap<NodeId, RealmNodeKind> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let node_id = parse_config_node(path)?;
                let kind = version.value.as_deref().and_then(decode_node_kind)?;
                Some((node_id, kind))
            })
            .collect()
    }

    /// Nodes whose membership path reduced to no value. The overlays need them
    /// because a stored configuration still carries the earlier membership.
    pub fn removed_config_nodes(&self) -> BTreeSet<NodeId> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeSet::new();
        }

        self.user_subject_ids
            .iter()
            .filter(|(_, version)| version.value.is_none())
            .filter_map(|(path, _)| parse_config_node(path))
            .collect()
    }
    pub fn materialized_placement_map(&self) -> BTreeMap<NodeId, NodePlacementEntry> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let node_id = parse_placement_node(path)?;
                let entry = version.value.as_deref().and_then(decode_placement_entry)?;

                (entry.node_id == node_id).then_some((node_id, entry))
            })
            .collect()
    }

    pub fn materialized_strategies(&self) -> BTreeMap<Ulid, PlacementStrategy> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let strategy_id = parse_placement_strategy(path)?;
                let strategy = version
                    .value
                    .as_deref()
                    .and_then(decode_placement_strategy)?;

                (strategy.strategy_id == strategy_id).then_some((strategy_id, strategy))
            })
            .collect()
    }

    pub fn materialized_default_strategy(&self) -> Option<Ulid> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return None;
        }

        self.user_subject_ids
            .get(CONFIG_STRATEGY_PATH)
            .and_then(|version| version.value.as_deref())
            .and_then(|value| Ulid::from_string(value).ok())
    }

    /// The stored submission-family strategy. A conflicted or nil value
    /// materializes as `None`, which every derivation refuses.
    pub fn materialized_family_strategy(&self) -> Option<Ulid> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return None;
        }

        self.user_subject_ids
            .get(JOB_FAMILY_PATH)
            .and_then(|version| version.value.as_deref())
            .and_then(|value| Ulid::from_string(value).ok())
            .filter(|strategy_id| !strategy_id.is_nil())
    }

    pub fn materialized_strategy_bindings(&self) -> BTreeMap<String, StrategyBinding> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let scope_key = parse_strategy_scope(path)?;
                let binding = version
                    .value
                    .as_deref()
                    .and_then(decode_strategy_binding)
                    .map(|binding| normalized_strategy_binding(&binding))?;

                let canonical_scope_key = binding_scope_key(&binding.scope);
                (canonical_scope_key == scope_key).then_some((canonical_scope_key, binding))
            })
            .collect()
    }

    pub fn materialized_placement_overrides(&self) -> BTreeMap<String, PlacementOverride> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let subject_key = parse_override_subject(path)?;
                let record = version
                    .value
                    .as_deref()
                    .and_then(decode_placement_override)?;

                (hex::encode(&record.subject) == subject_key)
                    .then(|| (subject_key.to_string(), record))
            })
            .collect()
    }

    pub fn materialized_placement_bindings(&self) -> BTreeMap<PlacementHandle, PlacementBinding> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let handle = placement_binding_handle(path)?;
                let binding = version.value.as_deref().and_then(parse_placement_binding)?;

                (binding.handle == handle).then_some((handle, binding))
            })
            .collect()
    }

    pub fn materialized_handle_ranges(&self) -> BTreeMap<Ulid, HandleRange> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let range_id = handle_range_id(path)?;
                let range = version.value.as_deref().and_then(parse_handle_range)?;

                (range.range_id == range_id).then_some((range_id, range))
            })
            .collect()
    }
}

impl AdminDocumentState {
    pub fn materialized_candidate_maps(&self) -> BTreeMap<u64, CandidatePlacementMap> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let epoch = candidate_map_epoch(path)?;
                let map = version.value.as_deref().and_then(decode_candidate_map)?;

                (map.epoch == epoch).then_some((epoch, map))
            })
            .collect()
    }

    /// Takes the `gone` nodes out of every map of holders, so that the nodes next in rank hold their
    /// shards, and reports them drained where they had left a shard, as the change `dot`. Only for a
    /// realm that begins all histories anew, since nothing of these nodes is under way there.
    pub fn drop_holders(&mut self, gone: &BTreeSet<NodeId>, dot: AdminDocumentDot) {
        for (path, version) in &mut self.user_subject_ids {
            let map = version.value.as_deref().and_then(decode_candidate_map);
            if let Some(mut map) = map.filter(|_| candidate_map_epoch(path).is_some()) {
                map.nodes.retain(|node| !gone.contains(&node.node_id));
                version.value = Some(candidate_map_value(&map));
            }
        }
        for transition in self.materialized_transitions() {
            for bucket in transition.plan.bucket_list() {
                let left = transition.departing_holders(bucket).into_iter();
                for holder in left.filter(|holder| gone.contains(holder)) {
                    let id = &transition.plan.transition_id;
                    let report = AdminAttributeVersion {
                        value: Some(true.to_string()),
                        dot,
                    };
                    let path = transition_drain_path(id, bucket, &holder);
                    self.user_subject_ids.entry(path).or_insert(report);
                }
            }
        }
    }

    /// Map epoch each strategy's buckets were activated at. Per-bucket
    /// activations are derived from it plus the reduced transitions.
    pub fn materialized_activation_epochs(&self) -> BTreeMap<Ulid, u64> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let strategy_id = activation_strategy(path)?;
                let epoch = version.value.as_deref()?.parse().ok()?;

                Some((strategy_id, epoch))
            })
            .collect()
    }

    pub fn materialized_transition_plans(&self) -> BTreeMap<Ulid, TransitionPlan> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let (transition_id, TransitionPart::Plan) = transition_part(path)? else {
                    return None;
                };
                let plan = version.value.as_deref().and_then(decode_transition_plan)?;

                (plan.transition_id == transition_id).then_some((transition_id, plan))
            })
            .collect()
    }

    /// Assembles each transition from its plan plus the reduced barrier, proof,
    /// force, and stall sets. Entries that do not match their own path, the
    /// plan's strategy, or a planned bucket are dropped.
    pub fn materialized_transitions(&self) -> Vec<PlacementTransition> {
        let mut transitions: BTreeMap<Ulid, PlacementTransition> = self
            .materialized_transition_plans()
            .into_iter()
            .map(|(transition_id, plan)| (transition_id, PlacementTransition::new(plan)))
            .collect();

        for (path, version) in &self.user_subject_ids {
            let Some((transition_id, part)) = transition_part(path) else {
                continue;
            };
            let Some(transition) = transitions.get_mut(&transition_id) else {
                continue;
            };
            let Some(value) = version.value.as_deref() else {
                continue;
            };
            match part {
                TransitionPart::Plan => {}
                TransitionPart::Aborted => transition.status = TransitionStatus::Aborted,
                TransitionPart::Barrier(bucket, reported_by) => {
                    // Only planned old holders fence; a foreign report never
                    // enters the record or the digest proofs commit to.
                    if let Ok(frontier) = hex::decode(value)
                        && transition
                            .plan
                            .bucket_plan(bucket)
                            .is_some_and(|plan| plan.old_holders.contains(&reported_by))
                    {
                        transition.barriers.push(BucketBarrier {
                            bucket,
                            reported_by,
                            frontier,
                        });
                    }
                }
                TransitionPart::Proof(bucket, holder) => {
                    let Some((strategy_id, proof)) = decode_transition_proof(value) else {
                        continue;
                    };
                    // A proof from outside the planned target set never enters
                    // the record; the tuple predicate rejects the rest lazily.
                    if strategy_id == transition.plan.strategy_id
                        && proof.bucket == bucket
                        && proof.holder == holder
                        && transition
                            .plan
                            .bucket_plan(bucket)
                            .is_some_and(|plan| plan.target_holders.contains(&holder))
                    {
                        transition.proofs.push(proof);
                    }
                }
                TransitionPart::Forced(bucket) => {
                    if transition.plan.covers(bucket) {
                        transition.forced.push(BucketForceFinalize {
                            bucket,
                            at_risk_report: value.to_string(),
                        });
                    }
                }
                TransitionPart::Stall(bucket, reported_by) => {
                    if transition.plan.bucket_plan(bucket).is_some_and(|plan| {
                        plan.old_holders.contains(&reported_by)
                            || plan.target_holders.contains(&reported_by)
                    }) {
                        transition.stalls.push(StallReport {
                            bucket,
                            reported_by,
                            reason: value.to_string(),
                        });
                    }
                }
                TransitionPart::Drain(bucket, reported_by) => {
                    // Only a departing old holder owes (or may end) retention.
                    if transition.plan.bucket_plan(bucket).is_some_and(|plan| {
                        plan.old_holders.contains(&reported_by)
                            && !plan.target_holders.contains(&reported_by)
                    }) {
                        transition.drained.push(
                            crate::structs::placement::transition::BucketDrain {
                                bucket,
                                reported_by,
                            },
                        );
                    }
                }
            }
        }

        let mut assembled: Vec<PlacementTransition> = transitions.into_values().collect();
        for transition in assembled.iter_mut() {
            transition.barriers.sort_by(order_bucket_node);
            transition.proofs.sort_by(order_proofs);
            transition.forced.sort_by_key(|entry| entry.bucket);
            transition.stalls.sort_by(order_stalls);
            transition.drained.sort_by(|left, right| {
                left.bucket.cmp(&right.bucket).then_with(|| {
                    left.reported_by
                        .as_bytes()
                        .cmp(right.reported_by.as_bytes())
                })
            });
            transition.completed = transition
                .plan
                .buckets
                .iter()
                .filter(|plan| transition.bucket_ready(plan.bucket))
                .map(|plan| BucketCompletion {
                    bucket: plan.bucket,
                    completed_at_ms: self.proof_timestamp(transition, plan.bucket),
                })
                .collect();
        }
        assembled
    }

    /// The transitions without those whose plan has two values: nothing moves by such a plan.
    fn agreed_transitions(&self) -> Vec<PlacementTransition> {
        let mut transitions = self.materialized_transitions();
        for path in self.conflicts.keys() {
            if let Some((transition_id, TransitionPart::Plan)) = transition_part(path) {
                transitions.retain(|transition| transition.plan.transition_id != transition_id);
            }
        }
        transitions
    }

    /// Where the history of each server ends that gave a bucket away and said so, also after its
    /// transition was released. Who is missing holds the bucket again, or never named a number.
    pub fn drain_limits(&self) -> Vec<(PlacementRef, BTreeMap<NodeId, DrainLimit>)> {
        let transitions = self.agreed_transitions();
        let buckets: BTreeSet<_> = (transitions.iter())
            .flat_map(|transition| {
                let strategy_id = transition.plan.strategy_id;
                (transition.plan.buckets.iter()).map(move |plan| (strategy_id, plan.bucket))
            })
            .collect();
        let mut limits = Vec::new();
        for (strategy_id, shard) in buckets {
            let (mut epoch, mut left) = (1, BTreeMap::new());
            for (plan, transition) in bucket_chain(&transitions, strategy_id, shard) {
                // Only the moves that made the current holders count, as for the activation.
                if plan.predecessor_epoch != epoch || transition.completion(shard).is_none() {
                    continue;
                }
                epoch += 1;
                for holder in plan.old_holders.iter().chain(&plan.target_holders) {
                    left.remove(holder);
                }
                let departing = transition.departing_holders(shard).into_iter();
                left.extend(departing.filter_map(|holder| {
                    let id = &transition.plan.transition_id;
                    let path = transition_drain_path(id, shard, &holder);
                    let report = self.user_subject_ids.get(&path)?.value.as_deref()?;
                    // Releases before this one stored no number, so nothing may end there.
                    let limit = postcard::from_bytes(&hex::decode(report).ok()?).ok()?;
                    Some((holder, limit))
                }));
            }
            if !left.is_empty() {
                limits.push((PlacementRef { strategy_id, shard }, left));
            }
        }
        limits
    }

    /// Completion time of a bucket: the newest carried event timestamp among
    /// its proofs. Carried data, so every replica derives the same instant
    /// without consulting a local clock.
    fn proof_timestamp(&self, transition: &PlacementTransition, bucket: u32) -> u64 {
        transition
            .plan
            .bucket_plan(bucket)
            .into_iter()
            .flat_map(|plan| plan.target_holders.iter())
            .map(|holder| transition_proof_path(&transition.plan.transition_id, bucket, holder))
            .filter_map(|path| self.path_timestamp(&path))
            .max()
            .unwrap_or_default()
    }

    /// Newest event timestamp recorded for a path, across its version dot and
    /// any equivalent-value dots.
    fn path_timestamp(&self, path: &str) -> Option<u64> {
        let version = self
            .user_subject_ids
            .get(path)
            .map(|version| version.dot.event_id.timestamp_ms());
        let equivalent = self
            .equivalent_value_dots
            .get(path)
            .and_then(|dots| dots.iter().map(|dot| dot.event_id.timestamp_ms()).max());
        version.max(equivalent).or(equivalent)
    }

    pub fn materialized_band_pools(&self) -> BTreeMap<Ulid, BandPool> {
        if !matches!(&self.target, AdminDocumentTarget::RealmConfig { .. }) {
            return BTreeMap::new();
        }

        self.user_subject_ids
            .iter()
            .filter_map(|(path, version)| {
                let pool_id = band_pool_id(path)?;
                let pool = version.value.as_deref().and_then(parse_band_pool)?;

                (pool.pool_id == pool_id).then_some((pool_id, pool))
            })
            .collect()
    }
}

impl AdminDocumentState {
    pub(super) fn apply_placement_binding(
        &mut self,
        event: &AdminDocumentEvent,
        binding: &PlacementBinding,
    ) {
        self.apply_immutable_value(
            event,
            placement_binding_path(binding.handle),
            placement_binding_value(binding),
        );
    }

    pub(super) fn apply_handle_range(&mut self, event: &AdminDocumentEvent, range: &HandleRange) {
        // Like bindings, divergent values for one id fail closed. Distinct-id
        // overlap is derived later by `HandleRangeDirectory::from_ranges`.
        self.apply_immutable_value(
            event,
            handle_range_path(range.range_id),
            handle_range_value(range),
        );
    }

    pub(super) fn apply_band_pool(&mut self, event: &AdminDocumentEvent, pool: &BandPool) {
        self.apply_immutable_value(event, band_pool_path(pool.pool_id), band_pool_value(pool));
    }

    /// Retries by one actor are not divergence: the holder may report a moved frontier or re-signed proof.
    /// The earliest event wins deterministically, preventing retries from stranding a bucket.
    pub(super) fn apply_transition_report(
        &mut self,
        event: &AdminDocumentEvent,
        path: String,
        value: String,
    ) {
        let dot = event.dot();
        if let Some(current) = self.user_subject_ids.get(&path)
            && current.dot <= dot
        {
            return;
        }
        self.user_subject_ids.insert(
            path,
            AdminAttributeVersion {
                value: Some(value),
                dot,
            },
        );
    }
}

pub fn placement_node_path(node_id: &NodeId) -> String {
    format!("realm_config.placement.nodes.{node_id}")
}

pub(super) const PLACEMENT_STRATEGY_PREFIX: &str = "realm_config.placement.strategies.";

pub fn placement_strategy_path(strategy_id: &Ulid) -> String {
    format!("{PLACEMENT_STRATEGY_PREFIX}{strategy_id}")
}

pub fn strategy_binding_path(scope: &BindingScope) -> String {
    format!(
        "realm_config.placement.bindings.{}",
        binding_scope_key(scope)
    )
}

pub fn placement_override_path(subject: &[u8]) -> String {
    format!("realm_config.placement.overrides.{}", hex::encode(subject))
}

pub fn placement_binding_path(handle: PlacementHandle) -> String {
    format!("realm_config.placement.placement_bindings.{}", handle.get())
}

pub fn candidate_map_path(epoch: u64) -> String {
    format!("realm_config.placement.candidate_maps.{epoch}")
}

/// One path per strategy: the map epoch its buckets were activated at. The
/// per-bucket activation is derived from it plus the reduced transitions.
pub fn activation_path(strategy_id: &Ulid) -> String {
    format!("realm_config.placement.activations.{strategy_id}")
}

pub fn transition_path(transition_id: &Ulid) -> String {
    format!("realm_config.placement.transitions.{transition_id}")
}

pub fn transition_abort_path(transition_id: &Ulid) -> String {
    format!("{}.aborted", transition_path(transition_id))
}

pub fn transition_barrier_path(transition_id: &Ulid, bucket: u32, node_id: &NodeId) -> String {
    format!(
        "{}.barriers.{bucket}.{node_id}",
        transition_path(transition_id)
    )
}

pub fn transition_proof_path(transition_id: &Ulid, bucket: u32, node_id: &NodeId) -> String {
    format!(
        "{}.proofs.{bucket}.{node_id}",
        transition_path(transition_id)
    )
}

pub fn transition_force_path(transition_id: &Ulid, bucket: u32) -> String {
    format!("{}.forced.{bucket}", transition_path(transition_id))
}

pub fn transition_stall_path(transition_id: &Ulid, bucket: u32, node_id: &NodeId) -> String {
    format!(
        "{}.stalls.{bucket}.{node_id}",
        transition_path(transition_id)
    )
}

pub fn transition_drain_path(transition_id: &Ulid, bucket: u32, node_id: &NodeId) -> String {
    format!(
        "{}.drained.{bucket}.{node_id}",
        transition_path(transition_id)
    )
}

pub fn handle_range_path(range_id: Ulid) -> String {
    format!("realm_config.placement.handle_ranges.{range_id}")
}

pub fn band_pool_path(pool_id: Ulid) -> String {
    format!("realm_config.placement.band_pools.{pool_id}")
}

pub(super) fn candidate_map_value(map: &CandidatePlacementMap) -> String {
    serde_json::to_string(map).expect("admin document candidate map serializes")
}

pub(super) fn transition_plan_value(plan: &TransitionPlan) -> String {
    serde_json::to_string(plan).expect("admin document transition plan serializes")
}

/// The strategy the proof was signed for rides with it, so materialization can
/// reject a proof aimed at a different strategy than the plan names.
pub(super) fn transition_proof_value(strategy_id: &Ulid, proof: &CompletionProof) -> String {
    serde_json::to_string(&(strategy_id, proof)).expect("admin document proof serializes")
}

fn decode_candidate_map(value: &str) -> Option<CandidatePlacementMap> {
    serde_json::from_str(value).ok()
}

fn decode_transition_plan(value: &str) -> Option<TransitionPlan> {
    serde_json::from_str(value).ok()
}

fn decode_transition_proof(value: &str) -> Option<(Ulid, CompletionProof)> {
    serde_json::from_str(value).ok()
}

fn handle_range_value(range: &HandleRange) -> String {
    // A handle range carries no provenance to normalize away: the whole record
    // (id, owner, bounds) is the identity compared for same-key divergence.
    serde_json::to_string(range).expect("admin document handle range serializes")
}

fn band_pool_value(pool: &BandPool) -> String {
    // The whole record (id, lineage, owner, bounds) is the identity compared
    // for same-key divergence.
    serde_json::to_string(pool).expect("admin document band pool serializes")
}

pub fn parse_placement_node(path: &str) -> Option<NodeId> {
    let node_id = path.strip_prefix("realm_config.placement.nodes.")?;
    NodeId::from_str(node_id).ok()
}

pub fn parse_placement_strategy(path: &str) -> Option<Ulid> {
    let strategy_id = path.strip_prefix(PLACEMENT_STRATEGY_PREFIX)?;
    Ulid::from_string(strategy_id).ok()
}

pub fn parse_strategy_scope(path: &str) -> Option<&str> {
    path.strip_prefix("realm_config.placement.bindings.")
}

pub fn parse_override_subject(path: &str) -> Option<&str> {
    path.strip_prefix("realm_config.placement.overrides.")
}

pub fn placement_binding_handle(path: &str) -> Option<PlacementHandle> {
    let handle = path.strip_prefix("realm_config.placement.placement_bindings.")?;
    PlacementHandle::new(handle.parse().ok()?).ok()
}

pub fn band_pool_id(path: &str) -> Option<Ulid> {
    let pool_id = path.strip_prefix("realm_config.placement.band_pools.")?;
    Ulid::from_string(pool_id).ok()
}

pub fn handle_range_id(path: &str) -> Option<Ulid> {
    let range_id = path.strip_prefix("realm_config.placement.handle_ranges.")?;
    Ulid::from_string(range_id).ok()
}

fn candidate_map_epoch(path: &str) -> Option<u64> {
    path.strip_prefix("realm_config.placement.candidate_maps.")?
        .parse()
        .ok()
}

fn activation_strategy(path: &str) -> Option<Ulid> {
    let strategy_id = path.strip_prefix("realm_config.placement.activations.")?;
    Ulid::from_string(strategy_id).ok()
}

/// Which part of a transition record a reducer path addresses.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TransitionPart {
    Plan,
    Aborted,
    Barrier(u32, NodeId),
    Proof(u32, NodeId),
    Forced(u32),
    Stall(u32, NodeId),
    Drain(u32, NodeId),
}

/// Whether `path` holds a report of one node on a transition, of which only the first one counts.
pub(super) fn is_report(path: &str) -> bool {
    use TransitionPart::{Barrier, Drain, Forced, Proof, Stall};
    let part = transition_part(path).map(|(_, part)| part);
    matches!(
        part,
        Some(Barrier(..) | Proof(..) | Forced(..) | Stall(..) | Drain(..))
    )
}

fn transition_part(path: &str) -> Option<(Ulid, TransitionPart)> {
    let rest = path.strip_prefix("realm_config.placement.transitions.")?;
    let mut parts = rest.split('.');
    let transition_id = Ulid::from_string(parts.next()?).ok()?;
    let part = match (parts.next(), parts.next(), parts.next()) {
        (None, _, _) => TransitionPart::Plan,
        (Some("aborted"), None, None) => TransitionPart::Aborted,
        (Some("forced"), Some(bucket), None) => TransitionPart::Forced(bucket.parse().ok()?),
        (Some("barriers"), Some(bucket), Some(node)) => {
            TransitionPart::Barrier(bucket.parse().ok()?, NodeId::from_str(node).ok()?)
        }
        (Some("proofs"), Some(bucket), Some(node)) => {
            TransitionPart::Proof(bucket.parse().ok()?, NodeId::from_str(node).ok()?)
        }
        (Some("stalls"), Some(bucket), Some(node)) => {
            TransitionPart::Stall(bucket.parse().ok()?, NodeId::from_str(node).ok()?)
        }
        (Some("drained"), Some(bucket), Some(node)) => {
            TransitionPart::Drain(bucket.parse().ok()?, NodeId::from_str(node).ok()?)
        }
        _ => return None,
    };
    parts.next().is_none().then_some((transition_id, part))
}

fn decode_placement_entry(value: &str) -> Option<NodePlacementEntry> {
    serde_json::from_str(value).ok()
}

pub(super) fn decode_placement_strategy(value: &str) -> Option<PlacementStrategy> {
    serde_json::from_str(value).ok()
}

fn decode_strategy_binding(value: &str) -> Option<StrategyBinding> {
    serde_json::from_str(value).ok()
}

fn decode_placement_override(value: &str) -> Option<PlacementOverride> {
    serde_json::from_str(value).ok()
}

fn parse_placement_binding(value: &str) -> Option<PlacementBinding> {
    serde_json::from_str(value).ok()
}

fn parse_handle_range(value: &str) -> Option<HandleRange> {
    serde_json::from_str(value).ok()
}

fn parse_band_pool(value: &str) -> Option<BandPool> {
    serde_json::from_str(value).ok()
}
