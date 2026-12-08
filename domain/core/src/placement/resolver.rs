//! Builds the placement view and resolves bucket holders with the weighted rendezvous ranking.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashSet};

use crate::document::DocumentTarget;
use crate::id::NodeId;
use crate::structs::identity::realm::{ClassStrategyError, RealmConfigDocument, RealmId};
use crate::structs::placement::record::{
    AffinityEffect, BindingScope, DocumentClass, LabelMatch, PlacementOverride, PlacementStrategy,
};
use crate::structs::placement::transition::{CandidateMapNode, CandidatePlacementMap};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::types::GroupId;

use crate::placement::selector::{ROLE_LOCATION, ROLE_NODE, rank_weighted};

/// The selector's node record. Identical to the serialized form a candidate
/// map freezes, so pinning a view is a clone rather than a conversion.
pub type ResolvedNode = CandidateMapNode;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementView {
    pub nodes: Vec<ResolvedNode>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlacementResolutionContext<'a> {
    pub group_id: Option<GroupId>,
    pub metadata_path: Option<&'a str>,
}

/// Assembles one [`ResolvedNode`] per configured node with a parseable id.
/// Placement fields come from the matching `placement_map` entry (unmapped nodes
/// use defaults); labels come from that entry, never eventually-consistent `NodeInfo`.
pub fn build_view(config: &RealmConfigDocument) -> PlacementView {
    PlacementView {
        nodes: config.candidate_nodes(),
    }
}

/// The frozen selection view of a published candidate map. Pinning resolves
/// over this instead of the live config, so a config edit moves no holder.
pub fn view_from_map(map: &CandidatePlacementMap) -> PlacementView {
    PlacementView {
        nodes: map.nodes.clone(),
    }
}

/// Resolves holders for `subject` in rank order (downstream retry order).
/// Available pinned nodes lead (bypassing affinity filters), then the weighted
/// two-level walk fills up to `strategy.replica_count`; `None` takes every node.
pub fn resolve_holders(
    view: &PlacementView,
    strategy: &PlacementStrategy,
    subject: &[u8],
    override_: Option<&PlacementOverride>,
) -> Vec<NodeId> {
    let target = strategy.replica_count.map(|count| count as usize);
    let reached = |holders: &[NodeId]| target.is_some_and(|target| holders.len() >= target);

    let excluded: HashSet<NodeId> = override_
        .map(|over| over.excluded.iter().copied().collect())
        .unwrap_or_default();

    let mut result: Vec<NodeId> = Vec::new();
    let mut used_nodes: HashSet<NodeId> = HashSet::new();
    let mut seen_locations: HashSet<String> = HashSet::new();

    if let Some(over) = override_ {
        for pin in &over.pinned {
            if reached(&result) {
                return result;
            }
            if used_nodes.contains(pin) {
                continue;
            }
            // Exclusion wins over a pin: a node listed in both is never selected.
            if excluded.contains(pin) {
                continue;
            }
            let Some(node) = view.nodes.iter().find(|node| node.node_id == *pin) else {
                continue;
            };
            if !node.kind.is_sync_eligible() || !is_available(node, strategy) {
                continue;
            }
            result.push(*pin);
            used_nodes.insert(*pin);
            seen_locations.insert(node.location.clone());
        }
    }

    let ranked = ranked_locations(view, strategy, subject);
    'outer: for location in &ranked {
        if reached(&result) {
            break;
        }
        if location.w_loc == 0 {
            continue;
        }
        if strategy.distinct_locations && seen_locations.contains(location.name) {
            continue;
        }
        for node_index in ranked_nodes(view, &location.members, strategy, subject) {
            let node = &view.nodes[node_index];
            if used_nodes.contains(&node.node_id) {
                continue;
            }
            if !is_eligible(node, strategy, &excluded) {
                continue;
            }
            result.push(node.node_id);
            used_nodes.insert(node.node_id);
            seen_locations.insert(node.location.clone());
            if reached(&result) {
                break 'outer;
            }
            if strategy.distinct_locations {
                continue 'outer;
            }
        }
    }
    result
}

/// Resolves the placement strategy and any subject override for `target`.
/// Precedence: override > longest metadata path prefix > group > class > realm >
/// `default_strategy_id`, then the first strategy; `None` if a ref is dangling.
pub fn strategy_for_target<'a>(
    config: &'a RealmConfigDocument,
    target: &DocumentTarget,
    context: PlacementResolutionContext<'_>,
) -> Option<(&'a PlacementStrategy, Option<&'a PlacementOverride>)> {
    let subject = subject_bytes(target);
    let override_ = config
        .placement_overrides
        .iter()
        .find(|over| over.subject == subject);

    let strategy = match resolve_strategy(config, target, context, override_) {
        Ok(Some(strategy)) => strategy,
        Ok(None) => config.strategies.first()?,
        Err(_) => return None,
    };
    Some((strategy, override_))
}

/// Resolves a class binding without subject, path, or group precedence.
pub(super) fn strategy_for_class(
    config: &RealmConfigDocument,
    class: DocumentClass,
) -> Option<&PlacementStrategy> {
    let strategy = match resolve_class_strategy(config, class) {
        Ok(Some(strategy)) => strategy,
        Ok(None) => config.strategies.first()?,
        Err(_) => return None,
    };
    Some(strategy)
}

/// Coarse document class used for class-scoped strategy bindings.
pub fn document_class(target: &DocumentTarget) -> DocumentClass {
    match target {
        DocumentTarget::Group { .. } | DocumentTarget::GroupAuthorization { .. } => {
            DocumentClass::Group
        }
        DocumentTarget::User { .. } => DocumentClass::User,
        DocumentTarget::MetadataRegistry { .. } => DocumentClass::MetadataRegistry,
        DocumentTarget::MetadataCreateEvent { .. }
        | DocumentTarget::GitRecord { .. }
        | DocumentTarget::GitPack { .. }
        | DocumentTarget::MetadataDocumentLifecycle { .. }
        | DocumentTarget::MetadataGraphLifecycle { .. }
        | DocumentTarget::PersistentIdMapping { .. }
        | DocumentTarget::RepositoryLink { .. } => DocumentClass::Metadata,
        DocumentTarget::PlacementPolicy { .. } => DocumentClass::PlacementPolicy,
        DocumentTarget::VaultRevision { .. } | DocumentTarget::UserKey { .. } => {
            DocumentClass::UserVault
        }
        DocumentTarget::RealmAuthorization { .. }
        | DocumentTarget::RealmConfig { .. }
        | DocumentTarget::NodeUsage { .. }
        | DocumentTarget::WatchInterest { .. }
        | DocumentTarget::WatchSubscription { .. }
        | DocumentTarget::EmailPreference { .. }
        | DocumentTarget::WebhookSubscription { .. }
        | DocumentTarget::OwnerSecret { .. }
        | DocumentTarget::NodeInfo { .. } => DocumentClass::Admin,
    }
}

/// Canonical grouping subject: all per-document metadata variants of one
/// document collapse to its document id; realm-shared targets fall back to
/// their storage key.
pub fn subject_bytes(target: &DocumentTarget) -> Vec<u8> {
    match target {
        DocumentTarget::Group { group_id } | DocumentTarget::GroupAuthorization { group_id } => {
            group_id.to_bytes().to_vec()
        }
        // Every record of one user shares the user's shard, so one holder set serves them all.
        DocumentTarget::User { user_id }
        | DocumentTarget::VaultRevision { user_id, .. }
        | DocumentTarget::UserKey { user_id, .. } => user_id.to_bytes(),
        DocumentTarget::MetadataRegistry { document_id, .. }
        | DocumentTarget::MetadataCreateEvent { document_id, .. }
        | DocumentTarget::GitRecord { document_id, .. }
        | DocumentTarget::GitPack { document_id, .. }
        | DocumentTarget::MetadataDocumentLifecycle { document_id }
        | DocumentTarget::PersistentIdMapping { document_id }
        | DocumentTarget::RepositoryLink { document_id, .. } => document_id.to_bytes().to_vec(),
        DocumentTarget::MetadataGraphLifecycle { graph_iri } => graph_iri.as_bytes().to_vec(),
        // The policy id alone; the document's holders are unrelated to the
        // subjects its selectors allow.
        DocumentTarget::PlacementPolicy { policy_id } => policy_id.to_bytes().to_vec(),
        _ => target.storage_key().as_ref().to_vec(),
    }
}

/// Canonical bucket-choice subject for a Meta Resource (spec 6.3.6): bytes of
/// `(realm_id, group_id, normalized_canonical_path)`, known before the id exists
/// so bucket choice is never circular. Fixed-width prefix keeps paths unambiguous.
pub fn meta_bucket_subject(realm_id: RealmId, group_id: GroupId, normalized_path: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(32 + 16 + normalized_path.len());
    bytes.extend_from_slice(realm_id.as_bytes());
    bytes.extend_from_slice(&group_id.to_bytes());
    bytes.extend_from_slice(normalized_path.as_bytes());
    bytes
}

struct RankedLocation<'a> {
    name: &'a str,
    w_loc: u64,
    members: Vec<usize>,
}

fn ranked_locations<'a>(
    view: &'a PlacementView,
    strategy: &PlacementStrategy,
    subject: &[u8],
) -> Vec<RankedLocation<'a>> {
    let mut groups: BTreeMap<&'a str, (u64, Vec<usize>)> = BTreeMap::new();
    for (index, node) in view.nodes.iter().enumerate() {
        let slot = groups
            .entry(node.location.as_str())
            .or_insert((0, Vec::new()));
        // Availability status and subject-level exclusions deliberately do not
        // affect W_loc, preserving location order when a candidate is rejected.
        if node.kind.is_sync_eligible() && passes_filters(node, strategy) {
            slot.0 = slot.0.saturating_add(effective_weight(node, strategy));
        }
        slot.1.push(index);
    }

    let locations: Vec<RankedLocation<'a>> = groups
        .into_iter()
        .map(|(name, (w_loc, members))| RankedLocation {
            name,
            w_loc,
            members,
        })
        .collect();
    let candidates: Vec<(&[u8], u64)> = locations
        .iter()
        .map(|location| (location.name.as_bytes(), location.w_loc))
        .collect();
    let order = rank_weighted(ROLE_LOCATION, subject, &candidates);

    let mut slots: Vec<Option<RankedLocation<'a>>> = locations.into_iter().map(Some).collect();
    order
        .into_iter()
        .map(|position| slots[position].take().expect("rank is a permutation"))
        .collect()
}

fn ranked_nodes(
    view: &PlacementView,
    members: &[usize],
    strategy: &PlacementStrategy,
    subject: &[u8],
) -> Vec<usize> {
    let candidates: Vec<([u8; 32], u64)> = members
        .iter()
        .map(|&index| {
            let node = &view.nodes[index];
            (*node.node_id.as_bytes(), effective_weight(node, strategy))
        })
        .collect();
    rank_weighted(ROLE_NODE, subject, &candidates)
        .into_iter()
        .map(|position| members[position])
        .collect()
}

fn is_eligible(
    node: &ResolvedNode,
    strategy: &PlacementStrategy,
    excluded: &HashSet<NodeId>,
) -> bool {
    node.kind.is_sync_eligible()
        && is_available(node, strategy)
        && !excluded.contains(&node.node_id)
        && passes_filters(node, strategy)
}

fn is_available(node: &ResolvedNode, strategy: &PlacementStrategy) -> bool {
    !node.full && !node.draining && effective_weight(node, strategy) > 0
}

fn passes_filters(node: &ResolvedNode, strategy: &PlacementStrategy) -> bool {
    strategy.affinity.iter().all(|rule| match rule.effect {
        AffinityEffect::Filter => label_matches(&node.labels, &rule.matcher),
        AffinityEffect::Multiply { .. } => true,
    })
}

fn effective_weight(node: &ResolvedNode, strategy: &PlacementStrategy) -> u64 {
    let mut weight = u64::from(node.weight);
    for rule in &strategy.affinity {
        if let AffinityEffect::Multiply { permille } = rule.effect
            && label_matches(&node.labels, &rule.matcher)
        {
            weight = weight.saturating_mul(u64::from(permille)) / 1000;
        }
    }
    weight
}

fn label_matches(labels: &BTreeMap<String, String>, matcher: &LabelMatch) -> bool {
    labels
        .get(&matcher.key)
        .is_some_and(|value| value == &matcher.value)
}

fn group_id_of(target: &DocumentTarget) -> Option<GroupId> {
    match target {
        DocumentTarget::Group { group_id }
        | DocumentTarget::GroupAuthorization { group_id }
        | DocumentTarget::MetadataRegistry { group_id, .. } => Some(*group_id),
        _ => None,
    }
}

fn resolve_strategy<'a>(
    config: &'a RealmConfigDocument,
    target: &DocumentTarget,
    context: PlacementResolutionContext<'_>,
    override_: Option<&PlacementOverride>,
) -> Result<Option<&'a PlacementStrategy>, ()> {
    if let Some(id) = override_.and_then(|over| over.strategy_id) {
        return config.strategy(&id).map(Some).ok_or(());
    }

    let class = document_class(target);
    if matches!(
        class,
        DocumentClass::Metadata | DocumentClass::MetadataRegistry
    ) && let Some(path) = context.metadata_path
    {
        let path = MetadataRegistryRecord::normalize_document_path(path);
        let best = config
            .strategy_bindings
            .iter()
            .filter_map(|binding| match &binding.scope {
                BindingScope::MetadataPathPrefix(prefix) => {
                    path_prefix_match(&path, prefix).map(|len| (len, binding))
                }
                _ => None,
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, binding)| binding);
        if let Some(binding) = best {
            return config.strategy(&binding.strategy_id).map(Some).ok_or(());
        }
    }

    if let Some(group_id) = context.group_id.or_else(|| group_id_of(target))
        && let Some(strategy) = binding_strategy(config, &BindingScope::Group(group_id))?
    {
        return Ok(Some(strategy));
    }
    if let Some(strategy) = binding_strategy(config, &BindingScope::Class(class))? {
        return Ok(Some(strategy));
    }
    if let Some(strategy) = binding_strategy(config, &BindingScope::Realm)? {
        return Ok(Some(strategy));
    }
    if let Some(id) = config.default_strategy_id {
        return config.strategy(&id).map(Some).ok_or(());
    }
    Ok(None)
}

fn resolve_class_strategy(
    config: &RealmConfigDocument,
    class: DocumentClass,
) -> Result<Option<&PlacementStrategy>, ClassStrategyError> {
    // One implementation, so an adapter deriving a class bucket without this
    // resolver cannot disagree with it.
    config.class_strategy(class)
}

/// Length of the normalized prefix when it equals `normalized_path` or is one of
/// its `/`-boundary ancestors; `None` otherwise.
pub fn path_prefix_match(normalized_path: &str, prefix: &str) -> Option<usize> {
    let prefix = MetadataRegistryRecord::normalize_document_path(prefix);
    if prefix.is_empty()
        || normalized_path == prefix
        || normalized_path
            .strip_prefix(prefix.as_str())
            .is_some_and(|suffix| suffix.starts_with('/'))
    {
        Some(prefix.len())
    } else {
        None
    }
}

fn binding_strategy<'a>(
    config: &'a RealmConfigDocument,
    scope: &BindingScope,
) -> Result<Option<&'a PlacementStrategy>, ()> {
    config
        .strategy_bindings
        .iter()
        .find(|binding| &binding.scope == scope)
        .map(|binding| config.strategy(&binding.strategy_id).ok_or(()))
        .transpose()
}

#[cfg(test)]
#[path = "resolver_tests.rs"]
mod pure_tests;
