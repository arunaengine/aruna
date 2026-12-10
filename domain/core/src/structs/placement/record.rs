//! Defines placement records: node entries, strategies, bindings, band pools and handle ranges.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::id::NodeId;
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::handle_allocation::HandleRangeDirectory;
use crate::structured_id::PlacementHandle;
use crate::types::GroupId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;
use ulid::Ulid;

pub const DEFAULT_LOCATION: &str = "default";
pub const DEFAULT_NODE_WEIGHT: u32 = 100;
/// Default per-strategy shard fan-out. Power of two so `shard_for_subject`
/// can mask with `shard_count - 1`.
pub const DEFAULT_SHARD_COUNT: u32 = 64;
/// Maximum shard fan-out, fixed to the structured-id bucket capacity.
pub const MAX_SHARD_COUNT: u32 = crate::structured_id::MAX_BUCKET_COUNT as u32;
/// Upper bound for a configurable node weight; onboarding/config inputs clamp
/// present values into `1..=MAX_NODE_WEIGHT`.
pub const MAX_NODE_WEIGHT: u32 = 10_000;
/// Maximum accepted placement location length (bytes, after trim).
pub const MAX_LOCATION_LEN: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NodeInputError {
    #[error("placement location must be at most {MAX_LOCATION_LEN} characters")]
    LocationTooLong,
}

/// Normalizes onboarding/config-sourced placement inputs: trims the location (empty-after-trim ⇒
/// unset), rejects locations longer than [`MAX_LOCATION_LEN`], clamps a present weight into
/// `1..=MAX_NODE_WEIGHT`, and defaults an absent weight to [`DEFAULT_NODE_WEIGHT`].
pub fn normalize_placement_input(
    location: Option<&str>,
    weight: Option<u32>,
) -> Result<(String, u32), NodeInputError> {
    let location = match location {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.len() > MAX_LOCATION_LEN {
                return Err(NodeInputError::LocationTooLong);
            }
            trimmed.to_string()
        }
        None => String::new(),
    };
    let weight = weight
        .map(|weight| weight.clamp(1, MAX_NODE_WEIGHT))
        .unwrap_or(DEFAULT_NODE_WEIGHT);
    Ok((location, weight))
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct NodePlacementEntry {
    pub node_id: NodeId,
    /// Empty string ⇒ [`DEFAULT_LOCATION`].
    pub location: String,
    /// Weight 0 ⇒ the node is never selected.
    pub weight: u32,
    pub full: bool,
    pub draining: bool,
    pub labels: BTreeMap<String, String>,
}

impl NodePlacementEntry {
    pub fn effective_location(&self) -> &str {
        if self.location.is_empty() {
            DEFAULT_LOCATION
        } else {
            &self.location
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct PlacementStrategy {
    pub strategy_id: Ulid,
    pub name: String,
    /// `None` ⇒ all sync-eligible nodes.
    pub replica_count: Option<u32>,
    pub distinct_locations: bool,
    pub affinity: Vec<AffinityRule>,
    /// Number of sync shards subjects hash into. Power of two so the topic
    /// derivation is a pure mask; validated on upsert.
    pub shard_count: u32,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct AffinityRule {
    pub matcher: LabelMatch,
    pub effect: AffinityEffect,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct LabelMatch {
    pub key: String,
    pub value: String,
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum AffinityEffect {
    Filter,
    Multiply { permille: u32 },
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct PlacementOverride {
    pub subject: Vec<u8>,
    pub pinned: Vec<NodeId>,
    pub excluded: Vec<NodeId>,
    pub strategy_id: Option<Ulid>,
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DocumentClass {
    Admin,
    Group,
    User,
    Metadata,
    MetadataRegistry,
    JobControl,
    PlacementPolicy,
    UserVault,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum BindingScope {
    Realm,
    Group(GroupId),
    Class(DocumentClass),
    MetadataPathPrefix(String),
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct StrategyBinding {
    pub scope: BindingScope,
    pub strategy_id: Ulid,
}

/// Byte length of a shard override subject: strategy id (16) plus shard (4).
/// Longer subjects address documents and never pin holders.
pub const SHARD_SUBJECT_LEN: usize = 20;

/// Fixed zero slot every key and topic derivation that once carried a
/// placement epoch keeps writing, so those byte layouts stay stable now that
/// placement identity is epoch-free.
pub const PLACEMENT_EPOCH_PAD: [u8; 8] = [0; 8];

/// Durable placement identity: the bucket a record lives in. Holder sets move
/// through activation records, never through this reference, so a rebalance
/// never re-keys a stored row or forks a topic.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct PlacementRef {
    pub strategy_id: Ulid,
    pub shard: u32,
}

impl PlacementRef {
    /// Zero-valued reference used when no strategy governs a change yet (early
    /// bootstrap / generic re-announce). The single named fallback so no
    /// ad-hoc `PlacementRef` literals scatter across producers.
    pub const NIL: PlacementRef = PlacementRef {
        strategy_id: Ulid::nil(),
        shard: 0,
    };
}

/// Shard a subject hashes into for `shard_count` shards. Blake3 of a domain tag concatenated with the
/// subject, masked into `0..shard_count`. All records of one logical document share a subject (see
/// `subject_bytes`) and so land in one shard.
pub fn shard_for_subject(subject: &[u8], shard_count: u32) -> u32 {
    debug_assert!(shard_count.is_power_of_two());
    let mut input = b"aruna-shard-v1".to_vec();
    input.extend_from_slice(subject);
    let hash = blake3::hash(&input);
    let mut head = [0u8; 4];
    head.copy_from_slice(&hash.as_bytes()[..4]);
    u32::from_be_bytes(head) & (shard_count - 1)
}

/// Type-safe `scope_kind`/`scope_id` pair for a binding (spec 6.3.4).
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PlacementScope {
    Realm(RealmId),
    Group(GroupId),
}

/// Immutable handle identity used for conflict and alias detection.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BindingTuple {
    pub scope: PlacementScope,
    pub document_class: DocumentClass,
    pub strategy_id: Ulid,
}

/// Immutable handle-to-placement tuple plus allocation provenance.
/// Buckets and holder ids are intentionally absent.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct PlacementBinding {
    pub handle: PlacementHandle,
    pub scope: PlacementScope,
    pub document_class: DocumentClass,
    pub strategy_id: Ulid,
    pub allocator_range_id: Option<Ulid>,
    pub allocated_by: Option<NodeId>,
    pub allocated_at_ms: Option<u64>,
}

impl PlacementBinding {
    /// The identity tuple used for conflict/alias detection; allocation
    /// provenance is deliberately excluded.
    pub fn tuple(&self) -> BindingTuple {
        BindingTuple {
            scope: self.scope,
            document_class: self.document_class,
            strategy_id: self.strategy_id,
        }
    }

    pub fn has_valid_provenance(&self, ranges: &HandleRangeDirectory) -> bool {
        let reserved = matches!(
            (self.handle.get(), self.document_class, self.scope),
            (
                METADATA_HANDLE,
                DocumentClass::Metadata,
                PlacementScope::Realm(_)
            )
        ) && self.allocator_range_id.is_none()
            && self.allocated_by.is_none()
            && self.allocated_at_ms.is_none();
        if reserved {
            return true;
        }
        match (self.allocator_range_id, self.allocated_by) {
            (Some(range_id), Some(owner)) if self.allocated_at_ms.is_some() => ranges
                .owned_range(&range_id, &owner)
                .is_some_and(|range| range.contains(self.handle.get())),
            _ => false,
        }
    }
}

/// First nonzero handle; the reserved class bindings start here.
pub const FIRST_HANDLE: u32 = 1;
/// Realm-scoped default class binding for metadata documents.
pub const METADATA_HANDLE: u32 = FIRST_HANDLE;
/// First handle a bootstrap assignment may use; the low band below it is reserved for
/// the realm-scoped default class bindings above.
pub const FIRST_GRANTABLE_HANDLE: u32 = 3;
/// Exclusive upper bound of the 20-bit handle space (one past the highest
/// allocatable handle).
pub const HANDLE_SPACE_END: u32 = crate::structured_id::MAX_PLACEMENT_HANDLE + 1;
/// Handles per bootstrap-assigned node band.
pub const HANDLE_RANGE_SIZE: u32 = 1024;

/// Disjoint node bands in the assignable handle space.
pub const HANDLE_BANDS: u32 = (HANDLE_SPACE_END - FIRST_GRANTABLE_HANDLE) / HANDLE_RANGE_SIZE;

/// First handle of the band with index `band`.
pub fn band_start(band: u32) -> u32 {
    FIRST_GRANTABLE_HANDLE + band * HANDLE_RANGE_SIZE
}

/// A coordinator's delegated slice of the band space, forming a causal
/// delegation tree (root has no parent; every child is carved by its `issuer`
/// from a `parent` it owns). Precedence is by lineage, never `pool_id` order.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BandPool {
    pub pool_id: Ulid,
    /// The pool this slice was carved from; `None` for the realm-creation root.
    pub parent: Option<Ulid>,
    /// The coordinator that carved this pool (must own `parent`).
    pub issuer: NodeId,
    /// The coordinator that may grant node bands from this pool.
    pub owner: NodeId,
    /// Inclusive lower bound.
    pub start: u32,
    /// Exclusive upper bound.
    pub end: u32,
}

impl BandPool {
    /// A pool is well-formed when it excludes reserved handles.
    pub fn is_well_formed(&self) -> bool {
        self.start >= FIRST_GRANTABLE_HANDLE
            && self.start < self.end
            && self.end <= HANDLE_SPACE_END
    }

    /// True when `[other.start, other.end)` lies within this pool's span.
    pub fn contains_span(&self, other: &BandPool) -> bool {
        self.start <= other.start && other.end <= self.end
    }

    fn covers_band(&self, band_start: u32) -> bool {
        self.start <= band_start && band_start + HANDLE_RANGE_SIZE <= self.end
    }
}

/// Lineage validity: a root is self-issued; a child's issuer must own its valid
/// parent and its span must be a subset. Cycles and malformed pools are invalid.
pub fn pool_is_valid(pools: &[BandPool], pool: &BandPool) -> bool {
    if pools
        .iter()
        .filter(|candidate| candidate.pool_id == pool.pool_id)
        .count()
        != 1
    {
        return false;
    }
    valid_with_guard(pools, pool, &mut Vec::new())
}

/// Handle spans `owner` may grant bands from, resolved by lineage. A band
/// belongs to the deepest valid pool covering it; unrelated overlap fails closed.
pub fn coordinator_spans(pools: &[BandPool], owner: &NodeId) -> Vec<(u32, u32)> {
    let valid: Vec<(BandPool, Vec<Ulid>)> = pools
        .iter()
        .filter(|pool| pool_is_valid(pools, pool))
        .map(|pool| (*pool, ancestor_ids(pools, pool)))
        .collect();
    let mut spans: Vec<(u32, u32)> = Vec::new();
    for band in 0..HANDLE_BANDS {
        let start = band_start(band);
        if band_owner(&valid, start) != Some(*owner) {
            continue;
        }
        let end = start + HANDLE_RANGE_SIZE;
        match spans.last_mut() {
            Some(span) if span.1 == start => span.1 = end,
            _ => spans.push((start, end)),
        }
    }
    spans
}

/// Valid pools whose owner is `owner`; a transfer names one as the child parent.
pub fn owned_pools(pools: &[BandPool], owner: &NodeId) -> Vec<BandPool> {
    pools
        .iter()
        .filter(|pool| pool.owner == *owner && pool_is_valid(pools, pool))
        .copied()
        .collect()
}

/// Inbound admission decision for a replicated band pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolAdmission {
    Accept,
    Reject,
    /// The named parent is not yet present; retry once it replicates.
    MissingParent,
}

/// Validates an inbound band pool against the known pools: the issuer must be
/// the emitting node, a root must be self-issued, and a child's parent must
/// exist, be valid, be owned by the issuer, and contain the child's span.
pub fn admit_band_pool(pools: &[BandPool], pool: &BandPool, origin: &NodeId) -> PoolAdmission {
    if !pool.is_well_formed() || pool.issuer != *origin {
        return PoolAdmission::Reject;
    }
    match pool.parent {
        None => {
            if pool.issuer == pool.owner {
                PoolAdmission::Accept
            } else {
                PoolAdmission::Reject
            }
        }
        Some(parent_id) => match pool_by_id(pools, parent_id) {
            None => PoolAdmission::MissingParent,
            Some(parent) => {
                if pool_is_valid(pools, parent)
                    && parent.owner == pool.issuer
                    && parent.contains_span(pool)
                {
                    PoolAdmission::Accept
                } else {
                    PoolAdmission::Reject
                }
            }
        },
    }
}

/// Durable `[start, end)` handle slice granted to one node.
/// Intersecting grants fail closed in the derived range directory.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HandleRange {
    pub range_id: Ulid,
    pub owner: NodeId,
    /// Inclusive lower bound.
    pub start: u32,
    /// Exclusive upper bound.
    pub end: u32,
}

impl HandleRange {
    pub fn contains(&self, handle: u32) -> bool {
        self.start <= handle && handle < self.end
    }

    /// Half-open interval intersection (both ends exclusive of the other's).
    pub fn overlaps(&self, other: &HandleRange) -> bool {
        self.start < other.end && other.start < self.end
    }

    /// Number of handles the range covers.
    pub fn len(&self) -> u32 {
        self.end.saturating_sub(self.start)
    }

    pub fn is_empty(&self) -> bool {
        self.start >= self.end
    }

    /// A range is well-formed when it excludes reserved handles.
    pub fn is_well_formed(&self) -> bool {
        self.start >= FIRST_GRANTABLE_HANDLE
            && self.start < self.end
            && self.end <= HANDLE_SPACE_END
    }
}

fn valid_with_guard(pools: &[BandPool], pool: &BandPool, seen: &mut Vec<Ulid>) -> bool {
    if !pool.is_well_formed() {
        return false;
    }
    match pool.parent {
        None => pool.issuer == pool.owner,
        Some(parent_id) => {
            if seen.contains(&parent_id) {
                return false;
            }
            let Some(parent) = pool_by_id(pools, parent_id) else {
                return false;
            };
            if parent.owner != pool.issuer || !parent.contains_span(pool) {
                return false;
            }
            seen.push(parent_id);
            let ok = valid_with_guard(pools, parent, seen);
            seen.pop();
            ok
        }
    }
}

/// Parent pool ids from `pool` up to its root.
fn ancestor_ids(pools: &[BandPool], pool: &BandPool) -> Vec<Ulid> {
    let mut ids = Vec::new();
    let mut current = pool.parent;
    while let Some(id) = current {
        if ids.contains(&id) {
            break;
        }
        ids.push(id);
        match pool_by_id(pools, id) {
            Some(parent) => current = parent.parent,
            None => break,
        }
    }
    ids
}

/// Owner of a band: the unique valid pool that descends from every other valid
/// pool covering it. Incomparable coverage (siblings, forgeries, same-id
/// divergence) fails closed, leaving the band unusable.
fn band_owner(valid: &[(BandPool, Vec<Ulid>)], band_start: u32) -> Option<NodeId> {
    let covering: Vec<&(BandPool, Vec<Ulid>)> = valid
        .iter()
        .filter(|(pool, _)| pool.covers_band(band_start))
        .collect();
    if covering.is_empty() {
        return None;
    }
    let mut winner: Option<NodeId> = None;
    for (cand, cand_ancestors) in &covering {
        let dominates = covering.iter().all(|(other, _)| {
            other.pool_id == cand.pool_id || cand_ancestors.contains(&other.pool_id)
        });
        if dominates {
            if winner.is_some() {
                return None;
            }
            winner = Some(cand.owner);
        }
    }
    winner
}

fn pool_by_id(pools: &[BandPool], id: Ulid) -> Option<&BandPool> {
    let mut matches = pools.iter().filter(|pool| pool.pool_id == id);
    let pool = matches.next()?;
    matches.next().is_none().then_some(pool)
}

#[cfg(test)]
#[path = "record_tests.rs"]
mod tests;
