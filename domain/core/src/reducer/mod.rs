//! Owns the admin document state, its apply statuses, errors and recorded conflicts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentEvent, AdminDocumentOperation,
    AdminDocumentTarget,
};
use crate::auth::valid_token_hash;
use crate::id::NodeId;
use crate::id_mint::NewEvent;
use crate::structs::identity::auth::Actor;
use crate::structs::placement::record::MAX_SHARD_COUNT;
use crate::user::id::UserId;
use crate::user::validation::UserAttributeError;

mod apply;
mod join;
pub mod overlay;
pub mod paths;
pub mod placement;
pub mod revocation;
mod rights;
mod snapshot;
pub mod targets;
mod whole;

use paths::{GROUP_DELETED_PATH, USER_NAME_PATH, event_observes_dot};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDocumentState {
    pub target: AdminDocumentTarget,
    pub clock: AdminDocumentClock,
    pub applied_event_ids: BTreeSet<Ulid>,
    pub user_attributes: BTreeMap<String, AdminAttributeVersion>,
    pub conflicts: BTreeMap<String, AdminConflict>,
    pub user_name: Option<AdminAttributeVersion>,
    pub user_subject_ids: BTreeMap<String, AdminAttributeVersion>,
    pub equivalent_value_dots: BTreeMap<String, BTreeSet<AdminDocumentDot>>,
    pub revocation_floor: u64,
    pub revocation_next_expiry: Option<u64>,
}

impl AdminDocumentState {
    pub fn group_deleted(&self) -> bool {
        self.user_subject_ids.contains_key(GROUP_DELETED_PATH)
            || self.conflicts.contains_key(GROUP_DELETED_PATH)
    }

    pub fn group_deletion(
        &self,
    ) -> Option<crate::structs::identity::group_delete::GroupDeleteRecord> {
        self.user_subject_ids
            .get(GROUP_DELETED_PATH)
            .and_then(|version| version.value.as_deref())
            .into_iter()
            .chain(
                self.conflicts
                    .get(GROUP_DELETED_PATH)
                    .into_iter()
                    .flat_map(|conflict| &conflict.values)
                    .filter_map(|version| version.value.as_deref()),
            )
            .find_map(|value| serde_json::from_str(value).ok())
    }

    pub fn new(target: AdminDocumentTarget) -> Self {
        Self {
            target,
            clock: AdminDocumentClock::default(),
            applied_event_ids: BTreeSet::new(),
            user_attributes: BTreeMap::new(),
            conflicts: BTreeMap::new(),
            user_name: None,
            user_subject_ids: BTreeMap::new(),
            equivalent_value_dots: BTreeMap::new(),
            revocation_floor: 0,
            revocation_next_expiry: None,
        }
    }

    /// Applies `op` by `actor` as a new event, which the caller's run mints.
    pub fn apply_operation(
        &mut self,
        actor: &Actor,
        op: AdminDocumentOperation,
        minted: impl Into<NewEvent>,
    ) -> Result<AdminDocumentEvent, AdminDocumentError> {
        let event = self.next_event(actor, op, minted.into())?;
        self.apply(&event)?;
        Ok(event)
    }

    pub fn apply_revocation_operation(
        &mut self,
        actor: &Actor,
        op: AdminDocumentOperation,
        index: &mut RevocationIndex,
        minted: impl Into<NewEvent>,
    ) -> Result<AdminDocumentEvent, AdminDocumentError> {
        let event = self.next_event(actor, op, minted.into())?;
        self.apply_revocation_event(&event, index)?;
        Ok(event)
    }

    /// The event that follows all this state has seen, in the series of its node.
    fn next_event(
        &self,
        actor: &Actor,
        op: AdminDocumentOperation,
        NewEvent { id, series }: NewEvent,
    ) -> Result<AdminDocumentEvent, AdminDocumentError> {
        let next = self.clock.next_number(&actor.node_id, series);
        Ok(AdminDocumentEvent {
            event_id: id,
            target: self.target.clone(),
            origin_node_id: actor.node_id,
            origin_seq: next.ok_or(AdminDocumentError::SeriesFull)?,
            observed: self.clock.clone(),
            known_clocks: None,
            actor: actor.clone(),
            op,
        })
    }

    pub fn apply_revocation_event(
        &mut self,
        event: &AdminDocumentEvent,
        index: &mut RevocationIndex,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        if event.target != self.target {
            return Err(AdminDocumentError::TargetMismatch);
        }
        if self.applied_event_ids.contains(&event.event_id) {
            return Ok(AdminApplyStatus::Duplicate);
        }
        let AdminDocumentOperation::ConfigTokenRevoked {
            token_hash,
            expires_at,
            token_owner,
        } = &event.op
        else {
            return Err(AdminDocumentError::UnsupportedTarget);
        };
        if !matches!(&event.target, AdminDocumentTarget::RealmConfig { .. }) {
            return Err(AdminDocumentError::UnsupportedTarget);
        }
        if !valid_token_hash(token_hash) {
            return Err(AdminDocumentError::InvalidTokenHash);
        }
        Ok(index.apply(self, event, token_hash, *expires_at, *token_owner))
    }

    /// Append-only path: a divergent value for an existing path fails closed as
    /// a conflict instead of selecting a winner.
    fn apply_immutable_value(&mut self, event: &AdminDocumentEvent, path: String, value: String) {
        let value = Some(value);
        if self.conflicts.contains_key(&path) {
            self.record_conflict_value(&path, value, event.dot());
            return;
        }

        let Some(current) = self.user_subject_ids.get(&path).cloned() else {
            let version = self.version_with_dots(&path, value, BTreeSet::from([event.dot()]));
            self.user_subject_ids.insert(path, version);
            return;
        };
        let mut dots = self.take_version_dots(&path, &current);
        if current.value != value {
            for dot in dots {
                self.record_conflict_value(&path, current.value.clone(), dot);
            }
            self.record_conflict_value(&path, value, event.dot());
            self.user_subject_ids.remove(&path);
            return;
        }

        dots.insert(event.dot());
        let version = self.version_with_dots(&path, value, dots);
        self.user_subject_ids.insert(path, version);
    }

    fn reduce_value(
        &mut self,
        event: &AdminDocumentEvent,
        path: &str,
        current: Option<AdminAttributeVersion>,
        value: Option<String>,
    ) -> Option<AdminAttributeVersion> {
        if self.event_path_stale(event, path) {
            return current;
        }
        self.keep_replaced(event, path, value.is_none());
        self.remove_superseded_conflicts(event, path);

        if self.conflicts.contains_key(path) {
            self.record_conflict_value(path, value.clone(), event.dot());
            let equal_values = self.conflicts.get(path).is_some_and(|conflict| {
                conflict
                    .values
                    .iter()
                    .all(|candidate| candidate.value == value)
            });
            if equal_values {
                let dots = self
                    .conflicts
                    .remove(path)
                    .into_iter()
                    .flat_map(|conflict| conflict.values)
                    .map(|candidate| candidate.dot)
                    .collect();
                return Some(self.version_with_dots(path, value, dots));
            }
            return None;
        }

        let Some(current) = current else {
            return Some(self.version_with_dots(path, value, BTreeSet::from([event.dot()])));
        };
        let mut unobserved_dots = self.take_version_dots(path, &current);
        unobserved_dots.retain(|dot| !event_observes_dot(event, dot));
        if unobserved_dots.is_empty() {
            return Some(self.version_with_dots(path, value, BTreeSet::from([event.dot()])));
        }

        if current.value != value {
            for dot in unobserved_dots {
                self.record_conflict_value(path, current.value.clone(), dot);
            }
            self.record_conflict_value(path, value, event.dot());
            return None;
        }

        unobserved_dots.insert(event.dot());
        Some(self.version_with_dots(path, value, unobserved_dots))
    }

    fn reduce_role_value(
        &mut self,
        event: &AdminDocumentEvent,
        path: &str,
        current: Option<AdminAttributeVersion>,
        value: String,
    ) -> Option<AdminAttributeVersion> {
        self.reduce_value(event, path, current, Some(value))
    }

    fn event_path_stale(&self, event: &AdminDocumentEvent, path: &str) -> bool {
        let origin_not_before = |dot: &AdminDocumentDot| {
            dot.origin() == event.origin() && dot.origin_seq >= event.origin_seq
        };

        self.version_for_path(path)
            .is_some_and(|version| origin_not_before(&version.dot))
            || self
                .equivalent_value_dots
                .get(path)
                .is_some_and(|dots| dots.iter().any(origin_not_before))
            || self.conflicts.get(path).is_some_and(|conflict| {
                conflict
                    .values
                    .iter()
                    .any(|value| origin_not_before(&value.dot))
            })
    }

    fn version_for_path(&self, path: &str) -> Option<&AdminAttributeVersion> {
        if path == USER_NAME_PATH {
            return self.user_name.as_ref();
        }
        if let Some(key) = path.strip_prefix("user.attributes.") {
            return self.user_attributes.get(key);
        }
        if let Some(subject_id) = path.strip_prefix("user.subject_ids.") {
            return self.user_subject_ids.get(subject_id);
        }
        self.user_subject_ids.get(path)
    }

    fn remove_superseded_conflicts(&mut self, event: &AdminDocumentEvent, path: &str) {
        let should_remove_conflict = self.conflicts.get_mut(path).is_some_and(|conflict| {
            conflict
                .values
                .retain(|value| !event_observes_dot(event, &value.dot));
            conflict.values.is_empty()
        });
        if should_remove_conflict {
            self.conflicts.remove(path);
        }
    }

    fn take_version_dots(
        &mut self,
        path: &str,
        version: &AdminAttributeVersion,
    ) -> BTreeSet<AdminDocumentDot> {
        let mut dots = self.equivalent_value_dots.remove(path).unwrap_or_default();
        dots.insert(version.dot);
        dots
    }

    fn version_with_dots(
        &mut self,
        path: &str,
        value: Option<String>,
        mut dots: BTreeSet<AdminDocumentDot>,
    ) -> AdminAttributeVersion {
        let dot = dots.pop_first().expect("admin value has a causal dot");
        if dots.is_empty() {
            self.equivalent_value_dots.remove(path);
        } else {
            self.equivalent_value_dots.insert(path.to_string(), dots);
        }
        AdminAttributeVersion { value, dot }
    }

    fn record_conflict_value(&mut self, path: &str, value: Option<String>, dot: AdminDocumentDot) {
        let conflict = self
            .conflicts
            .entry(path.to_string())
            .or_insert_with(|| AdminConflict {
                path: path.to_string(),
                values: Vec::new(),
            });

        if !conflict.values.iter().any(|candidate| candidate.dot == dot) {
            conflict.values.push(AdminConflictValue { value, dot });
            conflict.values.sort_by_key(|value| value.dot);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminApplyStatus {
    Applied,
    Duplicate,
    Redundant,
    StaleOriginSequence,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AdminDocumentError {
    #[error("admin document event target does not match reducer state")]
    TargetMismatch,
    #[error("admin document event operation is not supported for target")]
    UnsupportedTarget,
    #[error("this node has given every number of its series for this document")]
    SeriesFull,
    #[error("the administrator role cannot be removed or changed")]
    AdministratorRole,
    #[error("invalid group join request or decision")]
    InvalidJoinRequest,
    #[error("group deletion certificate is invalid")]
    InvalidGroupDeletion,
    #[error("group dataset location is invalid")]
    InvalidLocation,
    #[error(transparent)]
    InvalidUserAttribute(#[from] UserAttributeError),
    #[error("placement labels must not set the derived label `{0}`")]
    ReservedPlacementLabel(String),
    #[error("placement strategy replica count must not be zero")]
    ZeroReplicaCount,
    #[error(
        "placement strategy shard count must be a non-zero power of two no greater than {}",
        MAX_SHARD_COUNT
    )]
    InvalidShardCount,
    #[error("placement strategy shard count cannot be changed")]
    ShardCountChanged,
    #[error("placement handle range is malformed")]
    InvalidHandleRange,
    #[error("revoked bearer token hash is malformed")]
    InvalidTokenHash,
    #[error("candidate placement map is malformed")]
    InvalidCandidateMap,
    #[error("placement transition plan is malformed")]
    InvalidTransitionPlan,
    #[error("placement transition proof does not verify")]
    InvalidTransitionProof,
    #[error("placement transition report does not come from the node it names")]
    TransitionOriginMismatch,
    #[error("placement transition report exceeds its size bound")]
    TransitionReportOversized,
    #[error("job family placement strategy must not be nil")]
    NilJobFamily,
    #[error("job family placement strategy cannot be changed")]
    JobFamilyChanged,
    #[error("job family placement strategy cannot be removed")]
    JobFamilyRemoved,
    #[error(transparent)]
    Distribution(#[from] crate::structs::storage::distribution::validate::DistributionError),
    #[error("publisher cutoffs repeat a set or exceed their bound")]
    InvalidCutoffs,
    #[error("node place is empty, or its name or coordinates are invalid")]
    InvalidNodePlace,
    #[error("realm vault record does not belong to the entry it is written to")]
    InvalidVaultRecord,
    #[error("realm email profile needs a host, a sender and a username with its password")]
    InvalidEmailProfile,
    #[error("published plugin entry is malformed or written to another version's path")]
    InvalidPlugin,
    #[error("plugin install record is malformed or written to another install's path")]
    InvalidInstall,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminAttributeVersion {
    pub value: Option<String>,
    pub dot: AdminDocumentDot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminConflictValue {
    pub value: Option<String>,
    pub dot: AdminDocumentDot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminConflict {
    pub path: String,
    pub values: Vec<AdminConflictValue>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevocationIndex {
    now: u64,
    groups: BTreeMap<String, RevocationGroup>,
    retained: BTreeMap<String, RevocationCandidate>,
    live: BTreeMap<String, RevocationCandidate>,
    origin_counts: BTreeMap<NodeId, usize>,
    owner_counts: BTreeMap<(NodeId, UserId), usize>,
    next_expiry: Option<u64>,
}

pub fn decode_reducer_state(bytes: &[u8]) -> Result<AdminDocumentState, postcard::Error> {
    postcard::from_bytes(bytes)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RevocationPath {
    hash: String,
    expires_at: u64,
    token_owner: UserId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RevocationCandidate {
    path: String,
    expires_at: u64,
    token_owner: UserId,
    dot: AdminDocumentDot,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RevocationGroup {
    paths: BTreeSet<String>,
    candidates: Vec<RevocationCandidate>,
    event_ids: BTreeSet<Ulid>,
}

#[cfg(test)]
mod tests;
