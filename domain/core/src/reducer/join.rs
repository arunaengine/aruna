//! Joins what several nodes hold of one admin document, for a realm that leaves its earlier events
//! behind. The joined state has the form that all their events together would have given it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use ulid::Ulid;

use super::paths::{
    USER_ALIAS_PREFIX, USER_NAME_PATH, group_role_path, realm_role_path, role_definition_value,
    user_attribute_path, user_subject_path,
};
use super::placement::is_report;
use super::revocation::revoked_token_entry;
use super::rights::REPLACED_PREFIX;
use super::snapshot::VIEW_PATH;
use super::{AdminAttributeVersion, AdminDocumentState};
use crate::admin_documents::{AdminDocumentDot, AdminDocumentTarget, AdminRoleDefinition};
use crate::id::NodeId;
use crate::id_mint::NewEvent;
use crate::structs::identity::auth::Role;
use crate::user::validation::DEACTIVATED_ATTRIBUTE;

/// The versions of one path that nothing replaced yet.
type Live = BTreeMap<AdminDocumentDot, Option<String>>;

impl AdminDocumentState {
    /// What `states` of one document say together, in any order; `None` for different documents. A
    /// value goes where a state applied its event and replaced it since. A state that never applied
    /// it, also by refusing it, says nothing about it.
    pub fn joined(states: &[Self]) -> Option<Self> {
        let target = &states.first()?.target;
        if states.iter().any(|state| state.target != *target) {
            return None;
        }
        let mut joined = Self::new(target.clone());
        for state in states {
            joined.clock.merge(&state.clock);
            joined.applied_event_ids.extend(&state.applied_event_ids);
            joined.revocation_floor = joined.revocation_floor.max(state.revocation_floor);
        }
        let paths: BTreeSet<String> = states.iter().flat_map(Self::held_paths).collect();
        for path in paths {
            if path.starts_with(REPLACED_PREFIX) {
                joined.join_replaced(&path, states);
            } else if path == VIEW_PATH {
                joined.join_views(states);
            } else {
                joined.join_path(&path, states);
            }
        }
        if matches!(target, AdminDocumentTarget::RealmConfig { .. }) {
            // Of the revocations of one token the last one to end stays.
            let mut index = joined.revocation_index(joined.revocation_floor);
            index.compact(&mut joined);
        }
        Some(joined)
    }

    /// The live values, by their paths. A path without one was removed or is contradicted.
    pub fn live_values(&self) -> BTreeMap<String, Option<String>> {
        let paths = self
            .held_paths()
            .filter(|path| !path.starts_with(REPLACED_PREFIX));
        let status_path = user_attribute_path(DEACTIVATED_ATTRIBUTE);
        let value = |path: String| {
            let version = self.version_for_path(&path);
            let value = version.and_then(|version| version.value.clone());
            let status = || self.contradicted_status().filter(|_| path == status_path);
            (path.clone(), value.or_else(status))
        };
        paths.map(value).collect()
    }

    /// The paths of values here that rest on an event which `other` took in without applying it, or
    /// on one of `refused`, since a refusal by the old release left no trace in the clock.
    pub fn refused_paths(&self, other: &Self, refused: &BTreeSet<Ulid>) -> BTreeSet<String> {
        let refused = |dot: &AdminDocumentDot| {
            let known = other.clock.observes(dot) || refused.contains(&dot.event_id);
            known && !other.applied_event_ids.contains(&dot.event_id)
        };
        let paths = self
            .held_paths()
            .filter(|path| !path.starts_with(REPLACED_PREFIX));
        paths
            .filter(|path| {
                let live = self.live(path);
                live.iter()
                    .any(|(dot, value)| value.is_some() && refused(dot))
            })
            .collect()
    }

    /// Gives a role that this state knows only by its id the definition of `role`. Answers whether
    /// it lacked one.
    pub fn define_role(&mut self, role: &Role) -> bool {
        let path = match self.target {
            AdminDocumentTarget::Realm { .. } => realm_role_path(&role.role_id),
            _ => group_role_path(&role.role_id),
        };
        let bare = role.role_id.to_string();
        let version = self.user_subject_ids.get_mut(&path);
        let Some(version) = version.filter(|version| version.value.as_ref() == Some(&bare)) else {
            return false;
        };
        version.value = Some(role_definition_value(&AdminRoleDefinition::from(role)));
        true
    }

    /// Ends the contradiction about one setting with the latest of its values, as a change of
    /// `node_id` that saw them all. Answers the setting, or `None` when nothing contradicts.
    pub fn settle(&mut self, node_id: NodeId, event: NewEvent) -> Option<&'static str> {
        let path = self.undecided()?;
        let origin_seq = self.clock.next_number(&node_id, event.series)?;
        let values = self.conflicts.remove(path)?.values.into_iter();
        let latest = values.max_by_key(|value| value.dot.event_id)?;
        let dot = AdminDocumentDot {
            event_id: event.id,
            origin_node_id: node_id,
            origin_seq,
        };
        self.clock.advance(node_id, origin_seq);
        self.applied_event_ids.insert(event.id);
        let version = AdminAttributeVersion {
            value: latest.value,
            dot,
        };
        self.set_version(path, version);
        Some(path)
    }

    fn join_path(&mut self, path: &str, states: &[Self]) {
        let held: Vec<Live> = states.iter().map(|state| state.live(path)).collect();
        let mut live: Live = held
            .iter()
            .flatten()
            .map(|(dot, value)| (*dot, value.clone()))
            .collect();
        // A revocation leaves no trace where it ended or a later one of the token took its place.
        if revoked_token_entry(path).is_none() {
            live.retain(|dot, _| {
                let replaced = |(state, held): (&Self, &Live)| {
                    state.applied_event_ids.contains(&dot.event_id) && !held.contains_key(dot)
                };
                !states.iter().zip(&held).any(replaced)
            });
        }
        // Of the reports of one node the first one counts.
        let first = live.keys().next().copied().filter(|_| is_report(path));
        live.retain(|dot, _| first.is_none_or(|first| *dot == first));
        let mut values = live.values();
        let Some(value) = values.next().cloned() else {
            return;
        };
        if values.all(|other| *other == value) {
            let version = self.version_with_dots(path, value, live.into_keys().collect());
            self.set_version(path, version);
            return;
        }
        for (dot, value) in live {
            self.record_conflict_value(path, value, dot);
        }
    }

    fn live(&self, path: &str) -> Live {
        let mut live = Live::new();
        if let Some(current) = self.version_for_path(path) {
            live.insert(current.dot, current.value.clone());
            let equal = self.equivalent_value_dots.get(path).into_iter().flatten();
            live.extend(equal.map(|dot| (*dot, current.value.clone())));
        }
        let conflict = self.conflicts.get(path).into_iter();
        let values = conflict.flat_map(|conflict| &conflict.values);
        live.extend(values.map(|value| (value.dot, value.value.clone())));
        live
    }

    /// The paths of all values, also of those that lie under a shorter key.
    fn held_paths(&self) -> impl Iterator<Item = String> {
        let is_user = matches!(self.target, AdminDocumentTarget::User { .. });
        let path = move |key: &String| match is_user && !key.starts_with(USER_ALIAS_PREFIX) {
            true => user_subject_path(key),
            false => key.clone(),
        };
        let name = self.user_name.iter().map(|_| USER_NAME_PATH.to_string());
        let attributes = self
            .user_attributes
            .keys()
            .map(|key| user_attribute_path(key));
        name.chain(attributes)
            .chain(self.user_subject_ids.keys().map(path))
            .chain(self.conflicts.keys().cloned())
    }

    /// Stores what [`Self::version_for_path`] reads.
    fn set_version(&mut self, path: &str, version: AdminAttributeVersion) {
        if path == USER_NAME_PATH {
            self.user_name = Some(version);
        } else if let Some(key) = path.strip_prefix("user.attributes.") {
            self.user_attributes.insert(key.to_string(), version);
        } else {
            let key = path.strip_prefix("user.subject_ids.").unwrap_or(path);
            self.user_subject_ids.insert(key.to_string(), version);
        }
    }
}
