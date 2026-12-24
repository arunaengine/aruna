//! Joins what several nodes hold of one admin document, for a realm that leaves its earlier events
//! behind. The joined state has the form that all their events together would have given it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use super::paths::{USER_ALIAS_PREFIX, USER_NAME_PATH, user_attribute_path, user_subject_path};
use super::placement::is_report;
use super::revocation::revoked_token_entry;
use super::rights::REPLACED_PREFIX;
use super::snapshot::VIEW_PATH;
use super::{AdminAttributeVersion, AdminDocumentState};
use crate::admin_documents::{AdminDocumentDot, AdminDocumentTarget};

/// The versions of one path that nothing replaced yet.
type Live = BTreeMap<AdminDocumentDot, Option<String>>;

impl AdminDocumentState {
    /// What `states` of one document say together, in whatever order they come; `None` without a
    /// state and for states of different documents. A value goes where a state applied its event and
    /// replaced it since. A state that never applied the event, also by refusing it, says nothing
    /// about it.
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
