//! Answers who held which role and which node was a member when an author made a change, and who
//! stays as the last administrator. Replaced versions of all three are kept for that.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use super::paths::{
    CONFIG_NODE_PREFIX, GROUP_OWNER_PATH, JOB_FAMILY_PATH, config_node_path, decode_node_kind,
    event_observes_dot, group_role_path, group_user_path, parse_group_assignment, parse_group_role,
    parse_realm_assignment, parse_realm_role, realm_role_path, realm_user_path,
    role_definition_value, user_attribute_path,
};
use super::placement::PLACEMENT_STRATEGY_PREFIX;
use super::{AdminAttributeVersion, AdminDocumentState};
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentDot, AdminDocumentEvent, AdminDocumentOperation,
    AdminDocumentTarget, AdminRoleDefinition,
};
use crate::id::NodeId;
use crate::id_mint::named_id;
use crate::join_request::{JoinRequest, request_path};
use crate::structs::identity::auth::Role;
use crate::structs::identity::group::GroupAuthorizationDocument;
use crate::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use crate::types::RoleId;
use crate::user::id::UserId;

/// Replaced versions of a path lie below `replaced/<path>/`, by the id of the event that wrote them.
pub(super) const REPLACED_PREFIX: &str = "replaced/";

/// What an author had seen of the document; without a clock, everything the state holds.
type Known<'a> = Option<&'a AdminDocumentClock>;

impl AdminDocumentState {
    /// The roles `user` held for an author whose clock was `known`, with the definitions of that
    /// moment. `stored` gives what this state never recorded.
    pub fn roles_known(
        &self,
        user: UserId,
        stored: &HashMap<RoleId, Role>,
        known: &AdminDocumentClock,
    ) -> Vec<Role> {
        let mut role_ids = self.recorded_roles();
        role_ids.extend(stored.keys());
        let held = role_ids.into_iter().filter_map(|role_id| {
            let stored = stored.get(&role_id);
            let holds = self.holds_role(role_id, user, stored, Some(known));
            let role = holds.then(|| self.definition_known(role_id, stored, Some(known)))??;
            Some(Role {
                assigned_users: [user].into(),
                ..role
            })
        });
        held.collect()
    }

    /// The kind `node_id` had for an author who had seen the `known` events of this realm config,
    /// `None` when it was no member. `stored` gives what this state never recorded.
    pub fn kind_known(
        &self,
        node_id: &NodeId,
        stored: Option<&RealmConfigDocument>,
        known: &AdminDocumentClock,
    ) -> Option<RealmNodeKind> {
        let path = config_node_path(node_id);
        if self.versions(&path).is_empty() {
            return stored?.node_kind(node_id).cloned();
        }
        decode_node_kind(&self.value_known(&path, Some(known))??)
    }

    /// Whether an author who had seen the `known` events had heard of `node_id` at all, also of its
    /// removal; `None` when this state never recorded the node.
    pub fn node_seen(&self, node_id: &NodeId, known: &AdminDocumentClock) -> Option<bool> {
        let versions = self.versions(&config_node_path(node_id));
        let seen = |version: &RightsVersion| known.observes(&version.dot);
        (!versions.is_empty()).then(|| versions.iter().any(seen))
    }

    /// The owner of this group for an author whose clock was `known`, `None` when they had not
    /// seen its creation. `stored` is the owner of a group this state never recorded.
    pub fn owner_known(
        &self,
        stored: Option<UserId>,
        known: &AdminDocumentClock,
    ) -> Option<UserId> {
        if self.versions(GROUP_OWNER_PATH).is_empty() {
            return stored;
        }
        let owner = self.value_known(GROUP_OWNER_PATH, Some(known))??;
        UserId::from_string(&owner).ok()
    }

    /// The membership request `request_id` as an author whose clock was `known` had seen it.
    pub fn request_known(
        &self,
        request_id: Ulid,
        known: &AdminDocumentClock,
    ) -> Option<JoinRequest> {
        let request = self.value_known(&request_path(request_id), Some(known))??;
        serde_json::from_str(&request).ok()
    }

    /// The values of the account attribute `key` that an author whose clock was `known` had seen side
    /// by side, an absent one for its removal; `None` when this state never recorded it.
    pub fn attribute_known(
        &self,
        key: &str,
        known: &AdminDocumentClock,
    ) -> Option<BTreeSet<Option<String>>> {
        let versions = self.versions(&user_attribute_path(key));
        let seen = (versions.iter()).filter(|version| version.counts(Some(known)));
        (!versions.is_empty()).then(|| seen.map(|version| version.value.clone()).collect())
    }

    /// Whether an author whose clock was `known` had seen any version of `path`. What is set only
    /// once must not be set again by them: that would replace the version other changes name.
    pub fn path_observed(&self, path: &str, known: &AdminDocumentClock) -> bool {
        (self.versions(path).iter()).any(|version| known.observes(&version.dot))
    }

    /// The value of `path` as the author of `event` had seen it, with their own events before.
    pub(super) fn value_seen(&self, event: &AdminDocumentEvent, path: &str) -> Option<String> {
        let mut known = event.observed.clone();
        known.advance(event.origin_node_id, event.origin_seq.saturating_sub(1));
        self.value_known(path, Some(&known))?
    }

    /// The events of this realm config that added, changed or removed a node. Replaced ones are
    /// named too: a clock with a gap would let the version before the gap count again.
    pub fn node_clock(&self) -> AdminDocumentClock {
        let nodes = |path: &str| {
            let path = path.strip_prefix(REPLACED_PREFIX).unwrap_or(path);
            path.starts_with(CONFIG_NODE_PREFIX)
        };
        let live = (self.user_subject_ids.iter()).filter(|(path, _)| nodes(path));
        let equal = (self.equivalent_value_dots.iter()).filter(|(path, _)| nodes(path));
        let conflicts = (self.conflicts.iter()).filter(|(path, _)| nodes(path));
        let dots = (live.map(|(_, version)| version.dot))
            .chain(equal.flat_map(|(_, dots)| dots.iter().copied()))
            .chain(conflicts.flat_map(|(_, conflict)| conflict.values.iter().map(|v| v.dot)));
        let mut clock = AdminDocumentClock::default();
        for dot in dots {
            clock.advance(dot.origin_node_id, dot.origin_seq);
        }
        clock
    }

    /// Whether an author whose clock was `known` had seen somebody hold an administrator role.
    /// Once that is so it stays so, since the last administrator always stays.
    pub fn administered(&self, stored: &HashMap<RoleId, Role>, known: &AdminDocumentClock) -> bool {
        let mut role_ids = self.recorded_roles();
        role_ids.extend(stored.keys());
        role_ids.into_iter().any(|role_id| {
            let users = stored.get(&role_id).into_iter();
            let users = users.flat_map(|role| role.assigned_users.iter().copied());
            let paths = self.assignment_paths(role_id).into_iter();
            self.administrator_role(role_id, Some(known))
                && (users.chain(paths.map(|(_, user)| user)))
                    .any(|user| self.holds_role(role_id, user, stored.get(&role_id), Some(known)))
        })
    }

    /// Whether `role_id` is an administrator role of this group or realm: the one it began with,
    /// or one that a definition seen by `known` names so.
    pub fn administrator_role(&self, role_id: RoleId, known: Known) -> bool {
        let Some((name, first)) = self.first_administrator() else {
            return false;
        };
        role_id == first
            || (self.versions(&self.role_path(role_id)).iter()).any(|version| {
                seen(known, &version.dot)
                    && version.definition().is_some_and(|role| role.name == name)
            })
    }

    /// Whether the event removes an administrator role or changes its definition. Without that
    /// role nobody could manage the group or realm, so no such event counts.
    pub(super) fn redefines_administrator(&self, event: &AdminDocumentEvent) -> bool {
        let (role_id, value) = match &event.op {
            AdminDocumentOperation::GroupRoleRemoved { role_id } => (*role_id, None),
            AdminDocumentOperation::GroupRoleCreated { role }
            | AdminDocumentOperation::RealmRoleCreated { role } => {
                (role.role_id, Some(role_definition_value(role)))
            }
            _ => return false,
        };
        let known = Some(&event.observed);
        if !self.administrator_role(role_id, known) {
            return false;
        }
        match self.initial_definition(role_id, event.actor.realm_id) {
            Some(initial) => value != Some(role_definition_value(&initial)),
            None => (self.value_known(&self.role_path(role_id), known))
                .is_some_and(|current| current != value),
        }
    }

    /// The value of a role that `event` only adds: its id, or for the first administrator role the
    /// definition every group or realm begins with, so that no event can contradict that role.
    pub(super) fn added_role(&self, event: &AdminDocumentEvent, role_id: RoleId) -> String {
        (self.initial_definition(role_id, event.actor.realm_id))
            .map_or_else(|| role_id.to_string(), |role| role_definition_value(&role))
    }

    /// Who stays in an administrator role that lost all its users: of the removals no other one
    /// had seen, the user of the one with the greatest event id. Every node answers the same.
    pub(super) fn last_administrator(&self, role_id: RoleId, known: Known) -> Option<UserId> {
        if !self.administrator_role(role_id, known) {
            return None;
        }
        let paths = self.assignment_paths(role_id);
        let assigned = |path: &str| matches!(self.value_known(path, known), Some(Some(_)));
        if paths.iter().any(|(path, _)| assigned(path)) {
            return None;
        }
        let removals: Vec<(UserId, Replacement)> = (paths.iter())
            .flat_map(|(path, user)| {
                let removals = self.removals(path, known).into_iter();
                removals.map(|removal| (*user, removal))
            })
            .collect();
        let latest = |dot: &AdminDocumentDot| {
            !(removals.iter()).any(|(_, other)| other.observed.observes(dot))
        };
        (removals.iter())
            .filter(|(_, removal)| latest(&removal.dot))
            .max_by_key(|(_, removal)| removal.dot)
            .map(|(user, _)| *user)
    }

    /// Keeps the versions of a role, an assignment, a node or a placement strategy that `event`
    /// replaces at `path`, before it does. Events that did not know of each other can replace the
    /// same version.
    pub(super) fn keep_replaced(&mut self, event: &AdminDocumentEvent, path: &str, removal: bool) {
        let kept = [
            "group.roles.",
            "realm.roles.",
            CONFIG_NODE_PREFIX,
            PLACEMENT_STRATEGY_PREFIX,
            JOB_FAMILY_PATH,
        ];
        if !kept.iter().any(|prefix| path.starts_with(prefix)) {
            return;
        }
        for mut version in self.versions(path) {
            let replaced = event_observes_dot(event, &version.dot)
                && !(version.replaced_by.iter()).any(|other| event_observes_dot(event, &other.dot));
            if !replaced {
                continue;
            }
            version.replaced_by.push(Replacement {
                dot: event.dot(),
                observed: event.observed.clone(),
                removal,
            });
            version
                .replaced_by
                .sort_by_key(|replacement| replacement.dot);
            let key = format!("{REPLACED_PREFIX}{path}/{}", version.dot.event_id);
            let kept = AdminAttributeVersion {
                value: serde_json::to_string(&version).ok(),
                dot: version.dot,
            };
            self.user_subject_ids.insert(key, kept);
        }
    }

    /// Keeps the replaced version at `path` with everything that replaced it on any of `states`.
    pub(super) fn join_replaced(&mut self, path: &str, states: &[Self]) {
        let kept = (states.iter()).filter_map(|state| state.user_subject_ids.get(path));
        let mut versions = kept
            .filter_map(|kept| serde_json::from_str::<RightsVersion>(kept.value.as_deref()?).ok());
        let Some(mut version) = versions.next() else {
            return;
        };
        version
            .replaced_by
            .extend(versions.flat_map(|version| version.replaced_by));
        (version.replaced_by).sort_by_key(|replacement| replacement.dot);
        (version.replaced_by).dedup_by_key(|replacement| replacement.dot);
        let kept = AdminAttributeVersion {
            value: serde_json::to_string(&version).ok(),
            dot: version.dot,
        };
        self.user_subject_ids.insert(path.to_string(), kept);
    }

    /// Whether this state recorded anything about `user` in the role.
    pub(super) fn records_user(&self, role_id: RoleId, user: UserId) -> bool {
        !self.versions(&self.user_path(role_id, user)).is_empty()
    }

    fn holds_role(
        &self,
        role_id: RoleId,
        user: UserId,
        stored: Option<&Role>,
        known: Known,
    ) -> bool {
        if !self.records_user(role_id, user) {
            return stored.is_some_and(|role| role.assigned_users.contains(&user));
        }
        let path = self.user_path(role_id, user);
        matches!(self.value_known(&path, known), Some(Some(_)))
            || self.last_administrator(role_id, known) == Some(user)
    }

    /// The definition of a role as `known` had seen it; a role that was only added takes it from
    /// the stored document.
    fn definition_known(
        &self,
        role_id: RoleId,
        stored: Option<&Role>,
        known: Known,
    ) -> Option<Role> {
        let path = self.role_path(role_id);
        if self.versions(&path).is_empty() {
            return stored.cloned();
        }
        let value = self.value_known(&path, known)??;
        match serde_json::from_str::<AdminRoleDefinition>(&value) {
            Ok(role) => Some(Role {
                role_id,
                name: role.name,
                permissions: role.permissions.into_iter().collect(),
                assigned_users: Default::default(),
            }),
            Err(_) => stored.cloned(),
        }
    }

    /// The value of `path` as `known` had seen it: `None` when it had seen none, and no value
    /// after a removal or while versions contradict each other.
    fn value_known(&self, path: &str, known: Known) -> Option<Option<String>> {
        let mut values = (self.versions(path).into_iter())
            .filter(|version| version.counts(known))
            .map(|version| version.value);
        let first = values.next()?;
        Some(first.filter(|first| values.all(|value| value.as_ref() == Some(first))))
    }

    /// The removals that took this assignment from a user who had it, as `known` had seen them,
    /// and those that contradict an assignment.
    fn removals(&self, path: &str, known: Known) -> Vec<Replacement> {
        let versions = self.versions(path);
        let assigned = |version: &&RightsVersion| version.value.is_some();
        let contradicted = (versions.iter().filter(assigned)).any(|version| version.counts(known));
        let beside = (versions.iter())
            .filter(|version| contradicted && !assigned(version) && version.counts(known))
            .map(|version| Replacement {
                dot: version.dot,
                observed: AdminDocumentClock::default(),
                removal: true,
            });
        let taken = (versions.iter().filter(assigned))
            .filter(|version| seen(known, &version.dot))
            .flat_map(|version| &version.replaced_by)
            .filter(|replacement| replacement.removal && seen(known, &replacement.dot))
            .cloned();
        taken.chain(beside).collect()
    }

    /// Every version of `path` this state holds, live ones without a replacement.
    fn versions(&self, path: &str) -> Vec<RightsVersion> {
        let live = |value: &Option<String>, dot: &AdminDocumentDot| RightsVersion {
            value: value.clone(),
            dot: *dot,
            replaced_by: Vec::new(),
        };
        let mut versions = Vec::new();
        if let Some(current) = self.version_for_path(path) {
            versions.push(live(&current.value, &current.dot));
            let equal = self.equivalent_value_dots.get(path).into_iter().flatten();
            versions.extend(equal.map(|dot| live(&current.value, dot)));
        }
        let conflict = self.conflicts.get(path).into_iter();
        let conflicting = conflict.flat_map(|conflict| &conflict.values);
        versions.extend(conflicting.map(|value| live(&value.value, &value.dot)));
        let prefix = format!("{REPLACED_PREFIX}{path}/");
        let replaced = (self.user_subject_ids.range(prefix.clone()..))
            .take_while(|(key, _)| key.starts_with(&prefix))
            .filter_map(|(_, kept)| serde_json::from_str(kept.value.as_deref()?).ok());
        versions.extend(replaced);
        versions
    }

    /// Every role this state recorded, also removed and contradicted ones.
    fn recorded_roles(&self) -> BTreeSet<RoleId> {
        let paths = self.user_subject_ids.keys().chain(self.conflicts.keys());
        paths
            .filter_map(|path| parse_group_role(path).or_else(|| parse_realm_role(path)))
            .collect()
    }

    /// Every user this state recorded in the role, also removed ones, with the path.
    fn assignment_paths(&self, role_id: RoleId) -> Vec<(String, UserId)> {
        let prefix = format!("{}.assigned_users.", self.role_path(role_id));
        let below = |path: &&String| path.starts_with(&prefix);
        let live = self.user_subject_ids.range(prefix.clone()..);
        let conflicts = self.conflicts.range(prefix.clone()..);
        let paths = (live.map(|(path, _)| path).take_while(below))
            .chain(conflicts.map(|(path, _)| path).take_while(below));
        paths
            .filter_map(|path| {
                let assignment = parse_group_assignment(path);
                let (_, user) = assignment.or_else(|| parse_realm_assignment(path))?;
                Some((path.clone(), user))
            })
            .collect()
    }

    /// The name and the id of the administrator role this group or realm begins with.
    fn first_administrator(&self) -> Option<(&'static str, RoleId)> {
        match &self.target {
            AdminDocumentTarget::Group { group_id } => {
                Some(("admin", named_id(&group_id.to_bytes(), "admin")))
            }
            AdminDocumentTarget::Realm { realm_id } => {
                Some(("realm_admin", named_id(realm_id.as_bytes(), "realm_admin")))
            }
            _ => None,
        }
    }

    /// The definition `role_id` begins with, when it is the first administrator role.
    fn initial_definition(
        &self,
        role_id: RoleId,
        realm_id: RealmId,
    ) -> Option<AdminRoleDefinition> {
        let roles = match &self.target {
            AdminDocumentTarget::Group { group_id } => {
                let owner = UserId::nil(realm_id);
                GroupAuthorizationDocument::default_group_doc(owner, realm_id, *group_id).roles
            }
            AdminDocumentTarget::Realm { realm_id } => {
                RealmAuthorizationDocument::default_realm_doc(*realm_id).roles
            }
            _ => return None,
        };
        let (_, first) = self.first_administrator()?;
        let role = roles.get(&role_id).filter(|_| role_id == first)?;
        Some(AdminRoleDefinition::from(role))
    }

    fn role_path(&self, role_id: RoleId) -> String {
        match &self.target {
            AdminDocumentTarget::Realm { .. } => realm_role_path(&role_id),
            _ => group_role_path(&role_id),
        }
    }

    fn user_path(&self, role_id: RoleId, user: UserId) -> String {
        match &self.target {
            AdminDocumentTarget::Realm { .. } => realm_user_path(&role_id, &user),
            _ => group_user_path(&role_id, &user),
        }
    }
}

/// One version of a role or an assignment. The events that replaced it did not know of each other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RightsVersion {
    value: Option<String>,
    dot: AdminDocumentDot,
    replaced_by: Vec<Replacement>,
}

impl RightsVersion {
    /// Whether `known` had seen this version and none of the events that replaced it.
    fn counts(&self, known: Known) -> bool {
        seen(known, &self.dot) && !(self.replaced_by.iter()).any(|other| seen(known, &other.dot))
    }

    fn definition(&self) -> Option<AdminRoleDefinition> {
        serde_json::from_str(self.value.as_deref()?).ok()
    }
}

/// An event that replaced a version, with what its author had seen.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Replacement {
    dot: AdminDocumentDot,
    observed: AdminDocumentClock,
    removal: bool,
}

fn seen(known: Known, dot: &AdminDocumentDot) -> bool {
    known.is_none_or(|clock| clock.observes(dot))
}
