//! Tells in plain words what the joined documents of a realm change for each of its nodes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::{OpenCause, OpenChange};
use super::export::NodeStates;
use aruna_core::admin_documents::{AdminDocumentTarget, AdminRoleDefinition};
use aruna_core::document::DocumentTarget;
use aruna_core::id::NodeId;
use aruna_core::placement::{target_placement_ref, try_resolve_holders};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::paths::{
    DISPLAY_NAME_PATH, GROUP_DELETED_PATH, GROUP_OWNER_PATH, parse_config_node,
    parse_group_assignment, parse_group_role, parse_realm_assignment, parse_realm_role,
    user_attribute_path,
};
use aruna_core::reducer::revocation::revoked_token_entry;
use aruna_core::state_event::sync_target;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use commonstorage::backup::BackupError;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter};
use ulid::Ulid;

/// What the realm has to agree to before its decision counts.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Differences {
    /// Rights that will count everywhere, although a node had refused them.
    pub(super) refused: Vec<String>,
    pub(super) others: Vec<String>,
    /// Changes that did not reach every node and that the result does not hold either.
    pub(super) lost: Vec<String>,
    /// What the decision adds, such as a missing definition of a role.
    pub(super) added: Vec<String>,
}

impl Differences {
    pub(super) fn is_empty(&self) -> bool {
        let lists = [&self.refused, &self.others, &self.lost, &self.added];
        lists.iter().all(|list| list.is_empty())
    }

    /// Compares one joined document with what each node holds of it. The `result` also knows the
    /// definitions of its roles, so it tells who is assigned in the end.
    pub(super) fn compare(
        &mut self,
        joined: &AdminDocumentState,
        result: &AdminDocumentState,
        nodes: &[NodeStates],
        config: &RealmConfigDocument,
    ) -> Result<(), BackupError> {
        let target = sync_target(&joined.target);
        let document = document_name(joined);
        let key = reducer_state_key(&joined.target);
        let values = new_values(joined, result);
        let counts = |path: &String| values.get(path).is_some_and(Option::is_some);
        let is_deleted = result.group_deletion().is_some();
        let empty = AdminDocumentState::new(joined.target.clone());
        let mut refused: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
        let mut changed: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
        let (mut missing, mut revoked) = (Vec::new(), Vec::new());
        let (mut keepers, mut leaving) = (Vec::new(), Vec::new());
        for node in nodes {
            let keeps = holds(config, &target, node.node_id)?;
            if keeps {
                keepers.push(node.node_id);
            }
            let held = (node.states.iter()).find(|state| reducer_state_key(&state.target) == key);
            let events = node.open_changes.iter().filter(|change| {
                matches!(change.cause, OpenCause::Refused { .. }) && change.target == joined.target
            });
            let events = events.map(|change| change.event_id).collect();
            let mut refusals = joined.refused_paths(held.unwrap_or(&empty), &events);
            refusals.retain(|path| gives_right(path) && counts(path));
            for path in &refusals {
                refused.entry(path.clone()).or_default().push(node.node_id);
            }
            let Some(held) = held.filter(|held| !held.unwritten()) else {
                if keeps {
                    missing.push(node.node_id);
                }
                continue;
            };
            if !keeps {
                leaving.push(node.node_id);
            }
            let own = old_values(held);
            // The list names a role that goes, and not each of its users.
            let gone = &roles_of(&own) - &roles_of(&values);
            let is_gone =
                |path: &str| assignment(path).is_some_and(|(role, _)| gone.contains(&role));
            let paths: BTreeSet<&String> = values.keys().chain(own.keys()).collect();
            let differs = |path: &&String| {
                let value = |values: &BTreeMap<String, Option<String>>| {
                    values.get(*path).cloned().flatten()
                };
                let is_told = !is_deleted || *path == GROUP_DELETED_PATH;
                let is_known = refusals.contains(*path) || is_gone(path);
                value(&values) != value(&own) && is_told && !is_known
            };
            let (tokens, paths): (Vec<_>, Vec<_>) = (paths.into_iter().filter(differs))
                .partition(|path| revoked_token_entry(path).is_some());
            let tokens = tokens
                .iter()
                .filter(|path| values.contains_key(**path))
                .count();
            if tokens > 0 {
                revoked.push(format!("{} gets {tokens} revoked tokens", node.node_id));
            }
            for path in paths {
                changed.entry(path.clone()).or_default().push(node.node_id);
            }
        }
        if !missing.is_empty() {
            let nodes = listed(&missing);
            self.others
                .push(format!("{document} is not on {nodes}, which gets it"));
            if counts(&user_attribute_path(DEACTIVATED_ATTRIBUTE)) {
                self.others.push(format!(
                    "{document} gets switched off on {nodes}, where the missing account was active"
                ));
            }
        }
        if keepers.is_empty() {
            let reason = "is on no node afterwards, since its shard has no holder in this realm";
            return Err(crate::migrate::refused(format!("{document} {reason}")));
        }
        if !leaving.is_empty() {
            let (nodes, keepers) = (listed(&leaving), listed(&keepers));
            self.others.push(format!(
                "{document} leaves {nodes}, since its shard is on {keepers}"
            ));
            if counts(&user_attribute_path(DEACTIVATED_ATTRIBUTE)) {
                self.others.push(format!(
                    "{document} is switched off, but an account that is missing counts as active on \
                     {nodes}. Keys that this user got there after the switch may still work"
                ));
            }
        }
        self.others.extend(revoked);
        for (path, nodes) in refused {
            let right = value_name(result, &path);
            let nodes = listed(&nodes);
            self.refused.push(format!(
                "{document}: {right}. {nodes} had refused this until now"
            ));
        }
        for (path, nodes) in changed {
            let name = value_name(result, &path);
            let stays = match values.get(&path).is_some_and(Option::is_some) {
                true => "counts for all",
                false => "goes for all",
            };
            let nodes = listed(&nodes);
            self.others.push(format!(
                "{document}: {name} {stays}. {nodes} had it otherwise"
            ));
        }
        Ok(())
    }

    /// Looks for each change that did not reach every node in the document it belongs to.
    pub(super) fn find_lost(&mut self, joined: &[AdminDocumentState], nodes: &[NodeStates]) {
        let mut open: BTreeMap<Ulid, (&OpenChange, BTreeSet<String>)> = BTreeMap::new();
        for change in nodes.iter().flat_map(|node| &node.open_changes) {
            let (_, causes) = (open.entry(change.event_id)).or_insert((change, BTreeSet::new()));
            causes.insert(cause_name(&change.cause));
        }
        for (event_id, (change, causes)) in open {
            let key = reducer_state_key(&change.target);
            let mut held = (joined.iter()).filter(|state| reducer_state_key(&state.target) == key);
            let state = held.next();
            // A published bucket names no events; its publisher has the last revision itself.
            let set = matches!(change.target, AdminDocumentTarget::Distribution { .. });
            let applied = |state: &AdminDocumentState| state.applied_event_ids.contains(&event_id);
            if state.is_some_and(|state| set || applied(state)) {
                continue;
            }
            let passed = state
                .is_some_and(|state| state.clock.sequence_for(change.node_id) >= change.sequence);
            let doubt = match passed {
                true => " It may have had no effect.",
                false => "",
            };
            let document = state.map_or_else(|| target_name(&change.target), document_name);
            let causes = Vec::from_iter(causes).join(" and ");
            self.lost.push(format!(
                "{document}: the change {} of user {} on {} is not in the result: {causes}.{doubt}",
                change.kind, change.user_id, change.node_id
            ));
        }
    }
}

impl Display for Differences {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let lists = [
            (
                "Rights that will count on all nodes, although a node had refused them:",
                &self.refused,
            ),
            ("Other differences between the nodes:", &self.others),
            ("Changes that get lost:", &self.lost),
            ("What this decision adds:", &self.added),
        ];
        for (title, list) in lists {
            if !list.is_empty() {
                writeln!(f, "{title}")?;
            }
            for entry in list {
                writeln!(f, "- {entry}")?;
            }
        }
        Ok(())
    }
}

/// Whether `node` keeps the document: those of the whole realm, and those of its own shards.
pub(super) fn holds(
    config: &RealmConfigDocument,
    target: &DocumentTarget,
    node: NodeId,
) -> Result<bool, BackupError> {
    if !target.uses_shard_topic() {
        return Ok(true);
    }
    let placement = target_placement_ref(config, target, Default::default());
    let holders = try_resolve_holders(config, &placement);
    Ok((holders.map_err(std::io::Error::other)?).contains(&node))
}

/// The document as a person knows it.
pub(super) fn document_name(state: &AdminDocumentState) -> String {
    let name = match &state.target {
        AdminDocumentTarget::Group { .. } => {
            (state.live_values().remove(DISPLAY_NAME_PATH)).flatten()
        }
        AdminDocumentTarget::User { .. } => state.materialized_user_name(),
        _ => None,
    };
    let target = target_name(&state.target);
    name.map_or(target.clone(), |name| format!("{target} ({name:?})"))
}

fn target_name(target: &AdminDocumentTarget) -> String {
    match target {
        AdminDocumentTarget::Group { group_id } => format!("group {group_id}"),
        AdminDocumentTarget::User { user_id } => format!("user {user_id}"),
        AdminDocumentTarget::Realm { .. } => "the roles of the realm".to_string(),
        AdminDocumentTarget::RealmConfig { .. } => "the settings of the realm".to_string(),
        AdminDocumentTarget::Distribution { set_id, .. } => format!("published bucket {set_id}"),
    }
}

pub(super) type Values = BTreeMap<String, Option<String>>;

/// What counts for all after the decision. The `result` also knows the definitions of its roles, so
/// it tells which last administrator stays.
pub(super) fn new_values(joined: &AdminDocumentState, result: &AdminDocumentState) -> Values {
    let mut assigned = result.materialized_group_assignments();
    assigned.extend(result.materialized_realm_assignments());
    let mut values = shown_values(joined);
    for (path, value) in &mut values {
        if let Some((role_id, user_id)) = assignment(path) {
            let users = assigned.get(&role_id);
            let is_assigned = users.is_some_and(|users| users.contains(&user_id));
            *value = is_assigned.then(|| user_id.to_string());
        }
    }
    values
}

/// What the old release made of a state. Contradicting changes left an account active there, and it
/// knew no last administrator.
pub(super) fn old_values(held: &AdminDocumentState) -> Values {
    let mut values = shown_values(held);
    if held.contradicted_status().is_some() {
        values.insert(user_attribute_path(DEACTIVATED_ATTRIBUTE), None);
    }
    let roles = roles_of(&values);
    for (path, value) in &mut values {
        if assignment(path).is_some_and(|(role_id, _)| !roles.contains(&role_id)) {
            *value = None;
        }
    }
    values
}

/// The values of a state, where a contradiction decides over some: it hides a part of a profile. Of a
/// deleted group nothing else counts.
fn shown_values(state: &AdminDocumentState) -> Values {
    if state.group_deletion().is_some() {
        return [(GROUP_DELETED_PATH.to_string(), Some(String::new()))].into();
    }
    let mut values = state.live_values();
    if let AdminDocumentTarget::User { user_id } = state.target {
        let mut shown = state.whole_user(user_id).attributes;
        for (path, value) in &mut values {
            if let Some(key) = path.strip_prefix("user.attributes.") {
                *value = shown.remove(key);
            }
        }
    }
    values
}

fn roles_of(values: &Values) -> BTreeSet<RoleId> {
    let live = values.iter().filter(|(_, value)| value.is_some());
    live.filter_map(|(path, _)| parse_group_role(path).or_else(|| parse_realm_role(path)))
        .collect()
}

pub(super) fn assignment(path: &str) -> Option<(RoleId, UserId)> {
    parse_group_assignment(path).or_else(|| parse_realm_assignment(path))
}

/// Whether the value under `path` decides over what somebody may do.
fn gives_right(path: &str) -> bool {
    let role = |path| parse_group_role(path).or_else(|| parse_realm_role(path));
    role(path).is_some()
        || assignment(path).is_some()
        || path == GROUP_OWNER_PATH
        || parse_config_node(path).is_some()
}

/// What stands under `path`, without values that could be secret.
fn value_name(state: &AdminDocumentState, path: &str) -> String {
    let role = |role_id: RoleId| {
        let of_group = matches!(state.target, AdminDocumentTarget::Group { .. });
        let parse = if of_group {
            parse_group_role
        } else {
            parse_realm_role
        };
        let mut values = state.live_values().into_iter();
        let value = values.find_map(|(path, value)| (parse(&path)? == role_id).then_some(value?));
        let definition =
            value.and_then(|value| serde_json::from_str::<AdminRoleDefinition>(&value).ok());
        let name = definition.map_or(String::new(), |role| format!(" ({:?})", role.name));
        match state.administrator_role(role_id, None) {
            true => format!("the administrator role {role_id}{name}"),
            false => format!("the role {role_id}{name}"),
        }
    };
    if let Some((role_id, user_id)) = assignment(path) {
        return format!("user {user_id} in {}", role(role_id));
    }
    if let Some(owner) = state
        .materialized_group_owner()
        .filter(|_| path == GROUP_OWNER_PATH)
    {
        return format!("user {owner} as its owner");
    }
    if let Some(role_id) = parse_group_role(path).or_else(|| parse_realm_role(path)) {
        return role(role_id);
    }
    if path == GROUP_DELETED_PATH {
        return "its deletion".to_string();
    }
    if path == user_attribute_path(DEACTIVATED_ATTRIBUTE) {
        return "that the account is switched off".to_string();
    }
    match parse_config_node(path) {
        Some(node_id) => format!("node {node_id} in the realm"),
        None => format!("the value `{path}`"),
    }
}

fn cause_name(cause: &OpenCause) -> String {
    match cause {
        OpenCause::Unsent => "no other node is known to have it".to_string(),
        OpenCause::Unapplied => "a node got it and never applied it".to_string(),
        OpenCause::Refused { reason, .. } => format!("a node refused it ({reason})"),
        OpenCause::Waiting => "a node waits for the one that published it".to_string(),
    }
}

fn listed(nodes: &[NodeId]) -> String {
    let nodes: Vec<_> = nodes.iter().map(NodeId::to_string).collect();
    match nodes.len() {
        1 => format!("node {}", nodes[0]),
        _ => format!("nodes {}", nodes.join(", ")),
    }
}
